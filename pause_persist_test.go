package shoebox

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adexaja/shoebox/internal/api"
	"github.com/adexaja/shoebox/internal/dlq"
	"github.com/adexaja/shoebox/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
)

// newSQLiteTestQueue builds a Queue backed by SQLite at path, with an
// isolated metrics registry.
func newSQLiteTestQueue(t *testing.T, path string) *Queue {
	t.Helper()
	q, err := New(Options{
		Storage:         SQLite,
		Path:            path,
		Concurrency:     2,
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		MetricsRegistry: prometheus.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("New(SQLite %s): %v", path, err)
	}
	return q
}

// TestPause_PersistsAcrossRestart_SQLite verifies the maintenance flow end
// to end: a queue paused before a service restart stays paused in the new
// process, enqueues still accumulate, stats expose the pause, and delivery
// resumes only after an explicit Resume. A neighbouring queue is unaffected.
func TestPause_PersistsAcrossRestart_SQLite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pause.db")

	// --- first process: pause "jobs", leave a message pending, shut down ---
	q1 := newSQLiteTestQueue(t, path)
	var delivered1 int64
	q1.Handle("jobs", func(_ context.Context, m Message) error {
		atomic.AddInt64(&delivered1, 1)
		return nil
	})
	var otherDelivered int64
	q1.Handle("other", func(_ context.Context, m Message) error {
		atomic.AddInt64(&otherDelivered, 1)
		return nil
	})

	if err := q1.Pause("jobs"); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	if err := q1.Enqueue("jobs", []byte("held")); err != nil {
		t.Fatalf("Enqueue held: %v", err)
	}
	if err := q1.Enqueue("other", []byte("x")); err != nil {
		t.Fatalf("Enqueue other: %v", err)
	}

	// The unpaused queue delivers normally while "jobs" stays paused.
	waitFor(t, func() bool { return atomic.LoadInt64(&otherDelivered) == 1 }, 3*time.Second)
	if got := atomic.LoadInt64(&delivered1); got != 0 {
		t.Fatalf("delivered %d on paused queue, want 0", got)
	}

	// Shutdown must be prompt even with a paused, non-empty queue: a paused
	// queue has nothing to drain, so the graceful shutdown completes without
	// waiting for the context to expire.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := q1.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown with paused queue: %v", err)
	}

	// --- second process: same database, pause must still be in effect ---
	q2 := newSQLiteTestQueue(t, path)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = q2.Shutdown(ctx)
	})
	var delivered2 int64
	q2.Handle("jobs", func(_ context.Context, m Message) error {
		atomic.AddInt64(&delivered2, 1)
		return nil
	})

	// Operators can tell "paused" apart from "empty": depth 1 AND paused.
	stats, err := q2.Stats(context.Background(), "jobs")
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if !stats.Paused {
		t.Fatal("Stats.Paused after restart = false, want true")
	}
	if stats.Depth != 1 {
		t.Fatalf("Stats.Depth after restart = %d, want 1", stats.Depth)
	}

	// New work may be enqueued while paused, but nothing is delivered.
	if err := q2.Enqueue("jobs", []byte("held-2")); err != nil {
		t.Fatalf("Enqueue while paused: %v", err)
	}
	time.Sleep(300 * time.Millisecond)
	if got := atomic.LoadInt64(&delivered2); got != 0 {
		t.Fatalf("delivered %d after restart while paused, want 0", got)
	}

	// Only an explicit resume restarts delivery — both queued messages arrive.
	if err := q2.Resume("jobs"); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	waitFor(t, func() bool { return atomic.LoadInt64(&delivered2) == 2 }, 3*time.Second)

	stats, err = q2.Stats(context.Background(), "jobs")
	if err != nil {
		t.Fatalf("Stats after resume: %v", err)
	}
	if stats.Paused {
		t.Fatal("Stats.Paused after resume = true, want false")
	}
}

// TestShutdown_PromptWhenPausedViaStorage verifies that a queue paused only
// in storage (e.g. through the HTTP API, so the broker's in-memory flag was
// never set) does not make Shutdown block until the context expires: the
// dispatcher adopts the storage-level pause and exits promptly, leaving the
// queued message for the next run.
func TestShutdown_PromptWhenPausedViaStorage(t *testing.T) {
	q := newSQLiteTestQueue(t, filepath.Join(t.TempDir(), "shutdown.db"))

	var delivered int64
	q.Handle("jobs", func(_ context.Context, m Message) error {
		atomic.AddInt64(&delivered, 1)
		return nil
	})

	// Pause directly in storage, bypassing the broker's in-memory flag —
	// this is what the HTTP pause endpoint does.
	states, ok := q.Store().(storage.QueueStateStore)
	if !ok {
		t.Fatal("SQLite store does not implement QueueStateStore")
	}
	if err := states.SetQueuePaused(context.Background(), "jobs", true); err != nil {
		t.Fatalf("SetQueuePaused: %v", err)
	}
	if err := q.Enqueue("jobs", []byte("x")); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	// Let the dispatcher observe the storage pause.
	time.Sleep(400 * time.Millisecond)
	if got := atomic.LoadInt64(&delivered); got != 0 {
		t.Fatalf("delivered %d while storage-paused, want 0", got)
	}

	// Shutdown must complete gracefully well before the 2s context expires;
	// before the fix it blocked for the full timeout and returned an error.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := q.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown with storage-paused queue: %v", err)
	}
	if got := atomic.LoadInt64(&delivered); got != 0 {
		t.Fatalf("delivered %d during shutdown, want 0", got)
	}
}

// TestPause_SharedAcrossEmbeddedAndHTTP verifies that the pause state lives
// in storage and is therefore enforced identically by both consumption
// entries: a pause set over HTTP stops the embedded dispatcher, and a pause
// set through the embedded API makes the HTTP pull endpoint answer 409.
func TestPause_SharedAcrossEmbeddedAndHTTP(t *testing.T) {
	q := newSQLiteTestQueue(t, filepath.Join(t.TempDir(), "shared.db"))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = q.Shutdown(ctx)
	})

	apiHandler := api.NewHandler(q.Store(), dlq.NewManager(q.Store()),
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	mux := http.NewServeMux()
	apiHandler.Register(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	var delivered int64
	q.Handle("jobs", func(_ context.Context, m Message) error {
		atomic.AddInt64(&delivered, 1)
		return nil
	})

	// Pause via the HTTP API.
	resp, err := http.Post(srv.URL+"/queues/jobs/pause", "", nil)
	if err != nil {
		t.Fatalf("POST pause: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST pause status = %d, want 200", resp.StatusCode)
	}

	// The embedded dispatcher must not deliver, even though it never heard
	// about the pause through its own API — storage enforces it.
	if err := q.Enqueue("jobs", []byte("a")); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	time.Sleep(400 * time.Millisecond)
	if got := atomic.LoadInt64(&delivered); got != 0 {
		t.Fatalf("embedded dispatcher delivered %d while HTTP-paused, want 0", got)
	}

	// The HTTP pull endpoint reports the pause as 409, distinct from the
	// 404 of an empty queue.
	resp, err = http.Get(srv.URL + "/queues/jobs/messages/next")
	if err != nil {
		t.Fatalf("GET next: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("GET next while paused status = %d, want 409", resp.StatusCode)
	}

	// HTTP stats expose the pause so operators can tell it apart from empty.
	resp, err = http.Get(srv.URL + "/queues/jobs/stats")
	if err != nil {
		t.Fatalf("GET stats: %v", err)
	}
	var stats QueueStats
	if err := json.NewDecoder(resp.Body).Decode(&stats); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	_ = resp.Body.Close()
	if !stats.Paused || stats.Depth != 1 {
		t.Fatalf("stats = %+v, want Paused=true Depth=1", stats)
	}

	// Resume through the embedded API; the embedded dispatcher delivers.
	if err := q.Resume("jobs"); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	waitFor(t, func() bool { return atomic.LoadInt64(&delivered) == 1 }, 3*time.Second)

	// The other direction: pause through the embedded API, observe via HTTP.
	if err := q.Pause("jobs"); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	if err := q.Enqueue("jobs", []byte("b")); err != nil {
		t.Fatalf("Enqueue b: %v", err)
	}
	resp, err = http.Get(srv.URL + "/queues/jobs/messages/next")
	if err != nil {
		t.Fatalf("GET next 2: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("GET next while embedded-paused status = %d, want 409", resp.StatusCode)
	}

	// Resume via HTTP; the embedded dispatcher picks the message up.
	resp, err = http.Post(srv.URL+"/queues/jobs/resume", "", nil)
	if err != nil {
		t.Fatalf("POST resume: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST resume status = %d, want 200", resp.StatusCode)
	}
	waitFor(t, func() bool { return atomic.LoadInt64(&delivered) == 2 }, 3*time.Second)
}
