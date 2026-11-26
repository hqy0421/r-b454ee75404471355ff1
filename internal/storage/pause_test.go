package storage

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/adexaja/shoebox/migrations"
)

// TestSQLite_PauseBlocksDequeueButNotAck verifies the maintenance-pause
// contract at the storage layer: a paused queue refuses new claims
// (ErrPaused), still accepts enqueues, and still acks messages claimed
// before the pause.
func TestSQLite_PauseBlocksDequeueButNotAck(t *testing.T) {
	ctx := context.Background()
	s := newTestSQLite(t)

	mustEnqueueStore(t, s, "jobs", Message{ID: "claimed", Payload: []byte("a")})

	// Claim one message before pausing.
	claimed, err := s.Dequeue(ctx, "jobs", 1)
	if err != nil {
		t.Fatalf("Dequeue before pause: %v", err)
	}
	if len(claimed) != 1 || claimed[0].ID != "claimed" {
		t.Fatalf("claimed = %v, want [claimed]", ids(claimed))
	}

	if err := s.SetQueuePaused(ctx, "jobs", true); err != nil {
		t.Fatalf("SetQueuePaused: %v", err)
	}

	// New messages may still be enqueued while paused...
	mustEnqueueStore(t, s, "jobs", Message{ID: "queued-while-paused", Payload: []byte("b")})

	// ...but no consumer can claim them.
	if _, err := s.Dequeue(ctx, "jobs", 1); !errors.Is(err, ErrPaused) {
		t.Fatalf("Dequeue while paused = %v, want ErrPaused", err)
	}

	// The pre-pause claim is still ackable.
	if err := s.Ack(ctx, "jobs", "claimed"); err != nil {
		t.Fatalf("Ack of pre-pause claim: %v", err)
	}

	// Stats must show the pause so operators can tell it apart from empty.
	stats, err := s.Stats(ctx, "jobs")
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if !stats.Paused {
		t.Fatal("Stats.Paused = false, want true")
	}
	if stats.Depth != 1 {
		t.Fatalf("Stats.Depth = %d, want 1 (queued-while-paused)", stats.Depth)
	}
	if stats.Processed != 1 {
		t.Fatalf("Stats.Processed = %d, want 1 (acked pre-pause claim)", stats.Processed)
	}

	// Resume restores delivery.
	if err := s.SetQueuePaused(ctx, "jobs", false); err != nil {
		t.Fatalf("SetQueuePaused(false): %v", err)
	}
	msgs, err := s.Dequeue(ctx, "jobs", 1)
	if err != nil {
		t.Fatalf("Dequeue after resume: %v", err)
	}
	if len(msgs) != 1 || msgs[0].ID != "queued-while-paused" {
		t.Fatalf("after resume got %v, want [queued-while-paused]", ids(msgs))
	}
}

// TestSQLite_PausePersistsAcrossReopen is the core maintenance guarantee:
// the pause decision survives a process restart, delivery resumes only after
// an explicit resume, and a neighbouring queue is unaffected throughout.
func TestSQLite_PausePersistsAcrossReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "pause.db")

	s1, err := NewSQLite(ctx, path)
	if err != nil {
		t.Fatalf("NewSQLite s1: %v", err)
	}
	mustEnqueueStore(t, s1, "jobs", Message{ID: "held", Payload: []byte("x")})
	mustEnqueueStore(t, s1, "other", Message{ID: "unaffected", Payload: []byte("y")})
	if err := s1.SetQueuePaused(ctx, "jobs", true); err != nil {
		t.Fatalf("SetQueuePaused: %v", err)
	}
	_ = s1.Close()

	// Reopen — the pause must still be in effect.
	s2, err := NewSQLite(ctx, path)
	if err != nil {
		t.Fatalf("NewSQLite s2: %v", err)
	}
	defer func() { _ = s2.Close() }()

	paused, err := s2.QueuePaused(ctx, "jobs")
	if err != nil {
		t.Fatalf("QueuePaused: %v", err)
	}
	if !paused {
		t.Fatal("QueuePaused after reopen = false, want true")
	}
	if _, err := s2.Dequeue(ctx, "jobs", 1); !errors.Is(err, ErrPaused) {
		t.Fatalf("Dequeue after reopen = %v, want ErrPaused", err)
	}
	pausedList, err := s2.PausedQueues(ctx)
	if err != nil {
		t.Fatalf("PausedQueues: %v", err)
	}
	if len(pausedList) != 1 || pausedList[0] != "jobs" {
		t.Fatalf("PausedQueues = %v, want [jobs]", pausedList)
	}

	// The other queue was never paused and still delivers.
	other, err := s2.Dequeue(ctx, "other", 1)
	if err != nil {
		t.Fatalf("Dequeue other: %v", err)
	}
	if len(other) != 1 || other[0].ID != "unaffected" {
		t.Fatalf("other queue got %v, want [unaffected]", ids(other))
	}

	// Explicit resume — and only that — restarts delivery.
	if err := s2.SetQueuePaused(ctx, "jobs", false); err != nil {
		t.Fatalf("SetQueuePaused(false): %v", err)
	}
	msgs, err := s2.Dequeue(ctx, "jobs", 1)
	if err != nil {
		t.Fatalf("Dequeue after resume: %v", err)
	}
	if len(msgs) != 1 || msgs[0].ID != "held" {
		t.Fatalf("after resume got %v, want [held]", ids(msgs))
	}
}

// TestSQLite_PauseResumeIdempotentPreservesMessages verifies that repeated
// pause/resume cycles change nothing but the state flag: message order
// (priority, then creation time) and scheduled times are exactly preserved.
func TestSQLite_PauseResumeIdempotentPreservesMessages(t *testing.T) {
	ctx := context.Background()
	s := newTestSQLite(t)

	scheduled := time.Now().Add(-time.Minute).UTC().Truncate(time.Millisecond)
	mustEnqueueStore(t, s, "jobs", Message{ID: "first", Payload: []byte("1"), CreatedAt: scheduled, ScheduledAt: scheduled})
	mustEnqueueStore(t, s, "jobs", Message{ID: "second", Payload: []byte("2"), CreatedAt: scheduled.Add(time.Second), ScheduledAt: scheduled.Add(time.Second)})

	for i := 0; i < 2; i++ {
		if err := s.SetQueuePaused(ctx, "jobs", true); err != nil {
			t.Fatalf("pause %d: %v", i, err)
		}
	}
	for i := 0; i < 2; i++ {
		if err := s.SetQueuePaused(ctx, "jobs", false); err != nil {
			t.Fatalf("resume %d: %v", i, err)
		}
	}

	msgs, err := s.Dequeue(ctx, "jobs", 10)
	if err != nil {
		t.Fatalf("Dequeue: %v", err)
	}
	if len(msgs) != 2 || msgs[0].ID != "first" || msgs[1].ID != "second" {
		t.Fatalf("order after repeated pause/resume = %v, want [first second]", ids(msgs))
	}
	for i, want := range []time.Time{scheduled, scheduled.Add(time.Second)} {
		if !msgs[i].ScheduledAt.Equal(want) {
			t.Fatalf("msgs[%d].ScheduledAt = %v, want %v", i, msgs[i].ScheduledAt, want)
		}
	}

	// A double-resume leaves the queue unpaused.
	paused, err := s.QueuePaused(ctx, "jobs")
	if err != nil {
		t.Fatalf("QueuePaused: %v", err)
	}
	if paused {
		t.Fatal("QueuePaused after double resume = true, want false")
	}
}

// TestSQLite_QueuePausedDefaultsFalse verifies that a queue with no state
// row is reported as not paused, and PausedQueues is empty.
func TestSQLite_QueuePausedDefaultsFalse(t *testing.T) {
	ctx := context.Background()
	s := newTestSQLite(t)

	paused, err := s.QueuePaused(ctx, "never-seen")
	if err != nil {
		t.Fatalf("QueuePaused: %v", err)
	}
	if paused {
		t.Fatal("QueuePaused for unknown queue = true, want false")
	}
	list, err := s.PausedQueues(ctx)
	if err != nil {
		t.Fatalf("PausedQueues: %v", err)
	}
	if len(list) != 0 {
		t.Fatalf("PausedQueues = %v, want empty", list)
	}
}

// TestSQLite_PreRunnerDatabaseGainsQueueState verifies that a database
// created before the migration runner existed (user_version 0, schema at
// the 0004 state) is baselined at 4 — not at the latest version — so the
// 0006 queue-state table is created on open.
func TestSQLite_PreRunnerDatabaseGainsQueueState(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "prerunner.db")

	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open raw: %v", err)
	}
	for v := 1; v <= 4; v++ {
		if _, err := db.ExecContext(ctx, upMigration(t, "sqlite", v).SQL); err != nil {
			_ = db.Close()
			t.Fatalf("apply %04d: %v", v, err)
		}
	}
	_ = db.Close()

	s, err := NewSQLite(ctx, path)
	if err != nil {
		t.Fatalf("NewSQLite on pre-runner database: %v", err)
	}
	defer func() { _ = s.Close() }()

	// The queue-state table must exist and work.
	if err := s.SetQueuePaused(ctx, "jobs", true); err != nil {
		t.Fatalf("SetQueuePaused after baseline upgrade: %v", err)
	}
	paused, err := s.QueuePaused(ctx, "jobs")
	if err != nil {
		t.Fatalf("QueuePaused: %v", err)
	}
	if !paused {
		t.Fatal("QueuePaused = false after SetQueuePaused(true), want true")
	}

	latest, err := migrations.Latest("sqlite")
	if err != nil {
		t.Fatalf("latest sqlite migration: %v", err)
	}
	version, err := sqliteUserVersion(ctx, s.db)
	if err != nil {
		t.Fatalf("read user_version: %v", err)
	}
	if version != latest {
		t.Fatalf("user_version = %d, want %d", version, latest)
	}
}

// TestMemory_PauseBlocksDequeueButNotAck mirrors the SQLite pause contract
// for the in-memory backend.
func TestMemory_PauseBlocksDequeueButNotAck(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()

	mustEnqueueStore(t, m, "jobs", Message{ID: "claimed", Payload: []byte("a")})
	claimed, err := m.Dequeue(ctx, "jobs", 1)
	if err != nil {
		t.Fatalf("Dequeue before pause: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("claimed %d messages, want 1", len(claimed))
	}

	if err := m.SetQueuePaused(ctx, "jobs", true); err != nil {
		t.Fatalf("SetQueuePaused: %v", err)
	}
	mustEnqueueStore(t, m, "jobs", Message{ID: "queued-while-paused", Payload: []byte("b")})

	if _, err := m.Dequeue(ctx, "jobs", 1); !errors.Is(err, ErrPaused) {
		t.Fatalf("Dequeue while paused = %v, want ErrPaused", err)
	}
	if err := m.Ack(ctx, "jobs", "claimed"); err != nil {
		t.Fatalf("Ack of pre-pause claim: %v", err)
	}

	stats, err := m.Stats(ctx, "jobs")
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if !stats.Paused {
		t.Fatal("Stats.Paused = false, want true")
	}
	if stats.Depth != 1 {
		t.Fatalf("Stats.Depth = %d, want 1", stats.Depth)
	}

	// Other queues are unaffected.
	mustEnqueueStore(t, m, "other", Message{ID: "unaffected", Payload: []byte("y")})
	if _, err := m.Dequeue(ctx, "other", 1); err != nil {
		t.Fatalf("Dequeue other: %v", err)
	}

	if err := m.SetQueuePaused(ctx, "jobs", false); err != nil {
		t.Fatalf("SetQueuePaused(false): %v", err)
	}
	msgs, err := m.Dequeue(ctx, "jobs", 1)
	if err != nil {
		t.Fatalf("Dequeue after resume: %v", err)
	}
	if len(msgs) != 1 || msgs[0].ID != "queued-while-paused" {
		t.Fatalf("after resume got %v, want [queued-while-paused]", ids(msgs))
	}
}
