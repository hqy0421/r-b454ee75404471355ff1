package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// doPause issues POST /queues/{name}/pause or /resume against the handler.
func doPause(t *testing.T, h *Handler, queue, action string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/queues/"+queue+"/"+action, nil)
	req.SetPathValue("name", queue)
	w := httptest.NewRecorder()
	if action == "pause" {
		h.pause(w, req)
	} else {
		h.resume(w, req)
	}
	return w
}

func consumeNext(t *testing.T, h *Handler, queue string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/queues/"+queue+"/messages/next", nil)
	req.SetPathValue("name", queue)
	w := httptest.NewRecorder()
	h.consume(w, req)
	return w
}

// TestPause_ConsumeConflictThenResume verifies the HTTP maintenance flow:
// while paused, enqueue still works, consume answers 409 (distinct from the
// 404 of an empty queue), stats expose the pause, and an explicit resume
// restores delivery.
func TestPause_ConsumeConflictThenResume(t *testing.T) {
	h, store := newTestHandler(t)
	enqueueMessage(t, store, "orders", "held")

	// Pause the queue.
	w := doPause(t, h, "orders", "pause")
	if w.Code != http.StatusOK {
		t.Fatalf("pause status = %d, want 200; body: %s", w.Code, w.Body.String())
	}
	var body map[string]string
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("decode pause response: %v", err)
	}
	if body["status"] != "paused" {
		t.Fatalf("pause response = %v, want status=paused", body)
	}

	// Consume must report 409 Conflict — distinguishable from empty (404).
	w = consumeNext(t, h, "orders")
	if w.Code != http.StatusConflict {
		t.Fatalf("consume while paused = %d, want 409; body: %s", w.Code, w.Body.String())
	}

	// Enqueue still accepts work while paused.
	req := httptest.NewRequest(http.MethodPost, "/queues/orders/messages",
		strings.NewReader(`{"payload":"more"}`))
	req.SetPathValue("name", "orders")
	w = httptest.NewRecorder()
	h.enqueue(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("enqueue while paused = %d, want 201; body: %s", w.Code, w.Body.String())
	}

	// Stats show paused=true with depth 2: clearly not an empty queue.
	req = httptest.NewRequest(http.MethodGet, "/queues/orders/stats", nil)
	req.SetPathValue("name", "orders")
	w = httptest.NewRecorder()
	h.stats(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("stats = %d, want 200", w.Code)
	}
	var stats struct {
		Depth  int  `json:"Depth"`
		Paused bool `json:"Paused"`
	}
	if err := json.NewDecoder(w.Body).Decode(&stats); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if !stats.Paused || stats.Depth != 2 {
		t.Fatalf("stats = %+v, want Paused=true Depth=2", stats)
	}

	// Resume — both messages become consumable.
	w = doPause(t, h, "orders", "resume")
	if w.Code != http.StatusOK {
		t.Fatalf("resume status = %d, want 200; body: %s", w.Code, w.Body.String())
	}
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("decode resume response: %v", err)
	}
	if body["status"] != "resumed" {
		t.Fatalf("resume response = %v, want status=resumed", body)
	}

	w = consumeNext(t, h, "orders")
	if w.Code != http.StatusOK {
		t.Fatalf("consume after resume = %d, want 200; body: %s", w.Code, w.Body.String())
	}
}

// TestPause_Idempotent verifies repeated pause/resume calls succeed and
// leave the queue in the requested state.
func TestPause_Idempotent(t *testing.T) {
	h, store := newTestHandler(t)
	enqueueMessage(t, store, "orders", "x")

	for i := 0; i < 2; i++ {
		if w := doPause(t, h, "orders", "pause"); w.Code != http.StatusOK {
			t.Fatalf("pause %d = %d, want 200", i, w.Code)
		}
	}
	if w := consumeNext(t, h, "orders"); w.Code != http.StatusConflict {
		t.Fatalf("consume after double pause = %d, want 409", w.Code)
	}

	for i := 0; i < 2; i++ {
		if w := doPause(t, h, "orders", "resume"); w.Code != http.StatusOK {
			t.Fatalf("resume %d = %d, want 200", i, w.Code)
		}
	}
	if w := consumeNext(t, h, "orders"); w.Code != http.StatusOK {
		t.Fatalf("consume after double resume = %d, want 200", w.Code)
	}
}

// TestPause_AckOfPrePauseClaim verifies that a message claimed before the
// pause can still be acknowledged afterwards.
func TestPause_AckOfPrePauseClaim(t *testing.T) {
	h, store := newTestHandler(t)
	id := enqueueMessage(t, store, "orders", "claimed")

	// Claim the message, then pause.
	w := consumeNext(t, h, "orders")
	if w.Code != http.StatusOK {
		t.Fatalf("consume before pause = %d, want 200", w.Code)
	}
	if w := doPause(t, h, "orders", "pause"); w.Code != http.StatusOK {
		t.Fatalf("pause = %d, want 200", w.Code)
	}

	// The pre-pause claim is still ackable.
	req := httptest.NewRequest(http.MethodDelete, "/queues/orders/messages/"+id, nil)
	req.SetPathValue("name", "orders")
	req.SetPathValue("id", id)
	w = httptest.NewRecorder()
	h.ack(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("ack of pre-pause claim = %d, want 200; body: %s", w.Code, w.Body.String())
	}
}

// TestPause_InvalidQueueName verifies the endpoints validate queue names.
func TestPause_InvalidQueueName(t *testing.T) {
	h, _ := newTestHandler(t)
	for _, action := range []string{"pause", "resume"} {
		if w := doPause(t, h, "bad!name", action); w.Code != http.StatusBadRequest {
			t.Fatalf("%s with invalid name = %d, want 400", action, w.Code)
		}
	}
}

// TestConsume_EmptyVsPaused verifies the operator-visible distinction:
// an empty running queue answers 404, a paused one 409.
func TestConsume_EmptyVsPaused(t *testing.T) {
	h, _ := newTestHandler(t)

	if w := consumeNext(t, h, "empty-queue"); w.Code != http.StatusNotFound {
		t.Fatalf("consume empty queue = %d, want 404", w.Code)
	}

	if w := doPause(t, h, "empty-queue", "pause"); w.Code != http.StatusOK {
		t.Fatalf("pause = %d, want 200", w.Code)
	}
	if w := consumeNext(t, h, "empty-queue"); w.Code != http.StatusConflict {
		t.Fatalf("consume paused empty queue = %d, want 409", w.Code)
	}
}
