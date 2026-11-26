// Package storage defines the Storage interface that abstracts over the
// queue's persistence layer. The broker only ever talks to Storage; the
// concrete backend (Memory, SQLite, Postgres) is selected at New() time.
package storage

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strconv"
	"time"
)

// Message is the storage-layer view of a queued message. It mirrors the
// public shoebox.Message so callers don't need to translate between the
// two; the broker is the only package that does so.
type Message struct {
	ID          string
	Queue       string
	Payload     []byte
	Attempts    int
	MaxRetries  int
	CreatedAt   time.Time
	ScheduledAt time.Time
	DedupeKey   string
	Metadata    map[string]string

	// Priority is the delivery hint. Higher values are dequeued first
	// (priority DESC) within the same due window; ties break by
	// created_at ASC. Zero (the default) is the lowest priority.
	Priority int

	// Error is set when the message is moved to the dead-letter queue; it
	// holds the last handler error. Empty for live messages.
	Error string

	// DeadAt is set when the message is moved to the dead-letter queue; it
	// records the time of dead-lettering. Zero for live messages.
	DeadAt time.Time
}

// Schedule is a persistent periodic enqueue definition.
type Schedule struct {
	ID             string
	Queue          string
	Payload        []byte
	EnqueueOptions []byte
	Interval       time.Duration

	NextRunAt time.Time
	Enabled   bool
	CreatedAt time.Time
	UpdatedAt time.Time
}

func nonNegativeUint64(v int64) uint64 {
	if v < 0 {
		return 0
	}
	return uint64(v)
}

func deadLetterMessage(queue string, msg Message, err error, now time.Time) Message {
	msg.Queue = queue + ".dlq"
	msg.ID = NewMessageID()
	msg.ScheduledAt = now
	msg.DeadAt = now
	msg.Error = ""
	if err != nil {
		msg.Error = err.Error()
	}
	return msg
}

func replayMessage(queue string, msg Message, now time.Time) Message {
	msg.Queue = queue
	msg.ScheduledAt = now
	msg.Error = ""
	msg.DeadAt = time.Time{}
	return msg
}

func periodicMessage(schedule Schedule, now time.Time) Message {
	return Message{
		ID:          NewMessageID(),
		Queue:       schedule.Queue,
		Payload:     append([]byte(nil), schedule.Payload...),
		CreatedAt:   now,
		ScheduledAt: now,
	}
}

// ScheduleStore persists periodic enqueue definitions and executes one
// occurrence atomically with its cadence advance.
type ScheduleStore interface {
	CreateSchedule(ctx context.Context, schedule Schedule) error
	UpdateSchedule(ctx context.Context, schedule Schedule) error
	DeleteSchedule(ctx context.Context, id string) error
	ListSchedules(ctx context.Context, queue string) ([]Schedule, error)
	RunSchedule(ctx context.Context, schedule Schedule, now, next time.Time) (bool, error)
	DueSchedules(ctx context.Context, now time.Time, limit int) ([]Schedule, error)
}

var ErrScheduleExists = errors.New("shoebox/storage: schedule already exists")

// QueueStats is the storage-layer view of queue statistics.
type QueueStats struct {
	Queue     string
	Depth     int
	Processed uint64
	Errors    uint64
	Retries   uint64
	Dead      uint64

	// Paused reports whether the queue is paused for maintenance. A paused
	// queue can have Depth > 0 (messages accumulate) while delivering
	// nothing, so operators must read Paused to distinguish "paused" from
	// "empty".
	Paused bool
}

// ErrEmpty is returned by Dequeue when no messages are available.
var ErrEmpty = errors.New("shoebox/storage: queue empty")

// ErrPaused is returned by Dequeue when the queue is paused. It is distinct
// from ErrEmpty so callers (and operators, via the API) can tell "paused for
// maintenance" apart from "nothing to deliver".
var ErrPaused = errors.New("shoebox/storage: queue paused")

// QueueStateStore persists per-queue pause state. Backends that implement it
// (SQLite, Postgres, Memory) keep the pause decision across restarts and
// share it between every consumer of the same storage — the embedded
// dispatcher and the HTTP pull API alike.
//
// SetQueuePaused is idempotent and only writes the queue-state row; it never
// touches queued messages, so repeated pause/resume cycles leave message
// positions and scheduled times untouched. QueuePaused reports false for
// queues with no state row. PausedQueues lists every queue currently paused
// and is used on startup to restore pause decisions.
type QueueStateStore interface {
	SetQueuePaused(ctx context.Context, queue string, paused bool) error
	QueuePaused(ctx context.Context, queue string) (bool, error)
	PausedQueues(ctx context.Context) ([]string, error)
}

// Storage is the interface every backend implements.
//
// Enqueue persists a new message. EnqueueBatch persists multiple messages in
// one committed operation. Dequeue returns up to `limit` messages that are due
// (ScheduledAt <= now), atomically transitioning them to an in-flight state
// (SQLite/Postgres: status='processing'; Memory: removed from the pending
// slice). Dequeue on a paused queue returns ErrPaused, while Ack and AckBatch
// still confirm messages claimed before the pause; they confirm successful
// processing and remove messages.
//
// Retry atomically records a failed delivery and persists the updated
// message for a future delivery. DeadLetter atomically moves a failed
// message to its queue's DLQ and records the terminal outcome. Replay
// atomically moves a DLQ message back to its source queue. List returns
// dead messages from a queue. Reclaim transitions stale in-flight messages
// back to pending (crash recovery; called once during open of a persistent
// backend).
type Storage interface {
	Enqueue(ctx context.Context, queue string, m Message) error
	EnqueueBatch(ctx context.Context, queue string, messages []Message) error
	Dequeue(ctx context.Context, queue string, limit int) ([]Message, error)
	Ack(ctx context.Context, queue string, msgID string) error
	AckBatch(ctx context.Context, queue string, msgIDs []string) error
	Retry(ctx context.Context, queue string, m Message, err error) error
	DeadLetter(ctx context.Context, queue string, m Message, err error) error
	Replay(ctx context.Context, queue string, msgID string) error
	Stats(ctx context.Context, queue string) (QueueStats, error)
	List(ctx context.Context, queue string, limit int) ([]Message, error)
	Reclaim(ctx context.Context, queue string) error
	Close() error
}

// NewMessageID returns a 16-byte random hex string suitable for use as a
// message ID. We avoid pulling in a UUID library to keep the dependency
// surface small (see ADR 0004). If crypto/rand fails (unrecoverable on a
// healthy system) it falls back to a time-based identifier so we never
// panic in a user's hot path.
func NewMessageID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		now := time.Now().UnixNano()
		return "ts-" + hex.EncodeToString([]byte(strconv.FormatInt(now, 10)))
	}
	return hex.EncodeToString(b[:])
}
