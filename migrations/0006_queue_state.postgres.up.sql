-- 0006_queue_state.postgres.up.sql
-- Adds the per-queue state table backing durable pause/resume. A paused
-- queue keeps accepting enqueues but Dequeue refuses to hand out messages
-- until the pause is explicitly resumed. The row survives restarts, so a
-- maintenance pause is never lost when the process bounces.

CREATE TABLE IF NOT EXISTS shoebox_queues (
    queue      TEXT PRIMARY KEY,
    paused     BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
