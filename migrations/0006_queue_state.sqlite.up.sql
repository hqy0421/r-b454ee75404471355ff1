-- 0006_queue_state.sqlite.up.sql
-- Adds the per-queue state table backing durable pause/resume. A paused
-- queue keeps accepting enqueues but Dequeue refuses to hand out messages
-- until the pause is explicitly resumed. The row survives restarts, so a
-- maintenance pause is never lost when the process bounces.

CREATE TABLE IF NOT EXISTS shoebox_queues (
    queue      TEXT PRIMARY KEY,
    paused     INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);
