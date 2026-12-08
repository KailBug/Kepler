-- Session-level latest trace_id tracking column for Kepler (W4)

ALTER TABLE sessions
    ADD COLUMN IF NOT EXISTS last_trace_id TEXT NOT NULL DEFAULT '';
