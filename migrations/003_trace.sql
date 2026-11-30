-- Kepler 会话级最新 trace_id 追踪字段（W4）

ALTER TABLE sessions
    ADD COLUMN IF NOT EXISTS last_trace_id TEXT NOT NULL DEFAULT '';
