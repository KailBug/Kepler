-- Kepler Sandbox Workspace lifecycle persistence table (M2-W4-S4)
-- State machine: created -> bound -> archived -> deleted

CREATE TABLE IF NOT EXISTS workspaces (
    id             TEXT PRIMARY KEY,
    session_id     TEXT NOT NULL,
    host_path      TEXT NOT NULL,
    status         TEXT NOT NULL DEFAULT 'created',
    size_bytes     BIGINT NOT NULL DEFAULT 0,
    created_at_ms  BIGINT NOT NULL,
    updated_at_ms  BIGINT NOT NULL,
    bound_at_ms    BIGINT NOT NULL DEFAULT 0,
    archived_at_ms BIGINT NOT NULL DEFAULT 0,
    deleted_at_ms  BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT chk_workspaces_status CHECK (status IN ('created', 'bound', 'archived', 'deleted'))
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_workspaces_active_session
    ON workspaces (session_id)
    WHERE status <> 'deleted';

CREATE INDEX IF NOT EXISTS idx_workspaces_status_updated
    ON workspaces (status, updated_at_ms DESC);
