-- Kepler Sandbox Workspace SQLite schema (Stage 2 / v0.3.0 Local-First)
-- Matches PostgreSQL migration 005_workspace.sql.

CREATE TABLE IF NOT EXISTS workspaces (
    id             TEXT PRIMARY KEY,
    session_id     TEXT NOT NULL,
    host_path      TEXT NOT NULL,
    status         TEXT NOT NULL DEFAULT 'created' CHECK (status IN ('created', 'bound', 'archived', 'deleted')),
    size_bytes     INTEGER NOT NULL DEFAULT 0,
    created_at_ms  INTEGER NOT NULL,
    updated_at_ms  INTEGER NOT NULL,
    bound_at_ms    INTEGER NOT NULL DEFAULT 0,
    archived_at_ms INTEGER NOT NULL DEFAULT 0,
    deleted_at_ms  INTEGER NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_workspaces_active_session
    ON workspaces (session_id)
    WHERE status <> 'deleted';

CREATE INDEX IF NOT EXISTS idx_workspaces_status_updated
    ON workspaces (status, updated_at_ms DESC);
