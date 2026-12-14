-- Kepler MCP Gateway SQLite schema (Stage 2 / v0.3.0 Local-First)
-- Consolidated gateway tables matching PostgreSQL migrations 002 + 004 + 006.

CREATE TABLE IF NOT EXISTS tool_idempotency (
    idempotency_key     TEXT PRIMARY KEY,
    tool_name           TEXT NOT NULL,
    session_id          TEXT NOT NULL DEFAULT '',
    turn_id             TEXT NOT NULL DEFAULT '',
    status              TEXT NOT NULL,
    result              TEXT,
    lease_epoch         INTEGER NOT NULL DEFAULT 0,
    lease_expires_at_ms INTEGER NOT NULL DEFAULT 0,
    created_at_ms       INTEGER NOT NULL,
    updated_at_ms       INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tool_idempotency_in_progress_exp
    ON tool_idempotency (lease_expires_at_ms)
    WHERE status = 'in_progress';

CREATE TABLE IF NOT EXISTS tool_audit_logs (
    id              TEXT PRIMARY KEY,
    tenant_id       TEXT NOT NULL DEFAULT '',
    agent_id        TEXT NOT NULL DEFAULT '',
    session_id      TEXT NOT NULL DEFAULT '',
    turn_id         TEXT NOT NULL DEFAULT '',
    tool_call_id    TEXT NOT NULL DEFAULT '',
    idempotency_key TEXT NOT NULL DEFAULT '',
    tool_name       TEXT NOT NULL,
    arguments       TEXT NOT NULL DEFAULT '{}',
    status          TEXT NOT NULL,
    output_preview  TEXT NOT NULL DEFAULT '',
    error           TEXT NOT NULL DEFAULT '',
    duration_ms     INTEGER NOT NULL DEFAULT 0,
    created_at_ms   INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tool_audit_created_at ON tool_audit_logs (created_at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_tool_audit_session ON tool_audit_logs (session_id, created_at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_tool_audit_principal ON tool_audit_logs (tenant_id, agent_id, created_at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_tool_audit_agent ON tool_audit_logs (agent_id, created_at_ms DESC);
