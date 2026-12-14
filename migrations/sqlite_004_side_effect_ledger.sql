-- Kepler Side-Effect Staging Ledger SQLite schema extension (Stage 2 / v0.3.0)
-- Extends tool_idempotency with full lifecycle tracking:
--   staged -> approved -> executing -> committed / dropped / compensated

ALTER TABLE tool_idempotency ADD COLUMN ledger_id TEXT NOT NULL DEFAULT '';
ALTER TABLE tool_idempotency ADD COLUMN tenant_id TEXT NOT NULL DEFAULT '';
ALTER TABLE tool_idempotency ADD COLUMN agent_id TEXT NOT NULL DEFAULT '';
ALTER TABLE tool_idempotency ADD COLUMN tool_call_id TEXT NOT NULL DEFAULT '';
ALTER TABLE tool_idempotency ADD COLUMN arguments TEXT NOT NULL DEFAULT '{}';
ALTER TABLE tool_idempotency ADD COLUMN classification TEXT NOT NULL DEFAULT '';
ALTER TABLE tool_idempotency ADD COLUMN risk_level TEXT NOT NULL DEFAULT '';
ALTER TABLE tool_idempotency ADD COLUMN target TEXT NOT NULL DEFAULT '';
ALTER TABLE tool_idempotency ADD COLUMN http_method TEXT NOT NULL DEFAULT '';
ALTER TABLE tool_idempotency ADD COLUMN reason TEXT NOT NULL DEFAULT '';
ALTER TABLE tool_idempotency ADD COLUMN reviewer TEXT NOT NULL DEFAULT '';
ALTER TABLE tool_idempotency ADD COLUMN review_note TEXT NOT NULL DEFAULT '';
ALTER TABLE tool_idempotency ADD COLUMN compensation_note TEXT NOT NULL DEFAULT '';
ALTER TABLE tool_idempotency ADD COLUMN staged_at_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE tool_idempotency ADD COLUMN approved_at_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE tool_idempotency ADD COLUMN committed_at_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE tool_idempotency ADD COLUMN dropped_at_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE tool_idempotency ADD COLUMN compensated_at_ms INTEGER NOT NULL DEFAULT 0;

CREATE UNIQUE INDEX IF NOT EXISTS idx_tool_idempotency_ledger_id
    ON tool_idempotency (ledger_id)
    WHERE ledger_id <> '';

CREATE INDEX IF NOT EXISTS idx_tool_idempotency_status_updated
    ON tool_idempotency (status, updated_at_ms DESC);

CREATE INDEX IF NOT EXISTS idx_tool_idempotency_session_status
    ON tool_idempotency (session_id, status, updated_at_ms DESC);

CREATE INDEX IF NOT EXISTS idx_tool_idempotency_executing_exp
    ON tool_idempotency (lease_expires_at_ms)
    WHERE status IN ('in_progress', 'executing');
