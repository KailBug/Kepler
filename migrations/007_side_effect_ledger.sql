-- Kepler Side-Effect Staging Ledger schema extension on tool_idempotency (Stage 2 / v0.3.0)
-- Upgrades tool_idempotency to full lifecycle state machine:
--   staged -> approved -> executing -> committed / dropped / compensated
-- (Legacy direct-execution statuses in_progress / completed remain supported.)

ALTER TABLE IF EXISTS tool_idempotency
    ADD COLUMN IF NOT EXISTS ledger_id         TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS tenant_id         TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS agent_id          TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS tool_call_id      TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS arguments         JSONB  NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS classification    TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS risk_level        TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS target            TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS http_method       TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS reason            TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS reviewer          TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS review_note       TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS compensation_note TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS staged_at_ms      BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS approved_at_ms    BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS committed_at_ms   BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS dropped_at_ms     BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS compensated_at_ms BIGINT NOT NULL DEFAULT 0;

DO $$
BEGIN
    IF to_regclass('tool_idempotency') IS NOT NULL THEN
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
    END IF;
END $$;
