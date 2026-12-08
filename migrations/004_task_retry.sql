-- Kepler Durable Runtime task retry/dead-letter and idempotency lock lease extensions (M2-W1-S1)

ALTER TABLE IF EXISTS tasks
    ADD COLUMN IF NOT EXISTS attempts               INT    NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS max_attempts           INT    NOT NULL DEFAULT 3,
    ADD COLUMN IF NOT EXISTS last_error_at_ms       BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS cancel_requested_at_ms BIGINT NOT NULL DEFAULT 0;

ALTER TABLE IF EXISTS tool_idempotency
    ADD COLUMN IF NOT EXISTS lease_epoch         BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS lease_expires_at_ms BIGINT NOT NULL DEFAULT 0;

DO $$
BEGIN
    IF to_regclass('tool_idempotency') IS NOT NULL THEN
        CREATE INDEX IF NOT EXISTS idx_tool_idempotency_in_progress_exp
            ON tool_idempotency (lease_expires_at_ms)
            WHERE status = 'in_progress';
    END IF;
END $$;
