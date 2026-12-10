-- Kepler MCP Gateway RBAC principal columns on audit trail (M2-W5-S4)

ALTER TABLE tool_audit_logs
    ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS agent_id  TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS idx_tool_audit_principal
    ON tool_audit_logs (tenant_id, agent_id, created_at_ms DESC);

CREATE INDEX IF NOT EXISTS idx_tool_audit_agent
    ON tool_audit_logs (agent_id, created_at_ms DESC);
