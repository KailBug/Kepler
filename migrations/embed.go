package migrations

import _ "embed"

// InitSQL is the initial PostgreSQL schema for Kepler Durable Runtime.
//
//go:embed 001_init.sql
var InitSQL string

// GatewaySQL is the PostgreSQL schema for MCP Gateway idempotency and audit logging.
//
//go:embed 002_gateway.sql
var GatewaySQL string

// TraceSQL adds session-level trace correlation metadata.
//
//go:embed 003_trace.sql
var TraceSQL string

// TaskRetrySQL adds task retry/dead-letter/cancellation fields and idempotency lock expiry.
//
//go:embed 004_task_retry.sql
var TaskRetrySQL string

// WorkspaceSQL creates the sandbox workspaces lifecycle table and partial unique index.
//
//go:embed 005_workspace.sql
var WorkspaceSQL string

// RBACAuditSQL adds tenant_id and agent_id principal columns and indexes to tool_audit_logs.
//
//go:embed 006_rbac_audit.sql
var RBACAuditSQL string

// SideEffectLedgerSQL upgrades tool_idempotency to the full Side-Effect Staging Ledger schema.
//
//go:embed 007_side_effect_ledger.sql
var SideEffectLedgerSQL string

// All returns all embedded SQL migrations in execution order.
func All() []string {
	return []string{InitSQL, GatewaySQL, TraceSQL, TaskRetrySQL, WorkspaceSQL, RBACAuditSQL, SideEffectLedgerSQL}
}
