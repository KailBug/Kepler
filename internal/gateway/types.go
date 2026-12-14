package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

var (
	ErrToolNotFound            = errors.New("tool not found")
	ErrToolAlreadyRegistered   = errors.New("tool already registered")
	ErrIdempotencyInProgress   = errors.New("idempotent tool call is already in progress")
	ErrIdempotencyStaleEpoch   = errors.New("stale lease epoch for idempotent tool call")
	ErrUnauthorized            = errors.New("unauthorized caller")
	ErrLedgerNotFound          = errors.New("side-effect ledger entry not found")
	ErrInvalidLedgerTransition = errors.New("invalid side-effect ledger state transition")
	ErrSideEffectDropped       = errors.New("side effect was dropped by reviewer")
)

const (
	IdempotencyStatusInProgress = "in_progress"
	IdempotencyStatusCompleted  = "completed"

	DefaultIdempotencyLeaseTTL     = 2 * time.Minute
	DefaultIdempotencyReapInterval = 30 * time.Second
)

// ToolAnnotations mirrors standard MCP ToolAnnotations (2025-03-26).
// Pointer booleans distinguish explicit declarations from omitted/unknown hints so
// the Side-Effect Classifier can default conservatively on unannotated external tools.
type ToolAnnotations struct {
	ReadOnlyHint    *bool `json:"readOnlyHint,omitempty"`
	DestructiveHint *bool `json:"destructiveHint,omitempty"`
	IdempotentHint  *bool `json:"idempotentHint,omitempty"`
	OpenWorldHint   *bool `json:"openWorldHint,omitempty"`
}

// BoolPtr allocates a pointer to b (convenience helper for ToolAnnotations).
func BoolPtr(b bool) *bool { return &b }

// ToolMetadata describes an MCP tool exposed by the Gateway.
type ToolMetadata struct {
	Name            string           `json:"name"`
	Description     string           `json:"description"`
	InputSchema     json.RawMessage  `json:"inputSchema"`
	Annotations     *ToolAnnotations `json:"annotations,omitempty"`
	RequireApproval bool             `json:"requireApproval,omitempty"`
	PolicyEffect    string           `json:"policyEffect,omitempty"`
	PolicyReason    string           `json:"policyReason,omitempty"`
}

// CallContext carries governance, identity, tracing, and idempotency context into tool handlers.
type CallContext struct {
	TenantID       string
	AgentID        string
	SessionID      string
	TurnID         string
	ToolCallID     string
	IdempotencyKey string
	LeaseEpoch     int64
}

// CallResult is the normalized MCP tool output stored in idempotency cache and returned to callers.
type CallResult struct {
	Content string `json:"content"`
	IsError bool   `json:"isError,omitempty"`
}

// ToolHandler executes a registered tool with validated JSON arguments.
type ToolHandler func(ctx context.Context, call CallContext, args json.RawMessage) (CallResult, error)

// Tool bundles MCP metadata with its server-side execution handler.
type Tool struct {
	Metadata ToolMetadata
	Handler  ToolHandler
}

// AuditEntry records every tool invocation passing through the MCP Gateway.
type AuditEntry struct {
	ID             string          `json:"id"`
	TenantID       string          `json:"tenantId,omitempty"`
	AgentID        string          `json:"agentId,omitempty"`
	SessionID      string          `json:"sessionId,omitempty"`
	TurnID         string          `json:"turnId,omitempty"`
	ToolCallID     string          `json:"toolCallId,omitempty"`
	IdempotencyKey string          `json:"idempotencyKey,omitempty"`
	ToolName       string          `json:"toolName"`
	Arguments      json.RawMessage `json:"arguments"`
	Status         string          `json:"status"` // "ok" | "error" | "cached" | "denied"
	OutputPreview  string          `json:"outputPreview,omitempty"`
	Error          string          `json:"error,omitempty"`
	DurationMs     int64           `json:"durationMs"`
	CreatedAtMs    int64           `json:"createdAtMs"`
}

// AuditFilter controls audit log listing queries.
type AuditFilter struct {
	TenantID  string
	AgentID   string
	SessionID string
	ToolName  string
	Limit     int
}

// Store persists MCP Gateway idempotency state and audit logs.
type Store interface {
	// BeginIdempotency reserves call.IdempotencyKey under call.LeaseEpoch.
	// - Completed record: returns (cached, false, nil).
	// - Unexpired in_progress record ("actively executing"): returns (nil, false, ErrIdempotencyInProgress),
	//   or ErrIdempotencyStaleEpoch if caller carries a strictly older positive epoch.
	// - Expired in_progress record ("hanging"): allows takeover when call.LeaseEpoch > prevEpoch
	//   (or when prevEpoch == 0), otherwise returns ErrIdempotencyStaleEpoch.
	BeginIdempotency(ctx context.Context, call CallContext, toolName string) (cached *CallResult, acquired bool, err error)
	// RenewIdempotency extends lease_expires_at_ms while a tool handler is actively executing.
	RenewIdempotency(ctx context.Context, key string, leaseEpoch int64) (bool, error)
	FinishIdempotency(ctx context.Context, key string, leaseEpoch int64, result CallResult) error
	AbortIdempotency(ctx context.Context, key string, leaseEpoch int64) error
	// ReapExpiredIdempotency deletes hanging in_progress records whose lease_expires_at_ms has passed.
	ReapExpiredIdempotency(ctx context.Context) (int64, error)

	RecordAudit(ctx context.Context, entry AuditEntry) error
	ListAuditLogs(ctx context.Context, filter AuditFilter) ([]AuditEntry, error)
}

// Redact replaces every non-empty secret value with "[REDACTED]" to prevent credential leakage.
func Redact(text string, secrets []string) string {
	out := text
	for _, s := range secrets {
		if len(s) >= 4 {
			out = strings.ReplaceAll(out, s, "[REDACTED]")
		}
	}
	return out
}
