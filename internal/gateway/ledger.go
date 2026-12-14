package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// LedgerStatus represents a Side-Effect Ledger entry's lifecycle state:
//
//	staged -> approved -> executing -> committed / dropped / compensated
//
// Legacy direct-execution idempotency statuses ("in_progress" / "completed") map
// semantically onto "executing" / "committed" via NormalizeLedgerStatus.
type LedgerStatus string

const (
	LedgerStatusStaged      LedgerStatus = "staged"
	LedgerStatusApproved    LedgerStatus = "approved"
	LedgerStatusExecuting   LedgerStatus = "executing"
	LedgerStatusCommitted   LedgerStatus = "committed"
	LedgerStatusDropped     LedgerStatus = "dropped"
	LedgerStatusCompensated LedgerStatus = "compensated"
)

// NormalizeLedgerStatus maps legacy idempotency statuses ("in_progress", "completed")
// onto canonical Side-Effect Ledger statuses while leaving canonical statuses intact.
func NormalizeLedgerStatus(raw string) LedgerStatus {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(LedgerStatusStaged):
		return LedgerStatusStaged
	case string(LedgerStatusApproved):
		return LedgerStatusApproved
	case string(LedgerStatusExecuting), IdempotencyStatusInProgress:
		return LedgerStatusExecuting
	case string(LedgerStatusCommitted), IdempotencyStatusCompleted:
		return LedgerStatusCommitted
	case string(LedgerStatusDropped):
		return LedgerStatusDropped
	case string(LedgerStatusCompensated):
		return LedgerStatusCompensated
	default:
		return LedgerStatus(strings.ToLower(strings.TrimSpace(raw)))
	}
}

// IsValidLedgerStatus reports whether status is a canonical Side-Effect Ledger state.
func IsValidLedgerStatus(status LedgerStatus) bool {
	switch status {
	case LedgerStatusStaged, LedgerStatusApproved, LedgerStatusExecuting,
		LedgerStatusCommitted, LedgerStatusDropped, LedgerStatusCompensated:
		return true
	default:
		return false
	}
}

// CanTransitionLedger enforces the strict directed Side-Effect Ledger state machine:
//
//	staged    -> approved | dropped
//	approved  -> executing | dropped
//	executing -> committed | approved (on execution abort/timeout recovery)
//	committed -> compensated
func CanTransitionLedger(from, to LedgerStatus) bool {
	from = NormalizeLedgerStatus(string(from))
	to = NormalizeLedgerStatus(string(to))
	switch from {
	case LedgerStatusStaged:
		return to == LedgerStatusApproved || to == LedgerStatusDropped
	case LedgerStatusApproved:
		return to == LedgerStatusExecuting || to == LedgerStatusDropped
	case LedgerStatusExecuting:
		return to == LedgerStatusCommitted || to == LedgerStatusApproved
	case LedgerStatusCommitted:
		return to == LedgerStatusCompensated
	default:
		return false
	}
}

// ValidateLedgerTransition returns nil when from -> to is permitted, or wraps ErrInvalidLedgerTransition.
func ValidateLedgerTransition(from, to LedgerStatus) error {
	normTo := NormalizeLedgerStatus(string(to))
	if !IsValidLedgerStatus(normTo) {
		return fmt.Errorf("%w: unknown target status %q", ErrInvalidLedgerTransition, to)
	}
	normFrom := NormalizeLedgerStatus(string(from))
	if !CanTransitionLedger(normFrom, normTo) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidLedgerTransition, normFrom, normTo)
	}
	return nil
}

// SideEffectEntry records an intercepted or committed external side effect in the Side-Effect Ledger.
type SideEffectEntry struct {
	ID               string          `json:"id"`
	IdempotencyKey   string          `json:"idempotencyKey"`
	TenantID         string          `json:"tenantId,omitempty"`
	AgentID          string          `json:"agentId,omitempty"`
	SessionID        string          `json:"sessionId,omitempty"`
	TurnID           string          `json:"turnId,omitempty"`
	ToolCallID       string          `json:"toolCallId,omitempty"`
	ToolName         string          `json:"toolName"`
	Arguments        json.RawMessage `json:"arguments"`
	Classification   string          `json:"classification,omitempty"`
	RiskLevel        string          `json:"riskLevel,omitempty"`
	Target           string          `json:"target,omitempty"`
	HTTPMethod       string          `json:"httpMethod,omitempty"`
	Status           LedgerStatus    `json:"status"`
	Reason           string          `json:"reason,omitempty"`
	Reviewer         string          `json:"reviewer,omitempty"`
	ReviewNote       string          `json:"reviewNote,omitempty"`
	CompensationNote string          `json:"compensationNote,omitempty"`
	Result           *CallResult     `json:"result,omitempty"`
	LeaseEpoch       int64           `json:"leaseEpoch,omitempty"`
	LeaseExpiresAtMs int64           `json:"leaseExpiresAtMs,omitempty"`
	CreatedAtMs      int64           `json:"createdAtMs"`
	UpdatedAtMs      int64           `json:"updatedAtMs"`
	StagedAtMs       int64           `json:"stagedAtMs,omitempty"`
	ApprovedAtMs     int64           `json:"approvedAtMs,omitempty"`
	CommittedAtMs    int64           `json:"committedAtMs,omitempty"`
	DroppedAtMs      int64           `json:"droppedAtMs,omitempty"`
	CompensatedAtMs  int64           `json:"compensatedAtMs,omitempty"`
}

// StagedReceipt is the structured JSON payload returned to an AI coding agent when
// an external write is intercepted into the Side-Effect Staging Ledger.
type StagedReceipt struct {
	Staged         bool         `json:"staged"`
	LedgerID       string       `json:"ledgerId"`
	IdempotencyKey string       `json:"idempotencyKey"`
	Status         LedgerStatus `json:"status"`
	ToolName       string       `json:"toolName"`
	Classification string       `json:"classification,omitempty"`
	RiskLevel      string       `json:"riskLevel,omitempty"`
	Target         string       `json:"target,omitempty"`
	HTTPMethod     string       `json:"httpMethod,omitempty"`
	Reason         string       `json:"reason,omitempty"`
	Message        string       `json:"message"`
}

// LedgerFilter narrows Side-Effect Ledger list queries.
type LedgerFilter struct {
	TenantID  string
	AgentID   string
	SessionID string
	ToolName  string
	Status    LedgerStatus
	Limit     int
}

// LedgerStore extends Gateway persistence with full Side-Effect Ledger lifecycle operations.
type LedgerStore interface {
	// StageSideEffect creates a new staged ledger entry keyed by entry.IdempotencyKey.
	// If an entry with the same IdempotencyKey already exists, returns (existing, false, nil)
	// without mutating it.
	StageSideEffect(ctx context.Context, entry SideEffectEntry) (existing SideEffectEntry, created bool, err error)

	// GetSideEffect retrieves a ledger entry by its ledger ID or idempotency key.
	GetSideEffect(ctx context.Context, idOrKey string) (SideEffectEntry, error)

	// ListSideEffects returns ledger entries ordered by updated_at_ms DESC.
	ListSideEffects(ctx context.Context, filter LedgerFilter) ([]SideEffectEntry, error)

	// ApproveSideEffect transitions staged -> approved.
	ApproveSideEffect(ctx context.Context, idOrKey, reviewer, note string) (SideEffectEntry, error)

	// DropSideEffect transitions staged|approved -> dropped.
	DropSideEffect(ctx context.Context, idOrKey, reviewer, note string) (SideEffectEntry, error)

	// BeginApprovedExecution atomically claims an approved entry (approved -> executing)
	// or takes over an expired executing lease under a strictly higher leaseEpoch.
	// - If already committed/compensated: returns (entry, false, nil).
	// - If dropped: returns (entry, false, ErrSideEffectDropped).
	// - If actively executing (unexpired): returns (entry, false, ErrIdempotencyInProgress) or ErrIdempotencyStaleEpoch.
	// - If still staged: returns (entry, false, ErrInvalidLedgerTransition).
	BeginApprovedExecution(ctx context.Context, idOrKey string, leaseEpoch int64) (entry SideEffectEntry, acquired bool, err error)

	// AbortApprovedExecution reverts an executing entry back to approved (preserving reviewer approval)
	// when execution fails before committing, fenced by leaseEpoch.
	AbortApprovedExecution(ctx context.Context, idOrKey string, leaseEpoch int64) error

	// CommitSideEffect transitions executing -> committed and persists the scrubbed CallResult,
	// fenced by leaseEpoch.
	CommitSideEffect(ctx context.Context, idOrKey string, leaseEpoch int64, result CallResult) (SideEffectEntry, error)

	// CompensateSideEffect transitions committed -> compensated with reviewer attribution and note.
	CompensateSideEffect(ctx context.Context, idOrKey, reviewer, note string) (SideEffectEntry, error)
}
