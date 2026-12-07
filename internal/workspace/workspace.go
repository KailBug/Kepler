package workspace

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// Status represents a workspace lifecycle stage: created -> bound -> archived -> deleted.
type Status string

const (
	StatusCreated  Status = "created"
	StatusBound    Status = "bound"
	StatusArchived Status = "archived"
	StatusDeleted  Status = "deleted"
)

var (
	ErrNotFound          = errors.New("workspace not found")
	ErrAlreadyExists     = errors.New("workspace already exists")
	ErrInvalidTransition = errors.New("invalid workspace lifecycle transition")
	ErrInvalidSessionID  = errors.New("workspace session_id is required")
	ErrInvalidPath       = errors.New("workspace host_path is required")
	ErrInvalidSize       = errors.New("workspace size_bytes must be non-negative")
)

// Workspace tracks a session-isolated host directory bound into sandbox executions.
type Workspace struct {
	ID           string `json:"id"`
	SessionID    string `json:"sessionId"`
	HostPath     string `json:"hostPath"`
	Status       Status `json:"status"`
	SizeBytes    int64  `json:"sizeBytes"`
	CreatedAtMs  int64  `json:"createdAt"`
	UpdatedAtMs  int64  `json:"updatedAt"`
	BoundAtMs    int64  `json:"boundAt,omitempty"`
	ArchivedAtMs int64  `json:"archivedAt,omitempty"`
	DeletedAtMs  int64  `json:"deletedAt,omitempty"`
}

// ListFilter narrows workspace queries.
type ListFilter struct {
	SessionID string
	Status    Status
	Limit     int
}

// Store persists workspace metadata and enforces atomic lifecycle transitions.
type Store interface {
	Create(ctx context.Context, ws Workspace) (Workspace, error)
	Get(ctx context.Context, id string) (Workspace, error)
	// GetBySession returns the active (non-deleted) workspace for sessionID, or ErrNotFound.
	GetBySession(ctx context.Context, sessionID string) (Workspace, error)
	List(ctx context.Context, filter ListFilter) ([]Workspace, error)
	Transition(ctx context.Context, id string, to Status) (Workspace, error)
	UpdateSize(ctx context.Context, id string, sizeBytes int64) (Workspace, error)
}

// IsValidStatus reports whether s is a known lifecycle state.
func IsValidStatus(s Status) bool {
	switch s {
	case StatusCreated, StatusBound, StatusArchived, StatusDeleted:
		return true
	default:
		return false
	}
}

// CanTransition enforces the strict directed lifecycle: created -> bound -> archived -> deleted.
func CanTransition(from, to Status) bool {
	switch from {
	case StatusCreated:
		return to == StatusBound
	case StatusBound:
		return to == StatusArchived
	case StatusArchived:
		return to == StatusDeleted
	default:
		return false
	}
}

// ValidateTransition returns nil if from -> to is permitted, or an error wrapping ErrInvalidTransition.
func ValidateTransition(from, to Status) error {
	if !IsValidStatus(to) {
		return fmt.Errorf("%w: unknown target status %q", ErrInvalidTransition, to)
	}
	if !CanTransition(from, to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, from, to)
	}
	return nil
}

func validateNewWorkspace(ws Workspace) error {
	if strings.TrimSpace(ws.SessionID) == "" {
		return ErrInvalidSessionID
	}
	if strings.TrimSpace(ws.HostPath) == "" {
		return ErrInvalidPath
	}
	if ws.SizeBytes < 0 {
		return ErrInvalidSize
	}
	if ws.Status != "" && ws.Status != StatusCreated {
		return fmt.Errorf("%w: initial status must be %q (got %q)", ErrInvalidTransition, StatusCreated, ws.Status)
	}
	return nil
}
