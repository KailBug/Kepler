package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

var (
	ErrNotFound         = errors.New("not found")
	ErrSessionBusy      = errors.New("session is busy")
	ErrNotWaitingReview = errors.New("session is not waiting for approval")
	ErrStaleEpoch       = errors.New("stale lease epoch")
	ErrSeqConflict      = errors.New("event sequence conflict")
	ErrTaskCancelled    = errors.New("task is cancelled")
	ErrTaskDeadLettered = errors.New("task is dead-lettered")
	ErrTaskTerminal     = errors.New("task is already in terminal state")
)

const (
	SessionStatusIdle            = "idle"
	SessionStatusRunning         = "running"
	SessionStatusWaitingApproval = "waiting_approval"

	TaskStatusPending      = "pending"
	TaskStatusLeased       = "leased"
	TaskStatusCompleted    = "completed"
	TaskStatusSuspended    = "suspended"
	TaskStatusFailed       = "failed"
	TaskStatusCancelled    = "cancelled"
	TaskStatusDeadLettered = "dead_lettered"

	EventTypeTaskDeadLettered = "task-dead-lettered"

	DefaultMaxTaskAttempts = 3
)

// IsTerminalTaskStatus reports whether status is a final non-reschedulable task state.
func IsTerminalTaskStatus(status string) bool {
	switch status {
	case TaskStatusCompleted, TaskStatusFailed, TaskStatusCancelled, TaskStatusDeadLettered:
		return true
	default:
		return false
	}
}

// Session mirrors kepler.v1.SessionInfo.
type Session struct {
	ID             string `json:"id"`
	AgentID        string `json:"agentId"`
	Title          string `json:"title"`
	Status         string `json:"status"`
	LastSeq        int64  `json:"lastSeq"`
	ActiveWorkerID string `json:"activeWorkerId"`
	LeaseEpoch     int64  `json:"leaseEpoch"`
	LastTraceID    string `json:"traceId,omitempty"`
	CreatedAtMs    int64  `json:"createdAtMs"`
	UpdatedAtMs    int64  `json:"updatedAtMs"`
}

// Event mirrors kepler.v1.SessionEvent for storage backends (PostgreSQL / Memory).
type Event struct {
	ID        string          `json:"id"`
	Seq       int64           `json:"seq"`
	SessionID string          `json:"sessionId"`
	TurnID    string          `json:"turnId"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload"`
	TsMs      int64           `json:"tsMs"`
}

// TaskDeadLetteredPayload is the JSON payload persisted for EventTypeTaskDeadLettered events.
type TaskDeadLetteredPayload struct {
	TaskID      string `json:"taskId"`
	Attempts    int    `json:"attempts"`
	MaxAttempts int    `json:"maxAttempts"`
	Error       string `json:"error"`
}

// Lease represents a fencing token granted to a worker for a task.
type Lease struct {
	LeaseID         string `json:"leaseId"`
	Epoch           int64  `json:"epoch"`
	ExpiresAtMs     int64  `json:"expiresAtMs"`
	CancelRequested bool   `json:"cancelRequested,omitempty"`
}

// Task represents a unit of work queued for a Harness Worker.
type Task struct {
	ID                  string `json:"id"`
	SessionID           string `json:"sessionId"`
	TurnID              string `json:"turnId"`
	AgentID             string `json:"agentId"`
	Status              string `json:"status"`
	WorkerID            string `json:"workerId"`
	Lease               Lease  `json:"lease"`
	Attempts            int    `json:"attempts"`
	MaxAttempts         int    `json:"maxAttempts"`
	LastErrorAtMs       int64  `json:"lastErrorAtMs,omitempty"`
	CancelRequestedAtMs int64  `json:"cancelRequestedAtMs,omitempty"`
	Traceparent         string `json:"traceparent"`
	Error               string `json:"error"`
	CreatedAtMs         int64  `json:"createdAtMs"`
	UpdatedAtMs         int64  `json:"updatedAtMs"`
}

// AcquiredTask is returned to a worker when it claims a task.
type AcquiredTask struct {
	Task   Task
	Events []Event
}

// WorkerRegistration records an online Harness Worker.
type WorkerRegistration struct {
	WorkerID     string
	Runtime      string
	Version      string
	Capabilities []string
}

// WorkerInfo is a snapshot of a registered worker for Console visibility.
type WorkerInfo struct {
	ID              string   `json:"id"`
	Runtime         string   `json:"runtime"`
	Version         string   `json:"version"`
	Capabilities    []string `json:"capabilities"`
	ActiveTasks     int32    `json:"activeTasks"`
	LastHeartbeatMs int64    `json:"lastHeartbeatMs"`
	CreatedAtMs     int64    `json:"createdAtMs"`
}

// EventStore is the minimal event-sourcing persistence interface.
type EventStore interface {
	AppendEvents(ctx context.Context, sessionID, leaseID string, epoch int64, events []Event) (lastSeq int64, err error)
	ListEvents(ctx context.Context, sessionID string, sinceSeq int64) ([]Event, error)
}

// Store is the full pluggable persistence & scheduling contract for Durable Runtime.
type Store interface {
	EventStore

	// Worker lifecycle & task scheduling
	RegisterWorker(ctx context.Context, reg WorkerRegistration) error
	HeartbeatWorker(ctx context.Context, workerID string, activeTasks int32) error
	ListWorkers(ctx context.Context) ([]WorkerInfo, error)
	ListCancelledTasks(ctx context.Context, workerID string) ([]string, error)
	AcquireTask(ctx context.Context, workerID string, leaseTTL time.Duration) (*AcquiredTask, error)
	RenewLease(ctx context.Context, taskID, leaseID string, epoch int64, leaseTTL time.Duration) (Lease, error)
	CompleteTask(ctx context.Context, taskID, leaseID string, epoch int64) error
	SuspendTask(ctx context.Context, taskID, leaseID string, epoch int64, reason string) error
	FailTask(ctx context.Context, taskID, leaseID string, epoch int64, errMsg string, retryable bool) error

	// User-facing session & task operations
	CreateSession(ctx context.Context, agentID string) (Session, error)
	ListSessions(ctx context.Context, agentID string, limit int) ([]Session, error)
	GetSession(ctx context.Context, sessionID string) (Session, []Event, error)
	GetTask(ctx context.Context, taskID string) (Task, error)
	SubmitUserMessage(ctx context.Context, sessionID, text string) (turnID string, ev Event, task Task, err error)
	ResolveApproval(ctx context.Context, sessionID, toolCallID string, approved bool, reason string) (Event, Task, error)
	ResumeSession(ctx context.Context, sessionID string) (Task, error)
	CancelSession(ctx context.Context, sessionID string) error
	CancelTask(ctx context.Context, taskID string) error
}
