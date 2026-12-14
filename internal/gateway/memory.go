package gateway

import (
	"context"
	"sync"
	"time"
)

type idempotencyRecord struct {
	id               string
	idempotencyKey   string
	tenantID         string
	agentID          string
	sessionID        string
	turnID           string
	toolCallID       string
	toolName         string
	arguments        []byte
	classification   string
	riskLevel        string
	target           string
	httpMethod       string
	status           string
	reason           string
	reviewer         string
	reviewNote       string
	compensationNote string
	result           *CallResult
	leaseEpoch       int64
	leaseExpiresAtMs int64
	createdAtMs      int64
	updatedAtMs      int64
	stagedAtMs       int64
	approvedAtMs     int64
	committedAtMs    int64
	droppedAtMs      int64
	compensatedAtMs  int64
}

// MemoryStore is an in-memory implementation of Store for unit tests and KEPLER_STORE=memory mode.
type MemoryStore struct {
	mu       sync.Mutex
	now      func() time.Time
	leaseTTL time.Duration
	idem     map[string]idempotencyRecord
	audit    []AuditEntry
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		now:      time.Now,
		leaseTTL: DefaultIdempotencyLeaseTTL,
		idem:     make(map[string]idempotencyRecord),
	}
}

// WithClock overrides the clock used for idempotency lock expiry and audit timestamps.
func (s *MemoryStore) WithClock(fn func() time.Time) *MemoryStore {
	s.now = fn
	return s
}

// WithLeaseTTL overrides the default in_progress idempotency lock TTL.
func (s *MemoryStore) WithLeaseTTL(ttl time.Duration) *MemoryStore {
	if ttl > 0 {
		s.leaseTTL = ttl
	}
	return s
}

// LeaseTTL returns the configured in_progress idempotency lock TTL.
func (s *MemoryStore) LeaseTTL() time.Duration {
	return s.leaseTTL
}

func (s *MemoryStore) BeginIdempotency(_ context.Context, call CallContext, toolName string) (*CallResult, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now().UnixMilli()
	key := call.IdempotencyKey
	createdAt := now

	if rec, exists := s.idem[key]; exists {
		norm := NormalizeLedgerStatus(rec.status)
		if norm == LedgerStatusCommitted || norm == LedgerStatusCompensated {
			if rec.result != nil {
				cp := *rec.result
				return &cp, false, nil
			}
			return &CallResult{}, false, nil
		}
		if norm == LedgerStatusDropped {
			return nil, false, ErrSideEffectDropped
		}
		// Status is in_progress/executing: distinguish "actively executing" (unexpired) vs "hanging" (expired).
		if norm == LedgerStatusExecuting {
			if rec.leaseExpiresAtMs == 0 || now < rec.leaseExpiresAtMs {
				if call.LeaseEpoch > 0 && rec.leaseEpoch > 0 && call.LeaseEpoch < rec.leaseEpoch {
					return nil, false, ErrIdempotencyStaleEpoch
				}
				return nil, false, ErrIdempotencyInProgress
			}
			// Lock has expired ("hanging"): require strictly higher lease_epoch when previously epoched.
			if rec.leaseEpoch > 0 && call.LeaseEpoch <= rec.leaseEpoch {
				return nil, false, ErrIdempotencyStaleEpoch
			}
		}
		if rec.createdAtMs > 0 {
			createdAt = rec.createdAtMs
		}
	}

	s.idem[key] = idempotencyRecord{
		idempotencyKey:   key,
		tenantID:         call.TenantID,
		agentID:          call.AgentID,
		sessionID:        call.SessionID,
		turnID:           call.TurnID,
		toolCallID:       call.ToolCallID,
		toolName:         toolName,
		status:           IdempotencyStatusInProgress,
		leaseEpoch:       call.LeaseEpoch,
		leaseExpiresAtMs: now + s.leaseTTL.Milliseconds(),
		createdAtMs:      createdAt,
		updatedAtMs:      now,
	}
	return nil, true, nil
}

func (s *MemoryStore) RenewIdempotency(_ context.Context, key string, leaseEpoch int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.idem[key]
	if !ok || NormalizeLedgerStatus(rec.status) != LedgerStatusExecuting || rec.leaseEpoch != leaseEpoch {
		return false, nil
	}
	now := s.now().UnixMilli()
	rec.leaseExpiresAtMs = now + s.leaseTTL.Milliseconds()
	rec.updatedAtMs = now
	s.idem[key] = rec
	return true, nil
}

func (s *MemoryStore) FinishIdempotency(_ context.Context, key string, leaseEpoch int64, result CallResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := result
	now := s.now().UnixMilli()
	rec := s.idem[key]
	if rec.status != "" {
		norm := NormalizeLedgerStatus(rec.status)
		if norm == LedgerStatusCommitted || rec.leaseEpoch != leaseEpoch {
			return nil
		}
	} else {
		rec.idempotencyKey = key
		rec.createdAtMs = now
	}
	rec.status = IdempotencyStatusCompleted
	rec.result = &cp
	rec.leaseEpoch = leaseEpoch
	rec.leaseExpiresAtMs = 0
	rec.committedAtMs = now
	rec.updatedAtMs = now
	s.idem[key] = rec
	return nil
}

func (s *MemoryStore) AbortIdempotency(_ context.Context, key string, leaseEpoch int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.idem[key]; ok && NormalizeLedgerStatus(rec.status) == LedgerStatusExecuting && rec.leaseEpoch == leaseEpoch {
		if rec.stagedAtMs > 0 {
			rec.status = string(LedgerStatusApproved)
			rec.leaseExpiresAtMs = 0
			rec.updatedAtMs = s.now().UnixMilli()
			s.idem[key] = rec
		} else {
			delete(s.idem, key)
		}
	}
	return nil
}

func (s *MemoryStore) ReapExpiredIdempotency(_ context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now().UnixMilli()
	var reaped int64
	for k, rec := range s.idem {
		if NormalizeLedgerStatus(rec.status) == LedgerStatusExecuting && rec.leaseExpiresAtMs > 0 && rec.leaseExpiresAtMs <= now {
			if rec.stagedAtMs > 0 {
				rec.status = string(LedgerStatusApproved)
				rec.leaseExpiresAtMs = 0
				rec.updatedAtMs = now
				s.idem[k] = rec
			} else {
				delete(s.idem, k)
			}
			reaped++
		}
	}
	return reaped, nil
}

func (s *MemoryStore) RecordAudit(_ context.Context, entry AuditEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry.CreatedAtMs == 0 {
		entry.CreatedAtMs = s.now().UnixMilli()
	}
	s.audit = append(s.audit, entry)
	return nil
}

func (s *MemoryStore) ListAuditLogs(_ context.Context, filter AuditFilter) ([]AuditEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	var out []AuditEntry
	for i := len(s.audit) - 1; i >= 0; i-- {
		e := s.audit[i]
		if filter.TenantID != "" && e.TenantID != filter.TenantID {
			continue
		}
		if filter.AgentID != "" && e.AgentID != filter.AgentID {
			continue
		}
		if filter.SessionID != "" && e.SessionID != filter.SessionID {
			continue
		}
		if filter.ToolName != "" && e.ToolName != filter.ToolName {
			continue
		}
		out = append(out, e)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}
