package gateway

import (
	"context"
	"sync"
	"time"
)

type idempotencyRecord struct {
	status           string
	result           *CallResult
	leaseEpoch       int64
	leaseExpiresAtMs int64
	createdAtMs      int64
	updatedAtMs      int64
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

func (s *MemoryStore) BeginIdempotency(_ context.Context, key, _, _, _ string) (*CallResult, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, exists := s.idem[key]; exists {
		if rec.status == IdempotencyStatusInProgress {
			return nil, false, ErrIdempotencyInProgress
		}
		if rec.result != nil {
			cp := *rec.result
			return &cp, false, nil
		}
	}
	now := s.now().UnixMilli()
	s.idem[key] = idempotencyRecord{
		status:           IdempotencyStatusInProgress,
		leaseExpiresAtMs: now + s.leaseTTL.Milliseconds(),
		createdAtMs:      now,
		updatedAtMs:      now,
	}
	return nil, true, nil
}

func (s *MemoryStore) FinishIdempotency(_ context.Context, key string, result CallResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := result
	now := s.now().UnixMilli()
	createdAt := now
	if prev, ok := s.idem[key]; ok && prev.createdAtMs > 0 {
		createdAt = prev.createdAtMs
	}
	s.idem[key] = idempotencyRecord{
		status:      IdempotencyStatusCompleted,
		result:      &cp,
		createdAtMs: createdAt,
		updatedAtMs: now,
	}
	return nil
}

func (s *MemoryStore) AbortIdempotency(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.idem[key]; ok && rec.status == IdempotencyStatusInProgress {
		delete(s.idem, key)
	}
	return nil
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
