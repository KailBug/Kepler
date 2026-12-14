package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/google/uuid"
)

var _ LedgerStore = (*MemoryStore)(nil)

func (s *MemoryStore) toLedgerEntry(rec idempotencyRecord) SideEffectEntry {
	var resCopy *CallResult
	if rec.result != nil {
		cp := *rec.result
		resCopy = &cp
	}
	args := json.RawMessage(`{}`)
	if len(rec.arguments) > 0 {
		args = append(json.RawMessage(nil), rec.arguments...)
	}
	return SideEffectEntry{
		ID:               rec.id,
		IdempotencyKey:   rec.idempotencyKey,
		TenantID:         rec.tenantID,
		AgentID:          rec.agentID,
		SessionID:        rec.sessionID,
		TurnID:           rec.turnID,
		ToolCallID:       rec.toolCallID,
		ToolName:         rec.toolName,
		Arguments:        args,
		Classification:   rec.classification,
		RiskLevel:        rec.riskLevel,
		Target:           rec.target,
		HTTPMethod:       rec.httpMethod,
		Status:           NormalizeLedgerStatus(rec.status),
		Reason:           rec.reason,
		Reviewer:         rec.reviewer,
		ReviewNote:       rec.reviewNote,
		CompensationNote: rec.compensationNote,
		Result:           resCopy,
		LeaseEpoch:       rec.leaseEpoch,
		LeaseExpiresAtMs: rec.leaseExpiresAtMs,
		CreatedAtMs:      rec.createdAtMs,
		UpdatedAtMs:      rec.updatedAtMs,
		StagedAtMs:       rec.stagedAtMs,
		ApprovedAtMs:     rec.approvedAtMs,
		CommittedAtMs:    rec.committedAtMs,
		DroppedAtMs:      rec.droppedAtMs,
		CompensatedAtMs:  rec.compensatedAtMs,
	}
}

func (s *MemoryStore) findLedgerKeyLocked(idOrKey string) (string, bool) {
	idOrKey = strings.TrimSpace(idOrKey)
	if idOrKey == "" {
		return "", false
	}
	if _, ok := s.idem[idOrKey]; ok {
		return idOrKey, true
	}
	for k, rec := range s.idem {
		if rec.id != "" && rec.id == idOrKey {
			return k, true
		}
	}
	return "", false
}

func (s *MemoryStore) StageSideEffect(_ context.Context, entry SideEffectEntry) (SideEffectEntry, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := strings.TrimSpace(entry.IdempotencyKey)
	if key == "" {
		key = "stage:" + uuid.NewString()
	}
	if existing, ok := s.idem[key]; ok {
		return s.toLedgerEntry(existing), false, nil
	}

	now := s.now().UnixMilli()
	id := strings.TrimSpace(entry.ID)
	if id == "" {
		id = uuid.NewString()
	}
	args := entry.Arguments
	if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}

	rec := idempotencyRecord{
		id:             id,
		idempotencyKey: key,
		tenantID:       entry.TenantID,
		agentID:        entry.AgentID,
		sessionID:      entry.SessionID,
		turnID:         entry.TurnID,
		toolCallID:     entry.ToolCallID,
		toolName:       entry.ToolName,
		arguments:      append([]byte(nil), args...),
		classification: entry.Classification,
		riskLevel:      entry.RiskLevel,
		target:         entry.Target,
		httpMethod:     entry.HTTPMethod,
		status:         string(LedgerStatusStaged),
		reason:         entry.Reason,
		createdAtMs:    now,
		updatedAtMs:    now,
		stagedAtMs:     now,
	}
	s.idem[key] = rec
	return s.toLedgerEntry(rec), true, nil
}

func (s *MemoryStore) GetSideEffect(_ context.Context, idOrKey string) (SideEffectEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	k, ok := s.findLedgerKeyLocked(idOrKey)
	if !ok {
		return SideEffectEntry{}, ErrLedgerNotFound
	}
	return s.toLedgerEntry(s.idem[k]), nil
}

func (s *MemoryStore) ListSideEffects(_ context.Context, filter LedgerFilter) ([]SideEffectEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	wantStatus := NormalizeLedgerStatus(string(filter.Status))
	out := make([]SideEffectEntry, 0, len(s.idem))
	for _, rec := range s.idem {
		e := s.toLedgerEntry(rec)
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
		if filter.Status != "" && e.Status != wantStatus {
			continue
		}
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].UpdatedAtMs != out[j].UpdatedAtMs {
			return out[i].UpdatedAtMs > out[j].UpdatedAtMs
		}
		return out[i].IdempotencyKey > out[j].IdempotencyKey
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *MemoryStore) ApproveSideEffect(_ context.Context, idOrKey, reviewer, note string) (SideEffectEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	k, ok := s.findLedgerKeyLocked(idOrKey)
	if !ok {
		return SideEffectEntry{}, ErrLedgerNotFound
	}
	rec := s.idem[k]
	if err := ValidateLedgerTransition(LedgerStatus(rec.status), LedgerStatusApproved); err != nil {
		return SideEffectEntry{}, err
	}
	now := s.now().UnixMilli()
	rec.status = string(LedgerStatusApproved)
	rec.reviewer = strings.TrimSpace(reviewer)
	rec.reviewNote = strings.TrimSpace(note)
	rec.approvedAtMs = now
	rec.updatedAtMs = now
	s.idem[k] = rec
	return s.toLedgerEntry(rec), nil
}

func (s *MemoryStore) DropSideEffect(_ context.Context, idOrKey, reviewer, note string) (SideEffectEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	k, ok := s.findLedgerKeyLocked(idOrKey)
	if !ok {
		return SideEffectEntry{}, ErrLedgerNotFound
	}
	rec := s.idem[k]
	if err := ValidateLedgerTransition(LedgerStatus(rec.status), LedgerStatusDropped); err != nil {
		return SideEffectEntry{}, err
	}
	now := s.now().UnixMilli()
	rec.status = string(LedgerStatusDropped)
	if r := strings.TrimSpace(reviewer); r != "" {
		rec.reviewer = r
	}
	rec.reviewNote = strings.TrimSpace(note)
	rec.droppedAtMs = now
	rec.updatedAtMs = now
	s.idem[k] = rec
	return s.toLedgerEntry(rec), nil
}

func (s *MemoryStore) BeginApprovedExecution(_ context.Context, idOrKey string, leaseEpoch int64) (SideEffectEntry, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	k, ok := s.findLedgerKeyLocked(idOrKey)
	if !ok {
		return SideEffectEntry{}, false, ErrLedgerNotFound
	}
	rec := s.idem[k]
	norm := NormalizeLedgerStatus(rec.status)
	now := s.now().UnixMilli()

	switch norm {
	case LedgerStatusCommitted, LedgerStatusCompensated:
		return s.toLedgerEntry(rec), false, nil
	case LedgerStatusDropped:
		return s.toLedgerEntry(rec), false, ErrSideEffectDropped
	case LedgerStatusStaged:
		return s.toLedgerEntry(rec), false, fmt.Errorf("%w: entry must be approved before execution", ErrInvalidLedgerTransition)
	case LedgerStatusExecuting:
		if rec.leaseExpiresAtMs == 0 || now < rec.leaseExpiresAtMs {
			if leaseEpoch > 0 && rec.leaseEpoch > 0 && leaseEpoch < rec.leaseEpoch {
				return SideEffectEntry{}, false, ErrIdempotencyStaleEpoch
			}
			return SideEffectEntry{}, false, ErrIdempotencyInProgress
		}
		if rec.leaseEpoch > 0 && leaseEpoch <= rec.leaseEpoch {
			return SideEffectEntry{}, false, ErrIdempotencyStaleEpoch
		}
		if leaseEpoch <= rec.leaseEpoch {
			leaseEpoch = rec.leaseEpoch + 1
		}
		rec.status = string(LedgerStatusExecuting)
		rec.leaseEpoch = leaseEpoch
		rec.leaseExpiresAtMs = now + s.leaseTTL.Milliseconds()
		rec.updatedAtMs = now
		s.idem[k] = rec
		return s.toLedgerEntry(rec), true, nil
	case LedgerStatusApproved:
		if leaseEpoch <= rec.leaseEpoch {
			leaseEpoch = rec.leaseEpoch + 1
		}
		rec.status = string(LedgerStatusExecuting)
		rec.leaseEpoch = leaseEpoch
		rec.leaseExpiresAtMs = now + s.leaseTTL.Milliseconds()
		rec.updatedAtMs = now
		s.idem[k] = rec
		return s.toLedgerEntry(rec), true, nil
	default:
		return SideEffectEntry{}, false, fmt.Errorf("%w: unexpected status %q", ErrInvalidLedgerTransition, rec.status)
	}
}

func (s *MemoryStore) AbortApprovedExecution(_ context.Context, idOrKey string, leaseEpoch int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	k, ok := s.findLedgerKeyLocked(idOrKey)
	if !ok {
		return nil
	}
	rec := s.idem[k]
	if NormalizeLedgerStatus(rec.status) != LedgerStatusExecuting || rec.leaseEpoch != leaseEpoch {
		return nil
	}
	if rec.stagedAtMs > 0 {
		rec.status = string(LedgerStatusApproved)
		rec.leaseExpiresAtMs = 0
		rec.updatedAtMs = s.now().UnixMilli()
		s.idem[k] = rec
	} else {
		delete(s.idem, k)
	}
	return nil
}

func (s *MemoryStore) CommitSideEffect(_ context.Context, idOrKey string, leaseEpoch int64, result CallResult) (SideEffectEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	k, ok := s.findLedgerKeyLocked(idOrKey)
	if !ok {
		return SideEffectEntry{}, ErrLedgerNotFound
	}
	rec := s.idem[k]
	norm := NormalizeLedgerStatus(rec.status)
	if norm == LedgerStatusCommitted {
		return s.toLedgerEntry(rec), nil
	}
	if norm != LedgerStatusExecuting {
		return SideEffectEntry{}, ValidateLedgerTransition(norm, LedgerStatusCommitted)
	}
	if rec.leaseEpoch != leaseEpoch {
		return SideEffectEntry{}, ErrIdempotencyStaleEpoch
	}
	now := s.now().UnixMilli()
	cp := result
	rec.status = string(LedgerStatusCommitted)
	rec.result = &cp
	rec.leaseExpiresAtMs = 0
	rec.committedAtMs = now
	rec.updatedAtMs = now
	s.idem[k] = rec
	return s.toLedgerEntry(rec), nil
}

func (s *MemoryStore) CompensateSideEffect(_ context.Context, idOrKey, reviewer, note string) (SideEffectEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	k, ok := s.findLedgerKeyLocked(idOrKey)
	if !ok {
		return SideEffectEntry{}, ErrLedgerNotFound
	}
	rec := s.idem[k]
	if err := ValidateLedgerTransition(LedgerStatus(rec.status), LedgerStatusCompensated); err != nil {
		return SideEffectEntry{}, err
	}
	now := s.now().UnixMilli()
	rec.status = string(LedgerStatusCompensated)
	if r := strings.TrimSpace(reviewer); r != "" {
		rec.reviewer = r
	}
	rec.compensationNote = strings.TrimSpace(note)
	rec.compensatedAtMs = now
	rec.updatedAtMs = now
	s.idem[k] = rec
	return s.toLedgerEntry(rec), nil
}
