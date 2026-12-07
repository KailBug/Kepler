package workspace

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// MemoryStore is a concurrency-safe in-memory Store implementation for local development and tests.
type MemoryStore struct {
	mu      sync.RWMutex
	now     func() time.Time
	byID    map[string]Workspace
	active  map[string]string // sessionID -> active (non-deleted) workspace ID
}

var _ Store = (*MemoryStore)(nil)

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		now:    time.Now,
		byID:   make(map[string]Workspace),
		active: make(map[string]string),
	}
}

// WithClock overrides time.Now for deterministic timestamp tests.
func (s *MemoryStore) WithClock(fn func() time.Time) *MemoryStore {
	if fn != nil {
		s.now = fn
	}
	return s
}

func (s *MemoryStore) Create(_ context.Context, ws Workspace) (Workspace, error) {
	if err := validateNewWorkspace(ws); err != nil {
		return Workspace{}, err
	}
	ws.SessionID = strings.TrimSpace(ws.SessionID)
	ws.HostPath = strings.TrimSpace(ws.HostPath)
	if ws.ID == "" {
		ws.ID = uuid.NewString()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, dupID := s.byID[ws.ID]; dupID {
		return Workspace{}, ErrAlreadyExists
	}
	if _, dupSess := s.active[ws.SessionID]; dupSess {
		return Workspace{}, ErrAlreadyExists
	}

	nowMs := s.now().UnixMilli()
	ws.Status = StatusCreated
	ws.CreatedAtMs = nowMs
	ws.UpdatedAtMs = nowMs
	ws.BoundAtMs = 0
	ws.ArchivedAtMs = 0
	ws.DeletedAtMs = 0

	s.byID[ws.ID] = ws
	s.active[ws.SessionID] = ws.ID
	return ws, nil
}

func (s *MemoryStore) Get(_ context.Context, id string) (Workspace, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ws, ok := s.byID[id]
	if !ok {
		return Workspace{}, ErrNotFound
	}
	return ws, nil
}

func (s *MemoryStore) GetBySession(_ context.Context, sessionID string) (Workspace, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	id, ok := s.active[strings.TrimSpace(sessionID)]
	if !ok {
		return Workspace{}, ErrNotFound
	}
	ws, ok := s.byID[id]
	if !ok || ws.Status == StatusDeleted {
		return Workspace{}, ErrNotFound
	}
	return ws, nil
}

func (s *MemoryStore) List(_ context.Context, filter ListFilter) ([]Workspace, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	sessFilter := strings.TrimSpace(filter.SessionID)

	out := make([]Workspace, 0, len(s.byID))
	for _, ws := range s.byID {
		if sessFilter != "" && ws.SessionID != sessFilter {
			continue
		}
		if filter.Status != "" && ws.Status != filter.Status {
			continue
		}
		out = append(out, ws)
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].UpdatedAtMs != out[j].UpdatedAtMs {
			return out[i].UpdatedAtMs > out[j].UpdatedAtMs
		}
		return out[i].ID < out[j].ID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *MemoryStore) Transition(_ context.Context, id string, to Status) (Workspace, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	ws, ok := s.byID[id]
	if !ok {
		return Workspace{}, ErrNotFound
	}
	if err := ValidateTransition(ws.Status, to); err != nil {
		return Workspace{}, err
	}

	nowMs := s.now().UnixMilli()
	ws.Status = to
	ws.UpdatedAtMs = nowMs
	switch to {
	case StatusBound:
		ws.BoundAtMs = nowMs
	case StatusArchived:
		ws.ArchivedAtMs = nowMs
	case StatusDeleted:
		ws.DeletedAtMs = nowMs
		if s.active[ws.SessionID] == ws.ID {
			delete(s.active, ws.SessionID)
		}
	}
	s.byID[id] = ws
	return ws, nil
}

func (s *MemoryStore) UpdateSize(_ context.Context, id string, sizeBytes int64) (Workspace, error) {
	if sizeBytes < 0 {
		return Workspace{}, ErrInvalidSize
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	ws, ok := s.byID[id]
	if !ok {
		return Workspace{}, ErrNotFound
	}
	if ws.Status == StatusDeleted {
		return Workspace{}, ErrInvalidTransition
	}
	ws.SizeBytes = sizeBytes
	ws.UpdatedAtMs = s.now().UnixMilli()
	s.byID[id] = ws
	return ws, nil
}
