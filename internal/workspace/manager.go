package workspace

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
)

// Manager coordinates workspace metadata persistence (Store) with isolated host directories under RootDir.
type Manager struct {
	store   Store
	rootDir string
}

// NewManager constructs a Workspace Manager rooted at rootDir (created automatically if absent).
func NewManager(store Store, rootDir string) (*Manager, error) {
	if store == nil {
		return nil, errors.New("workspace store is required")
	}
	if strings.TrimSpace(rootDir) == "" {
		return nil, errors.New("workspace rootDir is required")
	}
	absRoot, err := filepath.Abs(strings.TrimSpace(rootDir))
	if err != nil {
		return nil, fmt.Errorf("resolve workspace rootDir: %w", err)
	}
	if err := os.MkdirAll(absRoot, 0o750); err != nil {
		return nil, fmt.Errorf("create workspace rootDir: %w", err)
	}
	return &Manager{
		store:   store,
		rootDir: absRoot,
	}, nil
}

// RootDir returns the canonical absolute host directory housing all session workspaces.
func (m *Manager) RootDir() string { return m.rootDir }

// Store exposes the underlying workspace metadata Store.
func (m *Manager) Store() Store { return m.store }

// Create allocates an isolated host directory and persists a new Workspace in status=created.
func (m *Manager) Create(ctx context.Context, sessionID string) (Workspace, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return Workspace{}, ErrInvalidSessionID
	}

	id := uuid.NewString()
	dirName := fmt.Sprintf("ws-%s-%s", sanitizeSegment(sid), id[:8])
	hostPath := filepath.Join(m.rootDir, dirName)
	if !isContainedPath(m.rootDir, hostPath) {
		return Workspace{}, fmt.Errorf("%w: path escapes workspace root", ErrInvalidPath)
	}
	if err := os.MkdirAll(hostPath, 0o750); err != nil {
		return Workspace{}, fmt.Errorf("create workspace dir: %w", err)
	}

	ws, err := m.store.Create(ctx, Workspace{
		ID:        id,
		SessionID: sid,
		HostPath:  hostPath,
		Status:    StatusCreated,
	})
	if err != nil {
		_ = os.RemoveAll(hostPath)
		return Workspace{}, err
	}
	return ws, nil
}

// Bind transitions a workspace from created -> bound and ensures its host directory exists.
func (m *Manager) Bind(ctx context.Context, id string) (Workspace, error) {
	ws, err := m.store.Get(ctx, id)
	if err != nil {
		return Workspace{}, err
	}
	if !isContainedPath(m.rootDir, ws.HostPath) {
		return Workspace{}, fmt.Errorf("%w: path outside workspace root", ErrInvalidPath)
	}
	if err := os.MkdirAll(ws.HostPath, 0o750); err != nil {
		return Workspace{}, fmt.Errorf("ensure workspace dir: %w", err)
	}
	return m.store.Transition(ctx, id, StatusBound)
}

// EnsureBound returns an existing bound workspace for sessionID, binds a created one,
// or creates and binds a fresh workspace if none exists yet.
// Archived workspaces cannot be bound again and return ErrInvalidTransition.
func (m *Manager) EnsureBound(ctx context.Context, sessionID string) (Workspace, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return Workspace{}, ErrInvalidSessionID
	}

	ws, err := m.store.GetBySession(ctx, sid)
	if errors.Is(err, ErrNotFound) {
		created, createErr := m.Create(ctx, sid)
		if errors.Is(createErr, ErrAlreadyExists) {
			ws, err = m.store.GetBySession(ctx, sid)
			if err != nil {
				return Workspace{}, err
			}
		} else if createErr != nil {
			return Workspace{}, createErr
		} else {
			ws = created
		}
	} else if err != nil {
		return Workspace{}, err
	}

	switch ws.Status {
	case StatusCreated:
		bound, bindErr := m.Bind(ctx, ws.ID)
		if errors.Is(bindErr, ErrInvalidTransition) {
			// Concurrent caller may have transitioned created -> bound first.
			latest, getErr := m.store.Get(ctx, ws.ID)
			if getErr == nil && latest.Status == StatusBound {
				return latest, nil
			}
		}
		return bound, bindErr
	case StatusBound:
		if !isContainedPath(m.rootDir, ws.HostPath) {
			return Workspace{}, fmt.Errorf("%w: path outside workspace root", ErrInvalidPath)
		}
		if err := os.MkdirAll(ws.HostPath, 0o750); err != nil {
			return Workspace{}, fmt.Errorf("ensure bound workspace dir: %w", err)
		}
		return ws, nil
	default:
		return Workspace{}, fmt.Errorf("%w: cannot bind workspace in status %q", ErrInvalidTransition, ws.Status)
	}
}

// RefreshSize recalculates total regular-file bytes inside ws.HostPath (ignoring symlinks) and updates the store.
func (m *Manager) RefreshSize(ctx context.Context, id string) (Workspace, error) {
	ws, err := m.store.Get(ctx, id)
	if err != nil {
		return Workspace{}, err
	}
	if ws.Status == StatusDeleted {
		return Workspace{}, ErrInvalidTransition
	}
	size, err := computeDirSize(ws.HostPath)
	if err != nil {
		return Workspace{}, err
	}
	return m.store.UpdateSize(ctx, id, size)
}

// Archive recalculates size (best-effort) and transitions a bound workspace to archived.
func (m *Manager) Archive(ctx context.Context, id string) (Workspace, error) {
	ws, err := m.store.Get(ctx, id)
	if err != nil {
		return Workspace{}, err
	}
	if err := ValidateTransition(ws.Status, StatusArchived); err != nil {
		return Workspace{}, err
	}
	if size, err := computeDirSize(ws.HostPath); err == nil {
		_, _ = m.store.UpdateSize(ctx, id, size)
	}
	return m.store.Transition(ctx, id, StatusArchived)
}

// Delete transitions an archived workspace to deleted and removes its host directory.
func (m *Manager) Delete(ctx context.Context, id string) (Workspace, error) {
	ws, err := m.store.Get(ctx, id)
	if err != nil {
		return Workspace{}, err
	}
	if err := ValidateTransition(ws.Status, StatusDeleted); err != nil {
		return Workspace{}, err
	}
	if !isContainedPath(m.rootDir, ws.HostPath) {
		return Workspace{}, fmt.Errorf("%w: refusing to delete path outside workspace root", ErrInvalidPath)
	}
	deleted, err := m.store.Transition(ctx, id, StatusDeleted)
	if err != nil {
		return Workspace{}, err
	}
	if err := os.RemoveAll(deleted.HostPath); err != nil {
		return deleted, fmt.Errorf("remove workspace dir: %w", err)
	}
	return deleted, nil
}

func computeDirSize(dir string) (int64, error) {
	var total int64
	err := filepath.WalkDir(dir, func(_ string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, os.ErrNotExist) {
				return nil
			}
			return walkErr
		}
		if d.IsDir() || d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	return total, err
}

func sanitizeSegment(raw string) string {
	var b strings.Builder
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
			if b.Len() >= 32 {
				break
			}
		}
	}
	if b.Len() == 0 {
		return "sess"
	}
	return b.String()
}

func isContainedPath(rootDir, targetPath string) bool {
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return false
	}
	absTarget, err := filepath.Abs(targetPath)
	if err != nil {
		return false
	}
	rel, err := filepath.Rel(absRoot, absTarget)
	if err != nil {
		return false
	}
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	return true
}
