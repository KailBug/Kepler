package workspace

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/KailBug/Kepler/internal/sqlitedb"
	"github.com/KailBug/Kepler/migrations"
	"github.com/google/uuid"
)

// SQLiteStore persists workspace records in embedded SQLite using migrations/sqlite_003_workspace.sql.
type SQLiteStore struct {
	db  *sql.DB
	now func() time.Time
}

var _ Store = (*SQLiteStore)(nil)

func NewSQLiteStore(db *sql.DB) *SQLiteStore {
	return &SQLiteStore{
		db:  db,
		now: time.Now,
	}
}

// WithClock overrides time.Now for deterministic timestamp tests.
func (s *SQLiteStore) WithClock(fn func() time.Time) *SQLiteStore {
	if fn != nil {
		s.now = fn
	}
	return s
}

// Migrate applies migrations/sqlite_003_workspace.sql idempotently via schema_migrations.
func (s *SQLiteStore) Migrate(ctx context.Context) error {
	return migrations.ApplySQLite(ctx, s.db, []migrations.Migration{
		{Version: "sqlite_003_workspace", SQL: migrations.SQLiteWorkspaceSQL},
	})
}

func (s *SQLiteStore) Create(ctx context.Context, ws Workspace) (Workspace, error) {
	if err := validateNewWorkspace(ws); err != nil {
		return Workspace{}, err
	}
	ws.SessionID = strings.TrimSpace(ws.SessionID)
	ws.HostPath = strings.TrimSpace(ws.HostPath)
	if ws.ID == "" {
		ws.ID = uuid.NewString()
	}

	nowMs := s.now().UnixMilli()
	ws.Status = StatusCreated
	ws.CreatedAtMs = nowMs
	ws.UpdatedAtMs = nowMs
	ws.BoundAtMs = 0
	ws.ArchivedAtMs = 0
	ws.DeletedAtMs = 0

	_, err := s.db.ExecContext(ctx, `
		INSERT INTO workspaces (
			id, session_id, host_path, status, size_bytes,
			created_at_ms, updated_at_ms, bound_at_ms, archived_at_ms, deleted_at_ms
		) VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0, 0)
	`, ws.ID, ws.SessionID, ws.HostPath, string(ws.Status), ws.SizeBytes, ws.CreatedAtMs, ws.UpdatedAtMs)
	if err != nil {
		if sqlitedb.IsUniqueConstraint(err) {
			return Workspace{}, ErrAlreadyExists
		}
		return Workspace{}, err
	}
	return ws, nil
}

func (s *SQLiteStore) Get(ctx context.Context, id string) (Workspace, error) {
	return scanSQLiteWorkspace(s.db.QueryRowContext(ctx, `
		SELECT id, session_id, host_path, status, size_bytes,
		       created_at_ms, updated_at_ms, bound_at_ms, archived_at_ms, deleted_at_ms
		FROM workspaces
		WHERE id = ?
	`, id))
}

func (s *SQLiteStore) GetBySession(ctx context.Context, sessionID string) (Workspace, error) {
	return scanSQLiteWorkspace(s.db.QueryRowContext(ctx, `
		SELECT id, session_id, host_path, status, size_bytes,
		       created_at_ms, updated_at_ms, bound_at_ms, archived_at_ms, deleted_at_ms
		FROM workspaces
		WHERE session_id = ? AND status <> ?
		LIMIT 1
	`, strings.TrimSpace(sessionID), string(StatusDeleted)))
}

func (s *SQLiteStore) List(ctx context.Context, filter ListFilter) ([]Workspace, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}

	var (
		clauses []string
		args    []any
	)
	if sid := strings.TrimSpace(filter.SessionID); sid != "" {
		clauses = append(clauses, "session_id = ?")
		args = append(args, sid)
	}
	if filter.Status != "" {
		clauses = append(clauses, "status = ?")
		args = append(args, string(filter.Status))
	}

	query := `
		SELECT id, session_id, host_path, status, size_bytes,
		       created_at_ms, updated_at_ms, bound_at_ms, archived_at_ms, deleted_at_ms
		FROM workspaces
	`
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	args = append(args, limit)
	query += " ORDER BY updated_at_ms DESC, id ASC LIMIT ?"

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Workspace
	for rows.Next() {
		ws, err := scanSQLiteWorkspace(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ws)
	}
	return out, rows.Err()
}

func (s *SQLiteStore) Transition(ctx context.Context, id string, to Status) (Workspace, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Workspace{}, err
	}
	defer tx.Rollback()

	ws, err := scanSQLiteWorkspace(tx.QueryRowContext(ctx, `
		SELECT id, session_id, host_path, status, size_bytes,
		       created_at_ms, updated_at_ms, bound_at_ms, archived_at_ms, deleted_at_ms
		FROM workspaces
		WHERE id = ?
	`, id))
	if err != nil {
		return Workspace{}, err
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
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE workspaces
		SET status = ?,
		    updated_at_ms = ?,
		    bound_at_ms = ?,
		    archived_at_ms = ?,
		    deleted_at_ms = ?
		WHERE id = ?
	`, string(ws.Status), ws.UpdatedAtMs, ws.BoundAtMs, ws.ArchivedAtMs, ws.DeletedAtMs, ws.ID); err != nil {
		return Workspace{}, err
	}
	if err := tx.Commit(); err != nil {
		return Workspace{}, err
	}
	return ws, nil
}

func (s *SQLiteStore) UpdateSize(ctx context.Context, id string, sizeBytes int64) (Workspace, error) {
	if sizeBytes < 0 {
		return Workspace{}, ErrInvalidSize
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Workspace{}, err
	}
	defer tx.Rollback()

	ws, err := scanSQLiteWorkspace(tx.QueryRowContext(ctx, `
		SELECT id, session_id, host_path, status, size_bytes,
		       created_at_ms, updated_at_ms, bound_at_ms, archived_at_ms, deleted_at_ms
		FROM workspaces
		WHERE id = ?
	`, id))
	if err != nil {
		return Workspace{}, err
	}
	if ws.Status == StatusDeleted {
		return Workspace{}, ErrInvalidTransition
	}

	nowMs := s.now().UnixMilli()
	ws.SizeBytes = sizeBytes
	ws.UpdatedAtMs = nowMs
	if _, err := tx.ExecContext(ctx, `
		UPDATE workspaces SET size_bytes = ?, updated_at_ms = ? WHERE id = ?
	`, ws.SizeBytes, ws.UpdatedAtMs, ws.ID); err != nil {
		return Workspace{}, err
	}
	if err := tx.Commit(); err != nil {
		return Workspace{}, err
	}
	return ws, nil
}

func scanSQLiteWorkspace(row rowScanner) (Workspace, error) {
	var (
		ws     Workspace
		status string
	)
	err := row.Scan(
		&ws.ID,
		&ws.SessionID,
		&ws.HostPath,
		&status,
		&ws.SizeBytes,
		&ws.CreatedAtMs,
		&ws.UpdatedAtMs,
		&ws.BoundAtMs,
		&ws.ArchivedAtMs,
		&ws.DeletedAtMs,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return Workspace{}, ErrNotFound
	}
	if err != nil {
		return Workspace{}, err
	}
	ws.Status = Status(status)
	return ws, nil
}
