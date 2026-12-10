package workspace

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/KailBug/Kepler/migrations"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresStore persists workspace records in PostgreSQL using migrations/005_workspace.sql.
type PostgresStore struct {
	pool *pgxpool.Pool
	now  func() time.Time
}

var _ Store = (*PostgresStore)(nil)

func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{
		pool: pool,
		now:  time.Now,
	}
}

// WithClock overrides time.Now for deterministic timestamp tests.
func (s *PostgresStore) WithClock(fn func() time.Time) *PostgresStore {
	if fn != nil {
		s.now = fn
	}
	return s
}

// Migrate applies migrations/005_workspace.sql idempotently via schema_migrations.
func (s *PostgresStore) Migrate(ctx context.Context) error {
	return migrations.Apply(ctx, s.pool, []migrations.Migration{
		{Version: "005_workspace", SQL: migrations.WorkspaceSQL},
	})
}

func (s *PostgresStore) Create(ctx context.Context, ws Workspace) (Workspace, error) {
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

	_, err := s.pool.Exec(ctx, `
		INSERT INTO workspaces (
			id, session_id, host_path, status, size_bytes,
			created_at_ms, updated_at_ms, bound_at_ms, archived_at_ms, deleted_at_ms
		) VALUES ($1, $2, $3, $4, $5, $6, $7, 0, 0, 0)
	`, ws.ID, ws.SessionID, ws.HostPath, string(ws.Status), ws.SizeBytes, ws.CreatedAtMs, ws.UpdatedAtMs)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return Workspace{}, ErrAlreadyExists
		}
		return Workspace{}, err
	}
	return ws, nil
}

func (s *PostgresStore) Get(ctx context.Context, id string) (Workspace, error) {
	return scanWorkspace(s.pool.QueryRow(ctx, `
		SELECT id, session_id, host_path, status, size_bytes,
		       created_at_ms, updated_at_ms, bound_at_ms, archived_at_ms, deleted_at_ms
		FROM workspaces
		WHERE id = $1
	`, id))
}

func (s *PostgresStore) GetBySession(ctx context.Context, sessionID string) (Workspace, error) {
	return scanWorkspace(s.pool.QueryRow(ctx, `
		SELECT id, session_id, host_path, status, size_bytes,
		       created_at_ms, updated_at_ms, bound_at_ms, archived_at_ms, deleted_at_ms
		FROM workspaces
		WHERE session_id = $1 AND status <> $2
		LIMIT 1
	`, strings.TrimSpace(sessionID), string(StatusDeleted)))
}

func (s *PostgresStore) List(ctx context.Context, filter ListFilter) ([]Workspace, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}

	var (
		clauses []string
		args    []any
	)
	if sid := strings.TrimSpace(filter.SessionID); sid != "" {
		args = append(args, sid)
		clauses = append(clauses, fmt.Sprintf("session_id = $%d", len(args)))
	}
	if filter.Status != "" {
		args = append(args, string(filter.Status))
		clauses = append(clauses, fmt.Sprintf("status = $%d", len(args)))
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
	query += fmt.Sprintf(" ORDER BY updated_at_ms DESC, id ASC LIMIT $%d", len(args))

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Workspace
	for rows.Next() {
		ws, err := scanWorkspace(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ws)
	}
	return out, rows.Err()
}

func (s *PostgresStore) Transition(ctx context.Context, id string, to Status) (Workspace, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Workspace{}, err
	}
	defer tx.Rollback(ctx)

	ws, err := scanWorkspace(tx.QueryRow(ctx, `
		SELECT id, session_id, host_path, status, size_bytes,
		       created_at_ms, updated_at_ms, bound_at_ms, archived_at_ms, deleted_at_ms
		FROM workspaces
		WHERE id = $1
		FOR UPDATE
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

	if _, err := tx.Exec(ctx, `
		UPDATE workspaces
		SET status = $1,
		    updated_at_ms = $2,
		    bound_at_ms = $3,
		    archived_at_ms = $4,
		    deleted_at_ms = $5
		WHERE id = $6
	`, string(ws.Status), ws.UpdatedAtMs, ws.BoundAtMs, ws.ArchivedAtMs, ws.DeletedAtMs, ws.ID); err != nil {
		return Workspace{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Workspace{}, err
	}
	return ws, nil
}

func (s *PostgresStore) UpdateSize(ctx context.Context, id string, sizeBytes int64) (Workspace, error) {
	if sizeBytes < 0 {
		return Workspace{}, ErrInvalidSize
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Workspace{}, err
	}
	defer tx.Rollback(ctx)

	ws, err := scanWorkspace(tx.QueryRow(ctx, `
		SELECT id, session_id, host_path, status, size_bytes,
		       created_at_ms, updated_at_ms, bound_at_ms, archived_at_ms, deleted_at_ms
		FROM workspaces
		WHERE id = $1
		FOR UPDATE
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
	if _, err := tx.Exec(ctx, `
		UPDATE workspaces SET size_bytes = $1, updated_at_ms = $2 WHERE id = $3
	`, ws.SizeBytes, ws.UpdatedAtMs, ws.ID); err != nil {
		return Workspace{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Workspace{}, err
	}
	return ws, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanWorkspace(row rowScanner) (Workspace, error) {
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
	if errors.Is(err, pgx.ErrNoRows) {
		return Workspace{}, ErrNotFound
	}
	if err != nil {
		return Workspace{}, err
	}
	ws.Status = Status(status)
	return ws, nil
}
