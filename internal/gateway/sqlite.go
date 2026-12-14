package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/KailBug/Kepler/migrations"
	"github.com/google/uuid"
)

// SQLiteStore persists MCP Gateway idempotency records and audit logs in embedded SQLite.
type SQLiteStore struct {
	db       *sql.DB
	now      func() time.Time
	leaseTTL time.Duration
}

var _ Store = (*SQLiteStore)(nil)

func NewSQLiteStore(db *sql.DB) *SQLiteStore {
	return &SQLiteStore{
		db:       db,
		now:      time.Now,
		leaseTTL: DefaultIdempotencyLeaseTTL,
	}
}

// WithClock overrides the clock used for idempotency lock expiry and audit timestamps.
func (s *SQLiteStore) WithClock(fn func() time.Time) *SQLiteStore {
	if fn != nil {
		s.now = fn
	}
	return s
}

// WithLeaseTTL overrides the default in_progress idempotency lock TTL.
func (s *SQLiteStore) WithLeaseTTL(ttl time.Duration) *SQLiteStore {
	if ttl > 0 {
		s.leaseTTL = ttl
	}
	return s
}

// LeaseTTL returns the configured in_progress idempotency lock TTL.
func (s *SQLiteStore) LeaseTTL() time.Duration {
	return s.leaseTTL
}

// Migrate applies the embedded SQLite gateway schemas idempotently via schema_migrations.
func (s *SQLiteStore) Migrate(ctx context.Context) error {
	return migrations.ApplySQLite(ctx, s.db, []migrations.Migration{
		{Version: "sqlite_002_gateway", SQL: migrations.SQLiteGatewaySQL},
		{Version: "sqlite_004_side_effect_ledger", SQL: migrations.SQLiteSideEffectLedgerSQL},
	})
}

func (s *SQLiteStore) BeginIdempotency(ctx context.Context, call CallContext, toolName string) (*CallResult, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()

	now := s.now().UnixMilli()
	expiresAt := now + s.leaseTTL.Milliseconds()
	res, err := tx.ExecContext(ctx, `
		INSERT INTO tool_idempotency (
			idempotency_key, tool_name, session_id, turn_id, status,
			lease_epoch, lease_expires_at_ms, created_at_ms, updated_at_ms
		)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (idempotency_key) DO NOTHING
	`, call.IdempotencyKey, toolName, call.SessionID, call.TurnID, IdempotencyStatusInProgress, call.LeaseEpoch, expiresAt, now, now)
	if err != nil {
		return nil, false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return nil, false, err
	}
	if affected == 1 {
		if err := tx.Commit(); err != nil {
			return nil, false, err
		}
		return nil, true, nil
	}

	var (
		status           string
		raw              sql.NullString
		prevEpoch        int64
		leaseExpiresAtMs int64
	)
	err = tx.QueryRowContext(ctx, `
		SELECT status, result, lease_epoch, lease_expires_at_ms
		FROM tool_idempotency
		WHERE idempotency_key = ?
	`, call.IdempotencyKey).Scan(&status, &raw, &prevEpoch, &leaseExpiresAtMs)
	if errors.Is(err, sql.ErrNoRows) {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO tool_idempotency (
				idempotency_key, tool_name, session_id, turn_id, status,
				lease_epoch, lease_expires_at_ms, created_at_ms, updated_at_ms
			)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, call.IdempotencyKey, toolName, call.SessionID, call.TurnID, IdempotencyStatusInProgress, call.LeaseEpoch, expiresAt, now, now); err != nil {
			return nil, false, err
		}
		if err := tx.Commit(); err != nil {
			return nil, false, err
		}
		return nil, true, nil
	}
	if err != nil {
		return nil, false, err
	}

	normStatus := NormalizeLedgerStatus(status)
	if normStatus == LedgerStatusCommitted || normStatus == LedgerStatusCompensated {
		var cached CallResult
		if raw.Valid && len(raw.String) > 0 {
			if err := json.Unmarshal([]byte(raw.String), &cached); err != nil {
				return nil, false, fmt.Errorf("decode cached idempotency result: %w", err)
			}
		}
		return &cached, false, nil
	}
	if normStatus == LedgerStatusDropped {
		return nil, false, ErrSideEffectDropped
	}

	// Status is in_progress: distinguish "actively executing" (unexpired) vs "hanging" (expired).
	if leaseExpiresAtMs == 0 || now < leaseExpiresAtMs {
		if call.LeaseEpoch > 0 && prevEpoch > 0 && call.LeaseEpoch < prevEpoch {
			return nil, false, ErrIdempotencyStaleEpoch
		}
		return nil, false, ErrIdempotencyInProgress
	}

	// Lock has expired ("hanging"): require strictly higher lease_epoch when previously epoched.
	if prevEpoch > 0 && call.LeaseEpoch <= prevEpoch {
		return nil, false, ErrIdempotencyStaleEpoch
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE tool_idempotency
		SET tool_name = ?, session_id = ?, turn_id = ?, status = ?,
		    lease_epoch = ?, lease_expires_at_ms = ?, updated_at_ms = ?
		WHERE idempotency_key = ?
	`, toolName, call.SessionID, call.TurnID, IdempotencyStatusInProgress, call.LeaseEpoch, expiresAt, now, call.IdempotencyKey); err != nil {
		return nil, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, false, err
	}
	return nil, true, nil
}

func (s *SQLiteStore) RenewIdempotency(ctx context.Context, key string, leaseEpoch int64) (bool, error) {
	now := s.now().UnixMilli()
	expiresAt := now + s.leaseTTL.Milliseconds()
	res, err := s.db.ExecContext(ctx, `
		UPDATE tool_idempotency
		SET lease_expires_at_ms = ?, updated_at_ms = ?
		WHERE idempotency_key = ? AND status IN (?, ?) AND lease_epoch = ?
	`, expiresAt, now, key, IdempotencyStatusInProgress, string(LedgerStatusExecuting), leaseEpoch)
	if err != nil {
		return false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected == 1, nil
}

func (s *SQLiteStore) FinishIdempotency(ctx context.Context, key string, leaseEpoch int64, result CallResult) error {
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	now := s.now().UnixMilli()
	_, err = s.db.ExecContext(ctx, `
		UPDATE tool_idempotency
		SET status = ?, result = ?, lease_expires_at_ms = 0, committed_at_ms = ?, updated_at_ms = ?
		WHERE idempotency_key = ? AND status IN (?, ?) AND lease_epoch = ?
	`, IdempotencyStatusCompleted, string(raw), now, now, key, IdempotencyStatusInProgress, string(LedgerStatusExecuting), leaseEpoch)
	return err
}

func (s *SQLiteStore) AbortIdempotency(ctx context.Context, key string, leaseEpoch int64) error {
	now := s.now().UnixMilli()
	if _, err := s.db.ExecContext(ctx, `
		UPDATE tool_idempotency
		SET status = ?, lease_expires_at_ms = 0, updated_at_ms = ?
		WHERE idempotency_key = ? AND status IN (?, ?) AND lease_epoch = ? AND staged_at_ms > 0
	`, string(LedgerStatusApproved), now, key, IdempotencyStatusInProgress, string(LedgerStatusExecuting), leaseEpoch); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `
		DELETE FROM tool_idempotency
		WHERE idempotency_key = ? AND status IN (?, ?) AND lease_epoch = ? AND staged_at_ms = 0
	`, key, IdempotencyStatusInProgress, string(LedgerStatusExecuting), leaseEpoch)
	return err
}

func (s *SQLiteStore) ReapExpiredIdempotency(ctx context.Context) (int64, error) {
	now := s.now().UnixMilli()
	res1, err := s.db.ExecContext(ctx, `
		UPDATE tool_idempotency
		SET status = ?, lease_expires_at_ms = 0, updated_at_ms = ?
		WHERE status IN (?, ?) AND staged_at_ms > 0 AND lease_expires_at_ms > 0 AND lease_expires_at_ms <= ?
	`, string(LedgerStatusApproved), now, IdempotencyStatusInProgress, string(LedgerStatusExecuting), now)
	if err != nil {
		return 0, err
	}
	reverted, err := res1.RowsAffected()
	if err != nil {
		return 0, err
	}
	res2, err := s.db.ExecContext(ctx, `
		DELETE FROM tool_idempotency
		WHERE status IN (?, ?) AND staged_at_ms = 0 AND lease_expires_at_ms > 0 AND lease_expires_at_ms <= ?
	`, IdempotencyStatusInProgress, string(LedgerStatusExecuting), now)
	if err != nil {
		return reverted, err
	}
	deleted, err := res2.RowsAffected()
	if err != nil {
		return reverted, err
	}
	return reverted + deleted, nil
}

func (s *SQLiteStore) RecordAudit(ctx context.Context, entry AuditEntry) error {
	if entry.ID == "" {
		entry.ID = uuid.NewString()
	}
	if entry.CreatedAtMs == 0 {
		entry.CreatedAtMs = s.now().UnixMilli()
	}
	args := string(entry.Arguments)
	if args == "" {
		args = "{}"
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO tool_audit_logs (
			id, tenant_id, agent_id, session_id, turn_id, tool_call_id, idempotency_key,
			tool_name, arguments, status, output_preview, error, duration_ms, created_at_ms
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, entry.ID, entry.TenantID, entry.AgentID, entry.SessionID, entry.TurnID, entry.ToolCallID, entry.IdempotencyKey,
		entry.ToolName, args, entry.Status, entry.OutputPreview, entry.Error, entry.DurationMs, entry.CreatedAtMs)
	return err
}

func (s *SQLiteStore) ListAuditLogs(ctx context.Context, filter AuditFilter) ([]AuditEntry, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	var (
		clauses []string
		args    []any
	)
	if filter.TenantID != "" {
		clauses = append(clauses, "tenant_id = ?")
		args = append(args, filter.TenantID)
	}
	if filter.AgentID != "" {
		clauses = append(clauses, "agent_id = ?")
		args = append(args, filter.AgentID)
	}
	if filter.SessionID != "" {
		clauses = append(clauses, "session_id = ?")
		args = append(args, filter.SessionID)
	}
	if filter.ToolName != "" {
		clauses = append(clauses, "tool_name = ?")
		args = append(args, filter.ToolName)
	}
	where := ""
	if len(clauses) > 0 {
		where = "WHERE " + strings.Join(clauses, " AND ")
	}
	args = append(args, limit)
	query := fmt.Sprintf(`
		SELECT id, tenant_id, agent_id, session_id, turn_id, tool_call_id, idempotency_key,
		       tool_name, arguments, status, output_preview, error, duration_ms, created_at_ms
		FROM tool_audit_logs %s
		ORDER BY created_at_ms DESC, id DESC
		LIMIT ?
	`, where)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []AuditEntry
	for rows.Next() {
		var (
			e       AuditEntry
			rawArgs string
		)
		if err := rows.Scan(
			&e.ID, &e.TenantID, &e.AgentID, &e.SessionID, &e.TurnID, &e.ToolCallID, &e.IdempotencyKey,
			&e.ToolName, &rawArgs, &e.Status, &e.OutputPreview, &e.Error, &e.DurationMs, &e.CreatedAtMs,
		); err != nil {
			return nil, err
		}
		e.Arguments = json.RawMessage(rawArgs)
		out = append(out, e)
	}
	return out, rows.Err()
}
