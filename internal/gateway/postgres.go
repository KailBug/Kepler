package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/KailBug/Kepler/migrations"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresStore persists MCP Gateway idempotency records and audit logs in PostgreSQL.
type PostgresStore struct {
	pool     *pgxpool.Pool
	now      func() time.Time
	leaseTTL time.Duration
}

func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{
		pool:     pool,
		now:      time.Now,
		leaseTTL: DefaultIdempotencyLeaseTTL,
	}
}

// WithClock overrides the clock used for idempotency lock expiry and audit timestamps.
func (s *PostgresStore) WithClock(fn func() time.Time) *PostgresStore {
	s.now = fn
	return s
}

// WithLeaseTTL overrides the default in_progress idempotency lock TTL.
func (s *PostgresStore) WithLeaseTTL(ttl time.Duration) *PostgresStore {
	if ttl > 0 {
		s.leaseTTL = ttl
	}
	return s
}

// LeaseTTL returns the configured in_progress idempotency lock TTL.
func (s *PostgresStore) LeaseTTL() time.Duration {
	return s.leaseTTL
}

func (s *PostgresStore) Migrate(ctx context.Context) error {
	return migrations.Apply(ctx, s.pool, []migrations.Migration{
		{Version: "002_gateway", SQL: migrations.GatewaySQL},
		{Version: "004_task_retry:gateway", SQL: migrations.TaskRetrySQL},
		{Version: "006_rbac_audit", SQL: migrations.RBACAuditSQL},
		{Version: "007_side_effect_ledger", SQL: migrations.SideEffectLedgerSQL},
	})
}

func isTransientPGConnError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "57p01") ||
		strings.Contains(msg, "terminating connection") ||
		strings.Contains(msg, "conn closed") ||
		strings.Contains(msg, "connection closed") ||
		strings.Contains(msg, "unexpected eof") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "connection reset")
}

func (s *PostgresStore) BeginIdempotency(ctx context.Context, call CallContext, toolName string) (*CallResult, bool, error) {
	var (
		cached   *CallResult
		acquired bool
		err      error
	)
	for attempt := 0; attempt < 3; attempt++ {
		cached, acquired, err = s.beginIdempotencyOnce(ctx, call, toolName)
		if err == nil || !isTransientPGConnError(err) || ctx.Err() != nil {
			return cached, acquired, err
		}
		time.Sleep(time.Duration(attempt+1) * 20 * time.Millisecond)
	}
	return cached, acquired, err
}

func (s *PostgresStore) beginIdempotencyOnce(ctx context.Context, call CallContext, toolName string) (*CallResult, bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback(ctx)

	now := s.now().UnixMilli()
	expiresAt := now + s.leaseTTL.Milliseconds()
	tag, err := tx.Exec(ctx, `
		INSERT INTO tool_idempotency (
			idempotency_key, tool_name, session_id, turn_id, status,
			lease_epoch, lease_expires_at_ms, created_at_ms, updated_at_ms
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8)
		ON CONFLICT (idempotency_key) DO NOTHING
	`, call.IdempotencyKey, toolName, call.SessionID, call.TurnID, IdempotencyStatusInProgress, call.LeaseEpoch, expiresAt, now)
	if err != nil {
		return nil, false, err
	}
	if tag.RowsAffected() == 1 {
		if err := tx.Commit(ctx); err != nil {
			return nil, false, err
		}
		return nil, true, nil
	}

	var (
		status           string
		raw              []byte
		prevEpoch        int64
		leaseExpiresAtMs int64
	)
	err = tx.QueryRow(ctx, `
		SELECT status, result, lease_epoch, lease_expires_at_ms
		FROM tool_idempotency
		WHERE idempotency_key = $1
		FOR UPDATE
	`, call.IdempotencyKey).Scan(&status, &raw, &prevEpoch, &leaseExpiresAtMs)
	if errors.Is(err, pgx.ErrNoRows) {
		// Concurrent AbortIdempotency or Reaper deleted the row; insert cleanly inside this tx.
		if _, err := tx.Exec(ctx, `
			INSERT INTO tool_idempotency (
				idempotency_key, tool_name, session_id, turn_id, status,
				lease_epoch, lease_expires_at_ms, created_at_ms, updated_at_ms
			)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8)
		`, call.IdempotencyKey, toolName, call.SessionID, call.TurnID, IdempotencyStatusInProgress, call.LeaseEpoch, expiresAt, now); err != nil {
			return nil, false, err
		}
		if err := tx.Commit(ctx); err != nil {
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
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &cached); err != nil {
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

	if _, err := tx.Exec(ctx, `
		UPDATE tool_idempotency
		SET tool_name = $1, session_id = $2, turn_id = $3, status = $4,
		    lease_epoch = $5, lease_expires_at_ms = $6, updated_at_ms = $7
		WHERE idempotency_key = $8
	`, toolName, call.SessionID, call.TurnID, IdempotencyStatusInProgress, call.LeaseEpoch, expiresAt, now, call.IdempotencyKey); err != nil {
		return nil, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, err
	}
	return nil, true, nil
}

func (s *PostgresStore) RenewIdempotency(ctx context.Context, key string, leaseEpoch int64) (bool, error) {
	now := s.now().UnixMilli()
	expiresAt := now + s.leaseTTL.Milliseconds()
	tag, err := s.pool.Exec(ctx, `
		UPDATE tool_idempotency
		SET lease_expires_at_ms = $1, updated_at_ms = $2
		WHERE idempotency_key = $3 AND status IN ($4, $5) AND lease_epoch = $6
	`, expiresAt, now, key, IdempotencyStatusInProgress, string(LedgerStatusExecuting), leaseEpoch)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (s *PostgresStore) FinishIdempotency(ctx context.Context, key string, leaseEpoch int64, result CallResult) error {
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	for attempt := 0; attempt < 3; attempt++ {
		now := s.now().UnixMilli()
		_, err = s.pool.Exec(ctx, `
			UPDATE tool_idempotency
			SET status = $1, result = $2, lease_expires_at_ms = 0, committed_at_ms = $3, updated_at_ms = $3
			WHERE idempotency_key = $4 AND status IN ($5, $6) AND lease_epoch = $7
		`, IdempotencyStatusCompleted, raw, now, key, IdempotencyStatusInProgress, string(LedgerStatusExecuting), leaseEpoch)
		if err == nil || !isTransientPGConnError(err) || ctx.Err() != nil {
			return err
		}
		time.Sleep(time.Duration(attempt+1) * 20 * time.Millisecond)
	}
	return err
}

func (s *PostgresStore) AbortIdempotency(ctx context.Context, key string, leaseEpoch int64) error {
	now := s.now().UnixMilli()
	if _, err := s.pool.Exec(ctx, `
		UPDATE tool_idempotency
		SET status = $1, lease_expires_at_ms = 0, updated_at_ms = $2
		WHERE idempotency_key = $3 AND status IN ($4, $5) AND lease_epoch = $6 AND staged_at_ms > 0
	`, string(LedgerStatusApproved), now, key, IdempotencyStatusInProgress, string(LedgerStatusExecuting), leaseEpoch); err != nil {
		return err
	}
	_, err := s.pool.Exec(ctx, `
		DELETE FROM tool_idempotency
		WHERE idempotency_key = $1 AND status IN ($2, $3) AND lease_epoch = $4 AND staged_at_ms = 0
	`, key, IdempotencyStatusInProgress, string(LedgerStatusExecuting), leaseEpoch)
	return err
}

func (s *PostgresStore) ReapExpiredIdempotency(ctx context.Context) (int64, error) {
	now := s.now().UnixMilli()
	tag1, err := s.pool.Exec(ctx, `
		UPDATE tool_idempotency
		SET status = $1, lease_expires_at_ms = 0, updated_at_ms = $2
		WHERE status IN ($3, $4) AND staged_at_ms > 0 AND lease_expires_at_ms > 0 AND lease_expires_at_ms <= $2
	`, string(LedgerStatusApproved), now, IdempotencyStatusInProgress, string(LedgerStatusExecuting))
	if err != nil {
		return 0, err
	}
	tag2, err := s.pool.Exec(ctx, `
		DELETE FROM tool_idempotency
		WHERE status IN ($1, $2) AND staged_at_ms = 0 AND lease_expires_at_ms > 0 AND lease_expires_at_ms <= $3
	`, IdempotencyStatusInProgress, string(LedgerStatusExecuting), now)
	if err != nil {
		return tag1.RowsAffected(), err
	}
	return tag1.RowsAffected() + tag2.RowsAffected(), nil
}

func (s *PostgresStore) RecordAudit(ctx context.Context, entry AuditEntry) error {
	if entry.ID == "" {
		entry.ID = uuid.NewString()
	}
	if entry.CreatedAtMs == 0 {
		entry.CreatedAtMs = s.now().UnixMilli()
	}
	args := entry.Arguments
	if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		_, err = s.pool.Exec(ctx, `
			INSERT INTO tool_audit_logs (
				id, tenant_id, agent_id, session_id, turn_id, tool_call_id, idempotency_key,
				tool_name, arguments, status, output_preview, error, duration_ms, created_at_ms
			) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
		`, entry.ID, entry.TenantID, entry.AgentID, entry.SessionID, entry.TurnID, entry.ToolCallID, entry.IdempotencyKey,
			entry.ToolName, args, entry.Status, entry.OutputPreview, entry.Error, entry.DurationMs, entry.CreatedAtMs)
		if err == nil || !isTransientPGConnError(err) || ctx.Err() != nil {
			return err
		}
		time.Sleep(time.Duration(attempt+1) * 20 * time.Millisecond)
	}
	return err
}

func (s *PostgresStore) ListAuditLogs(ctx context.Context, filter AuditFilter) ([]AuditEntry, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	var (
		clauses []string
		args    []any
	)
	if filter.TenantID != "" {
		args = append(args, filter.TenantID)
		clauses = append(clauses, fmt.Sprintf("tenant_id = $%d", len(args)))
	}
	if filter.AgentID != "" {
		args = append(args, filter.AgentID)
		clauses = append(clauses, fmt.Sprintf("agent_id = $%d", len(args)))
	}
	if filter.SessionID != "" {
		args = append(args, filter.SessionID)
		clauses = append(clauses, fmt.Sprintf("session_id = $%d", len(args)))
	}
	if filter.ToolName != "" {
		args = append(args, filter.ToolName)
		clauses = append(clauses, fmt.Sprintf("tool_name = $%d", len(args)))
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
		LIMIT $%d
	`, where, len(args))

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []AuditEntry
	for rows.Next() {
		var e AuditEntry
		if err := rows.Scan(
			&e.ID, &e.TenantID, &e.AgentID, &e.SessionID, &e.TurnID, &e.ToolCallID, &e.IdempotencyKey,
			&e.ToolName, &e.Arguments, &e.Status, &e.OutputPreview, &e.Error, &e.DurationMs, &e.CreatedAtMs,
		); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
