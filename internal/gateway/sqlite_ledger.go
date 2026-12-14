package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
)

var _ LedgerStore = (*SQLiteStore)(nil)

const sqliteLedgerColumns = `
	ledger_id, idempotency_key, tenant_id, agent_id, session_id, turn_id, tool_call_id,
	tool_name, arguments, classification, risk_level, target, http_method,
	status, reason, reviewer, review_note, compensation_note, result,
	lease_epoch, lease_expires_at_ms, created_at_ms, updated_at_ms,
	staged_at_ms, approved_at_ms, committed_at_ms, dropped_at_ms, compensated_at_ms
`

type sqliteRowScanner interface {
	Scan(dest ...any) error
}

func scanSQLiteLedgerEntry(row sqliteRowScanner) (SideEffectEntry, error) {
	var (
		e         SideEffectEntry
		rawArgs   string
		rawStatus string
		rawResult sql.NullString
	)
	err := row.Scan(
		&e.ID, &e.IdempotencyKey, &e.TenantID, &e.AgentID, &e.SessionID, &e.TurnID, &e.ToolCallID,
		&e.ToolName, &rawArgs, &e.Classification, &e.RiskLevel, &e.Target, &e.HTTPMethod,
		&rawStatus, &e.Reason, &e.Reviewer, &e.ReviewNote, &e.CompensationNote, &rawResult,
		&e.LeaseEpoch, &e.LeaseExpiresAtMs, &e.CreatedAtMs, &e.UpdatedAtMs,
		&e.StagedAtMs, &e.ApprovedAtMs, &e.CommittedAtMs, &e.DroppedAtMs, &e.CompensatedAtMs,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return SideEffectEntry{}, ErrLedgerNotFound
	}
	if err != nil {
		return SideEffectEntry{}, err
	}
	e.Status = NormalizeLedgerStatus(rawStatus)
	if rawArgs == "" {
		rawArgs = "{}"
	}
	e.Arguments = json.RawMessage(rawArgs)
	if rawResult.Valid && len(rawResult.String) > 0 {
		var res CallResult
		if err := json.Unmarshal([]byte(rawResult.String), &res); err != nil {
			return SideEffectEntry{}, fmt.Errorf("decode ledger result: %w", err)
		}
		e.Result = &res
	}
	return e, nil
}

func (s *SQLiteStore) StageSideEffect(ctx context.Context, entry SideEffectEntry) (SideEffectEntry, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return SideEffectEntry{}, false, err
	}
	defer tx.Rollback()

	key := strings.TrimSpace(entry.IdempotencyKey)
	if key == "" {
		key = "stage:" + uuid.NewString()
	}
	id := strings.TrimSpace(entry.ID)
	if id == "" {
		id = uuid.NewString()
	}
	args := string(entry.Arguments)
	if args == "" {
		args = "{}"
	}
	now := s.now().UnixMilli()

	res, err := tx.ExecContext(ctx, `
		INSERT INTO tool_idempotency (
			ledger_id, idempotency_key, tenant_id, agent_id, session_id, turn_id, tool_call_id,
			tool_name, arguments, classification, risk_level, target, http_method,
			status, reason, lease_epoch, lease_expires_at_ms,
			created_at_ms, updated_at_ms, staged_at_ms
		)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?, ?)
		ON CONFLICT (idempotency_key) DO NOTHING
	`, id, key, entry.TenantID, entry.AgentID, entry.SessionID, entry.TurnID, entry.ToolCallID,
		entry.ToolName, args, entry.Classification, entry.RiskLevel, entry.Target, entry.HTTPMethod,
		string(LedgerStatusStaged), entry.Reason, now, now, now)
	if err != nil {
		return SideEffectEntry{}, false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return SideEffectEntry{}, false, err
	}

	got, err := scanSQLiteLedgerEntry(tx.QueryRowContext(ctx,
		`SELECT `+sqliteLedgerColumns+` FROM tool_idempotency WHERE idempotency_key = ?`, key,
	))
	if err != nil {
		return SideEffectEntry{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return SideEffectEntry{}, false, err
	}
	return got, affected == 1, nil
}

func (s *SQLiteStore) GetSideEffect(ctx context.Context, idOrKey string) (SideEffectEntry, error) {
	idOrKey = strings.TrimSpace(idOrKey)
	if idOrKey == "" {
		return SideEffectEntry{}, ErrLedgerNotFound
	}
	return scanSQLiteLedgerEntry(s.db.QueryRowContext(ctx,
		`SELECT `+sqliteLedgerColumns+` FROM tool_idempotency WHERE idempotency_key = ? OR (ledger_id <> '' AND ledger_id = ?) LIMIT 1`,
		idOrKey, idOrKey,
	))
}

func (s *SQLiteStore) ListSideEffects(ctx context.Context, filter LedgerFilter) ([]SideEffectEntry, error) {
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
	if filter.Status != "" {
		switch NormalizeLedgerStatus(string(filter.Status)) {
		case LedgerStatusExecuting:
			clauses = append(clauses, "status IN (?, ?)")
			args = append(args, string(LedgerStatusExecuting), IdempotencyStatusInProgress)
		case LedgerStatusCommitted:
			clauses = append(clauses, "status IN (?, ?)")
			args = append(args, string(LedgerStatusCommitted), IdempotencyStatusCompleted)
		default:
			clauses = append(clauses, "status = ?")
			args = append(args, string(NormalizeLedgerStatus(string(filter.Status))))
		}
	}

	where := ""
	if len(clauses) > 0 {
		where = "WHERE " + strings.Join(clauses, " AND ")
	}
	args = append(args, limit)
	query := fmt.Sprintf(
		`SELECT %s FROM tool_idempotency %s ORDER BY updated_at_ms DESC, idempotency_key DESC LIMIT ?`,
		sqliteLedgerColumns, where,
	)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []SideEffectEntry
	for rows.Next() {
		e, err := scanSQLiteLedgerEntry(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *SQLiteStore) ApproveSideEffect(ctx context.Context, idOrKey, reviewer, note string) (SideEffectEntry, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return SideEffectEntry{}, err
	}
	defer tx.Rollback()

	e, err := scanSQLiteLedgerEntry(tx.QueryRowContext(ctx,
		`SELECT `+sqliteLedgerColumns+` FROM tool_idempotency WHERE idempotency_key = ? OR (ledger_id <> '' AND ledger_id = ?) LIMIT 1`,
		idOrKey, idOrKey,
	))
	if err != nil {
		return SideEffectEntry{}, err
	}
	if err := ValidateLedgerTransition(e.Status, LedgerStatusApproved); err != nil {
		return SideEffectEntry{}, err
	}

	now := s.now().UnixMilli()
	e.Status = LedgerStatusApproved
	e.Reviewer = strings.TrimSpace(reviewer)
	e.ReviewNote = strings.TrimSpace(note)
	e.ApprovedAtMs = now
	e.UpdatedAtMs = now

	if _, err := tx.ExecContext(ctx, `
		UPDATE tool_idempotency
		SET status = ?, reviewer = ?, review_note = ?, approved_at_ms = ?, updated_at_ms = ?
		WHERE idempotency_key = ?
	`, string(e.Status), e.Reviewer, e.ReviewNote, e.ApprovedAtMs, e.UpdatedAtMs, e.IdempotencyKey); err != nil {
		return SideEffectEntry{}, err
	}
	if err := tx.Commit(); err != nil {
		return SideEffectEntry{}, err
	}
	return e, nil
}

func (s *SQLiteStore) DropSideEffect(ctx context.Context, idOrKey, reviewer, note string) (SideEffectEntry, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return SideEffectEntry{}, err
	}
	defer tx.Rollback()

	e, err := scanSQLiteLedgerEntry(tx.QueryRowContext(ctx,
		`SELECT `+sqliteLedgerColumns+` FROM tool_idempotency WHERE idempotency_key = ? OR (ledger_id <> '' AND ledger_id = ?) LIMIT 1`,
		idOrKey, idOrKey,
	))
	if err != nil {
		return SideEffectEntry{}, err
	}
	if err := ValidateLedgerTransition(e.Status, LedgerStatusDropped); err != nil {
		return SideEffectEntry{}, err
	}

	now := s.now().UnixMilli()
	e.Status = LedgerStatusDropped
	if r := strings.TrimSpace(reviewer); r != "" {
		e.Reviewer = r
	}
	e.ReviewNote = strings.TrimSpace(note)
	e.DroppedAtMs = now
	e.UpdatedAtMs = now

	if _, err := tx.ExecContext(ctx, `
		UPDATE tool_idempotency
		SET status = ?, reviewer = ?, review_note = ?, dropped_at_ms = ?, updated_at_ms = ?
		WHERE idempotency_key = ?
	`, string(e.Status), e.Reviewer, e.ReviewNote, e.DroppedAtMs, e.UpdatedAtMs, e.IdempotencyKey); err != nil {
		return SideEffectEntry{}, err
	}
	if err := tx.Commit(); err != nil {
		return SideEffectEntry{}, err
	}
	return e, nil
}

func (s *SQLiteStore) BeginApprovedExecution(ctx context.Context, idOrKey string, leaseEpoch int64) (SideEffectEntry, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return SideEffectEntry{}, false, err
	}
	defer tx.Rollback()

	e, err := scanSQLiteLedgerEntry(tx.QueryRowContext(ctx,
		`SELECT `+sqliteLedgerColumns+` FROM tool_idempotency WHERE idempotency_key = ? OR (ledger_id <> '' AND ledger_id = ?) LIMIT 1`,
		idOrKey, idOrKey,
	))
	if err != nil {
		return SideEffectEntry{}, false, err
	}

	now := s.now().UnixMilli()
	switch e.Status {
	case LedgerStatusCommitted, LedgerStatusCompensated:
		return e, false, nil
	case LedgerStatusDropped:
		return e, false, ErrSideEffectDropped
	case LedgerStatusStaged:
		return e, false, fmt.Errorf("%w: entry must be approved before execution", ErrInvalidLedgerTransition)
	case LedgerStatusExecuting:
		if e.LeaseExpiresAtMs == 0 || now < e.LeaseExpiresAtMs {
			if leaseEpoch > 0 && e.LeaseEpoch > 0 && leaseEpoch < e.LeaseEpoch {
				return SideEffectEntry{}, false, ErrIdempotencyStaleEpoch
			}
			return SideEffectEntry{}, false, ErrIdempotencyInProgress
		}
		if e.LeaseEpoch > 0 && leaseEpoch <= e.LeaseEpoch {
			return SideEffectEntry{}, false, ErrIdempotencyStaleEpoch
		}
		if leaseEpoch <= e.LeaseEpoch {
			leaseEpoch = e.LeaseEpoch + 1
		}
	case LedgerStatusApproved:
		if leaseEpoch <= e.LeaseEpoch {
			leaseEpoch = e.LeaseEpoch + 1
		}
	default:
		return SideEffectEntry{}, false, fmt.Errorf("%w: unexpected status %q", ErrInvalidLedgerTransition, e.Status)
	}

	e.Status = LedgerStatusExecuting
	e.LeaseEpoch = leaseEpoch
	e.LeaseExpiresAtMs = now + s.leaseTTL.Milliseconds()
	e.UpdatedAtMs = now

	if _, err := tx.ExecContext(ctx, `
		UPDATE tool_idempotency
		SET status = ?, lease_epoch = ?, lease_expires_at_ms = ?, updated_at_ms = ?
		WHERE idempotency_key = ?
	`, string(e.Status), e.LeaseEpoch, e.LeaseExpiresAtMs, e.UpdatedAtMs, e.IdempotencyKey); err != nil {
		return SideEffectEntry{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return SideEffectEntry{}, false, err
	}
	return e, true, nil
}

func (s *SQLiteStore) AbortApprovedExecution(ctx context.Context, idOrKey string, leaseEpoch int64) error {
	e, err := s.GetSideEffect(ctx, idOrKey)
	if err != nil {
		if errors.Is(err, ErrLedgerNotFound) {
			return nil
		}
		return err
	}
	return s.AbortIdempotency(ctx, e.IdempotencyKey, leaseEpoch)
}

func (s *SQLiteStore) CommitSideEffect(ctx context.Context, idOrKey string, leaseEpoch int64, result CallResult) (SideEffectEntry, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return SideEffectEntry{}, err
	}
	defer tx.Rollback()

	e, err := scanSQLiteLedgerEntry(tx.QueryRowContext(ctx,
		`SELECT `+sqliteLedgerColumns+` FROM tool_idempotency WHERE idempotency_key = ? OR (ledger_id <> '' AND ledger_id = ?) LIMIT 1`,
		idOrKey, idOrKey,
	))
	if err != nil {
		return SideEffectEntry{}, err
	}
	if e.Status == LedgerStatusCommitted {
		return e, nil
	}
	if e.Status != LedgerStatusExecuting {
		return SideEffectEntry{}, ValidateLedgerTransition(e.Status, LedgerStatusCommitted)
	}
	if e.LeaseEpoch != leaseEpoch {
		return SideEffectEntry{}, ErrIdempotencyStaleEpoch
	}

	raw, err := json.Marshal(result)
	if err != nil {
		return SideEffectEntry{}, err
	}
	now := s.now().UnixMilli()
	cp := result
	e.Status = LedgerStatusCommitted
	e.Result = &cp
	e.LeaseExpiresAtMs = 0
	e.CommittedAtMs = now
	e.UpdatedAtMs = now

	if _, err := tx.ExecContext(ctx, `
		UPDATE tool_idempotency
		SET status = ?, result = ?, lease_expires_at_ms = 0, committed_at_ms = ?, updated_at_ms = ?
		WHERE idempotency_key = ? AND lease_epoch = ?
	`, string(e.Status), string(raw), e.CommittedAtMs, e.UpdatedAtMs, e.IdempotencyKey, leaseEpoch); err != nil {
		return SideEffectEntry{}, err
	}
	if err := tx.Commit(); err != nil {
		return SideEffectEntry{}, err
	}
	return e, nil
}

func (s *SQLiteStore) CompensateSideEffect(ctx context.Context, idOrKey, reviewer, note string) (SideEffectEntry, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return SideEffectEntry{}, err
	}
	defer tx.Rollback()

	e, err := scanSQLiteLedgerEntry(tx.QueryRowContext(ctx,
		`SELECT `+sqliteLedgerColumns+` FROM tool_idempotency WHERE idempotency_key = ? OR (ledger_id <> '' AND ledger_id = ?) LIMIT 1`,
		idOrKey, idOrKey,
	))
	if err != nil {
		return SideEffectEntry{}, err
	}
	if err := ValidateLedgerTransition(e.Status, LedgerStatusCompensated); err != nil {
		return SideEffectEntry{}, err
	}

	now := s.now().UnixMilli()
	e.Status = LedgerStatusCompensated
	if r := strings.TrimSpace(reviewer); r != "" {
		e.Reviewer = r
	}
	e.CompensationNote = strings.TrimSpace(note)
	e.CompensatedAtMs = now
	e.UpdatedAtMs = now

	if _, err := tx.ExecContext(ctx, `
		UPDATE tool_idempotency
		SET status = ?, reviewer = ?, compensation_note = ?, compensated_at_ms = ?, updated_at_ms = ?
		WHERE idempotency_key = ?
	`, string(e.Status), e.Reviewer, e.CompensationNote, e.CompensatedAtMs, e.UpdatedAtMs, e.IdempotencyKey); err != nil {
		return SideEffectEntry{}, err
	}
	if err := tx.Commit(); err != nil {
		return SideEffectEntry{}, err
	}
	return e, nil
}
