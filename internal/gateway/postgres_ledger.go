package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var _ LedgerStore = (*PostgresStore)(nil)

const pgLedgerColumns = `
	ledger_id, idempotency_key, tenant_id, agent_id, session_id, turn_id, tool_call_id,
	tool_name, arguments, classification, risk_level, target, http_method,
	status, reason, reviewer, review_note, compensation_note, result,
	lease_epoch, lease_expires_at_ms, created_at_ms, updated_at_ms,
	staged_at_ms, approved_at_ms, committed_at_ms, dropped_at_ms, compensated_at_ms
`

type pgRowScanner interface {
	Scan(dest ...any) error
}

func scanPGLedgerEntry(row pgRowScanner) (SideEffectEntry, error) {
	var (
		e         SideEffectEntry
		rawArgs   []byte
		rawStatus string
		rawResult []byte
	)
	err := row.Scan(
		&e.ID, &e.IdempotencyKey, &e.TenantID, &e.AgentID, &e.SessionID, &e.TurnID, &e.ToolCallID,
		&e.ToolName, &rawArgs, &e.Classification, &e.RiskLevel, &e.Target, &e.HTTPMethod,
		&rawStatus, &e.Reason, &e.Reviewer, &e.ReviewNote, &e.CompensationNote, &rawResult,
		&e.LeaseEpoch, &e.LeaseExpiresAtMs, &e.CreatedAtMs, &e.UpdatedAtMs,
		&e.StagedAtMs, &e.ApprovedAtMs, &e.CommittedAtMs, &e.DroppedAtMs, &e.CompensatedAtMs,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return SideEffectEntry{}, ErrLedgerNotFound
	}
	if err != nil {
		return SideEffectEntry{}, err
	}
	e.Status = NormalizeLedgerStatus(rawStatus)
	if len(rawArgs) == 0 {
		rawArgs = []byte(`{}`)
	}
	e.Arguments = json.RawMessage(rawArgs)
	if len(rawResult) > 0 {
		var res CallResult
		if err := json.Unmarshal(rawResult, &res); err != nil {
			return SideEffectEntry{}, fmt.Errorf("decode ledger result: %w", err)
		}
		e.Result = &res
	}
	return e, nil
}

func (s *PostgresStore) StageSideEffect(ctx context.Context, entry SideEffectEntry) (SideEffectEntry, bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return SideEffectEntry{}, false, err
	}
	defer tx.Rollback(ctx)

	key := strings.TrimSpace(entry.IdempotencyKey)
	if key == "" {
		key = "stage:" + uuid.NewString()
	}
	id := strings.TrimSpace(entry.ID)
	if id == "" {
		id = uuid.NewString()
	}
	args := entry.Arguments
	if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}
	now := s.now().UnixMilli()

	tag, err := tx.Exec(ctx, `
		INSERT INTO tool_idempotency (
			ledger_id, idempotency_key, tenant_id, agent_id, session_id, turn_id, tool_call_id,
			tool_name, arguments, classification, risk_level, target, http_method,
			status, reason, lease_epoch, lease_expires_at_ms,
			created_at_ms, updated_at_ms, staged_at_ms
		)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,0,0,$16,$16,$16)
		ON CONFLICT (idempotency_key) DO NOTHING
	`, id, key, entry.TenantID, entry.AgentID, entry.SessionID, entry.TurnID, entry.ToolCallID,
		entry.ToolName, args, entry.Classification, entry.RiskLevel, entry.Target, entry.HTTPMethod,
		string(LedgerStatusStaged), entry.Reason, now)
	if err != nil {
		return SideEffectEntry{}, false, err
	}

	got, err := scanPGLedgerEntry(tx.QueryRow(ctx,
		`SELECT `+pgLedgerColumns+` FROM tool_idempotency WHERE idempotency_key = $1`, key,
	))
	if err != nil {
		return SideEffectEntry{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return SideEffectEntry{}, false, err
	}
	return got, tag.RowsAffected() == 1, nil
}

func (s *PostgresStore) GetSideEffect(ctx context.Context, idOrKey string) (SideEffectEntry, error) {
	idOrKey = strings.TrimSpace(idOrKey)
	if idOrKey == "" {
		return SideEffectEntry{}, ErrLedgerNotFound
	}
	return scanPGLedgerEntry(s.pool.QueryRow(ctx,
		`SELECT `+pgLedgerColumns+` FROM tool_idempotency WHERE idempotency_key = $1 OR (ledger_id <> '' AND ledger_id = $1) LIMIT 1`,
		idOrKey,
	))
}

func (s *PostgresStore) ListSideEffects(ctx context.Context, filter LedgerFilter) ([]SideEffectEntry, error) {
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
	if filter.Status != "" {
		switch NormalizeLedgerStatus(string(filter.Status)) {
		case LedgerStatusExecuting:
			args = append(args, string(LedgerStatusExecuting), IdempotencyStatusInProgress)
			clauses = append(clauses, fmt.Sprintf("status IN ($%d, $%d)", len(args)-1, len(args)))
		case LedgerStatusCommitted:
			args = append(args, string(LedgerStatusCommitted), IdempotencyStatusCompleted)
			clauses = append(clauses, fmt.Sprintf("status IN ($%d, $%d)", len(args)-1, len(args)))
		default:
			args = append(args, string(NormalizeLedgerStatus(string(filter.Status))))
			clauses = append(clauses, fmt.Sprintf("status = $%d", len(args)))
		}
	}

	where := ""
	if len(clauses) > 0 {
		where = "WHERE " + strings.Join(clauses, " AND ")
	}
	args = append(args, limit)
	query := fmt.Sprintf(
		`SELECT %s FROM tool_idempotency %s ORDER BY updated_at_ms DESC, idempotency_key DESC LIMIT $%d`,
		pgLedgerColumns, where, len(args),
	)

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []SideEffectEntry
	for rows.Next() {
		e, err := scanPGLedgerEntry(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *PostgresStore) ApproveSideEffect(ctx context.Context, idOrKey, reviewer, note string) (SideEffectEntry, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return SideEffectEntry{}, err
	}
	defer tx.Rollback(ctx)

	e, err := scanPGLedgerEntry(tx.QueryRow(ctx,
		`SELECT `+pgLedgerColumns+` FROM tool_idempotency WHERE idempotency_key = $1 OR (ledger_id <> '' AND ledger_id = $1) FOR UPDATE`,
		idOrKey,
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

	if _, err := tx.Exec(ctx, `
		UPDATE tool_idempotency
		SET status = $1, reviewer = $2, review_note = $3, approved_at_ms = $4, updated_at_ms = $5
		WHERE idempotency_key = $6
	`, string(e.Status), e.Reviewer, e.ReviewNote, e.ApprovedAtMs, e.UpdatedAtMs, e.IdempotencyKey); err != nil {
		return SideEffectEntry{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return SideEffectEntry{}, err
	}
	return e, nil
}

func (s *PostgresStore) DropSideEffect(ctx context.Context, idOrKey, reviewer, note string) (SideEffectEntry, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return SideEffectEntry{}, err
	}
	defer tx.Rollback(ctx)

	e, err := scanPGLedgerEntry(tx.QueryRow(ctx,
		`SELECT `+pgLedgerColumns+` FROM tool_idempotency WHERE idempotency_key = $1 OR (ledger_id <> '' AND ledger_id = $1) FOR UPDATE`,
		idOrKey,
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

	if _, err := tx.Exec(ctx, `
		UPDATE tool_idempotency
		SET status = $1, reviewer = $2, review_note = $3, dropped_at_ms = $4, updated_at_ms = $5
		WHERE idempotency_key = $6
	`, string(e.Status), e.Reviewer, e.ReviewNote, e.DroppedAtMs, e.UpdatedAtMs, e.IdempotencyKey); err != nil {
		return SideEffectEntry{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return SideEffectEntry{}, err
	}
	return e, nil
}

func (s *PostgresStore) BeginApprovedExecution(ctx context.Context, idOrKey string, leaseEpoch int64) (SideEffectEntry, bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return SideEffectEntry{}, false, err
	}
	defer tx.Rollback(ctx)

	e, err := scanPGLedgerEntry(tx.QueryRow(ctx,
		`SELECT `+pgLedgerColumns+` FROM tool_idempotency WHERE idempotency_key = $1 OR (ledger_id <> '' AND ledger_id = $1) FOR UPDATE`,
		idOrKey,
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

	if _, err := tx.Exec(ctx, `
		UPDATE tool_idempotency
		SET status = $1, lease_epoch = $2, lease_expires_at_ms = $3, updated_at_ms = $4
		WHERE idempotency_key = $5
	`, string(e.Status), e.LeaseEpoch, e.LeaseExpiresAtMs, e.UpdatedAtMs, e.IdempotencyKey); err != nil {
		return SideEffectEntry{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return SideEffectEntry{}, false, err
	}
	return e, true, nil
}

func (s *PostgresStore) AbortApprovedExecution(ctx context.Context, idOrKey string, leaseEpoch int64) error {
	e, err := s.GetSideEffect(ctx, idOrKey)
	if err != nil {
		if errors.Is(err, ErrLedgerNotFound) {
			return nil
		}
		return err
	}
	return s.AbortIdempotency(ctx, e.IdempotencyKey, leaseEpoch)
}

func (s *PostgresStore) CommitSideEffect(ctx context.Context, idOrKey string, leaseEpoch int64, result CallResult) (SideEffectEntry, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return SideEffectEntry{}, err
	}
	defer tx.Rollback(ctx)

	e, err := scanPGLedgerEntry(tx.QueryRow(ctx,
		`SELECT `+pgLedgerColumns+` FROM tool_idempotency WHERE idempotency_key = $1 OR (ledger_id <> '' AND ledger_id = $1) FOR UPDATE`,
		idOrKey,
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

	if _, err := tx.Exec(ctx, `
		UPDATE tool_idempotency
		SET status = $1, result = $2, lease_expires_at_ms = 0, committed_at_ms = $3, updated_at_ms = $4
		WHERE idempotency_key = $5 AND lease_epoch = $6
	`, string(e.Status), raw, e.CommittedAtMs, e.UpdatedAtMs, e.IdempotencyKey, leaseEpoch); err != nil {
		return SideEffectEntry{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return SideEffectEntry{}, err
	}
	return e, nil
}

func (s *PostgresStore) CompensateSideEffect(ctx context.Context, idOrKey, reviewer, note string) (SideEffectEntry, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return SideEffectEntry{}, err
	}
	defer tx.Rollback(ctx)

	e, err := scanPGLedgerEntry(tx.QueryRow(ctx,
		`SELECT `+pgLedgerColumns+` FROM tool_idempotency WHERE idempotency_key = $1 OR (ledger_id <> '' AND ledger_id = $1) FOR UPDATE`,
		idOrKey,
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

	if _, err := tx.Exec(ctx, `
		UPDATE tool_idempotency
		SET status = $1, reviewer = $2, compensation_note = $3, compensated_at_ms = $4, updated_at_ms = $5
		WHERE idempotency_key = $6
	`, string(e.Status), e.Reviewer, e.CompensationNote, e.CompensatedAtMs, e.UpdatedAtMs, e.IdempotencyKey); err != nil {
		return SideEffectEntry{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return SideEffectEntry{}, err
	}
	return e, nil
}
