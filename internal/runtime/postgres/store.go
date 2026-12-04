package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/KailBug/Kepler/internal/runtime"
	"github.com/KailBug/Kepler/internal/telemetry"
	"github.com/KailBug/Kepler/migrations"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const NotifyChannel = "kepler_events"

// Store implements runtime.Store backed by PostgreSQL (ACID + SKIP LOCKED + Epoch Fencing).
type Store struct {
	pool             *pgxpool.Pool
	now              func() time.Time
	maxAttempts      int
	mu               sync.RWMutex
	onSessionUpdated func(sessionID string)
}

func New(pool *pgxpool.Pool) *Store {
	return &Store{
		pool:        pool,
		now:         time.Now,
		maxAttempts: runtime.DefaultMaxTaskAttempts,
	}
}

// WithClock overrides the clock (useful in tests for lease expiration).
func (s *Store) WithClock(fn func() time.Time) *Store {
	s.now = fn
	return s
}

// WithMaxAttempts overrides the default max_attempts assigned to newly created tasks.
func (s *Store) WithMaxAttempts(maxAttempts int) *Store {
	if maxAttempts > 0 {
		s.maxAttempts = maxAttempts
	}
	return s
}

// SetOnSessionUpdated registers an optional hook invoked when background scheduling
// transitions a session state (such as dead-lettering an expired task).
func (s *Store) SetOnSessionUpdated(fn func(sessionID string)) {
	s.mu.Lock()
	s.onSessionUpdated = fn
	s.mu.Unlock()
}

func (s *Store) notifySessionUpdated(sessionID string) {
	s.mu.RLock()
	fn := s.onSessionUpdated
	s.mu.RUnlock()
	if fn != nil && sessionID != "" {
		fn(sessionID)
	}
}

func effectiveMaxAttempts(n int) int {
	if n <= 0 {
		return runtime.DefaultMaxTaskAttempts
	}
	return n
}

func (s *Store) nowMs() int64 { return s.now().UnixMilli() }

// Migrate applies the embedded runtime schemas idempotently.
func (s *Store) Migrate(ctx context.Context) error {
	for _, sql := range []string{migrations.InitSQL, migrations.TraceSQL, migrations.TaskRetrySQL} {
		if _, err := s.pool.Exec(ctx, sql); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) RegisterWorker(ctx context.Context, reg runtime.WorkerRegistration) error {
	caps, err := json.Marshal(reg.Capabilities)
	if err != nil {
		return err
	}
	now := s.nowMs()
	_, err = s.pool.Exec(ctx, `
		INSERT INTO workers (id, runtime, version, capabilities, active_tasks, last_heartbeat_ms, created_at_ms)
		VALUES ($1, $2, $3, $4, 0, $5, $5)
		ON CONFLICT (id) DO UPDATE SET
			runtime = EXCLUDED.runtime,
			version = EXCLUDED.version,
			capabilities = EXCLUDED.capabilities,
			last_heartbeat_ms = EXCLUDED.last_heartbeat_ms
	`, reg.WorkerID, reg.Runtime, reg.Version, caps, now)
	return err
}

func (s *Store) HeartbeatWorker(ctx context.Context, workerID string, activeTasks int32) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE workers SET active_tasks = $1, last_heartbeat_ms = $2 WHERE id = $3
	`, activeTasks, s.nowMs(), workerID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return runtime.ErrNotFound
	}
	return nil
}

func (s *Store) ListWorkers(ctx context.Context) ([]runtime.WorkerInfo, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, runtime, version, capabilities, active_tasks, last_heartbeat_ms, created_at_ms
		FROM workers
		ORDER BY last_heartbeat_ms DESC, id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []runtime.WorkerInfo
	for rows.Next() {
		var (
			w       runtime.WorkerInfo
			rawCaps []byte
		)
		if err := rows.Scan(&w.ID, &w.Runtime, &w.Version, &rawCaps, &w.ActiveTasks, &w.LastHeartbeatMs, &w.CreatedAtMs); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(rawCaps, &w.Capabilities)
		out = append(out, w)
	}
	return out, rows.Err()
}

func (s *Store) CreateSession(ctx context.Context, agentID string) (runtime.Session, error) {
	now := s.nowMs()
	sess := runtime.Session{
		ID:          uuid.NewString(),
		AgentID:     agentID,
		Status:      runtime.SessionStatusIdle,
		CreatedAtMs: now,
		UpdatedAtMs: now,
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO sessions (id, agent_id, title, status, last_seq, active_worker_id, lease_epoch, created_at_ms, updated_at_ms)
		VALUES ($1, $2, '', $3, 0, '', 0, $4, $4)
	`, sess.ID, sess.AgentID, sess.Status, now)
	if err != nil {
		return runtime.Session{}, err
	}
	return sess, nil
}

func (s *Store) ListSessions(ctx context.Context, agentID string, limit int) ([]runtime.Session, error) {
	if limit <= 0 {
		limit = 100
	}
	var (
		rows pgx.Rows
		err  error
	)
	if agentID != "" {
		rows, err = s.pool.Query(ctx, `
			SELECT id, agent_id, title, status, last_seq, active_worker_id, lease_epoch, last_trace_id, created_at_ms, updated_at_ms
			FROM sessions WHERE agent_id = $1
			ORDER BY updated_at_ms DESC, id DESC LIMIT $2
		`, agentID, limit)
	} else {
		rows, err = s.pool.Query(ctx, `
			SELECT id, agent_id, title, status, last_seq, active_worker_id, lease_epoch, last_trace_id, created_at_ms, updated_at_ms
			FROM sessions
			ORDER BY updated_at_ms DESC, id DESC LIMIT $1
		`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []runtime.Session
	for rows.Next() {
		var sess runtime.Session
		if err := rows.Scan(
			&sess.ID, &sess.AgentID, &sess.Title, &sess.Status, &sess.LastSeq,
			&sess.ActiveWorkerID, &sess.LeaseEpoch, &sess.LastTraceID, &sess.CreatedAtMs, &sess.UpdatedAtMs,
		); err != nil {
			return nil, err
		}
		out = append(out, sess)
	}
	return out, rows.Err()
}

func (s *Store) GetSession(ctx context.Context, sessionID string) (runtime.Session, []runtime.Event, error) {
	var sess runtime.Session
	err := s.pool.QueryRow(ctx, `
		SELECT id, agent_id, title, status, last_seq, active_worker_id, lease_epoch, last_trace_id, created_at_ms, updated_at_ms
		FROM sessions WHERE id = $1
	`, sessionID).Scan(
		&sess.ID, &sess.AgentID, &sess.Title, &sess.Status, &sess.LastSeq,
		&sess.ActiveWorkerID, &sess.LeaseEpoch, &sess.LastTraceID, &sess.CreatedAtMs, &sess.UpdatedAtMs,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return runtime.Session{}, nil, runtime.ErrNotFound
	}
	if err != nil {
		return runtime.Session{}, nil, err
	}
	evs, err := s.ListEvents(ctx, sessionID, 0)
	if err != nil {
		return runtime.Session{}, nil, err
	}
	return sess, evs, nil
}

func (s *Store) GetTask(ctx context.Context, taskID string) (runtime.Task, error) {
	var task runtime.Task
	err := s.pool.QueryRow(ctx, `
		SELECT id, session_id, turn_id, agent_id, status, worker_id,
		       lease_id, lease_epoch, lease_expires_at_ms,
		       attempts, max_attempts, last_error_at_ms, cancel_requested_at_ms,
		       traceparent, error, created_at_ms, updated_at_ms
		FROM tasks WHERE id = $1
	`, taskID).Scan(
		&task.ID, &task.SessionID, &task.TurnID, &task.AgentID, &task.Status, &task.WorkerID,
		&task.Lease.LeaseID, &task.Lease.Epoch, &task.Lease.ExpiresAtMs,
		&task.Attempts, &task.MaxAttempts, &task.LastErrorAtMs, &task.CancelRequestedAtMs,
		&task.Traceparent, &task.Error, &task.CreatedAtMs, &task.UpdatedAtMs,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return runtime.Task{}, runtime.ErrNotFound
	}
	if err != nil {
		return runtime.Task{}, err
	}
	task.Lease.CancelRequested = task.CancelRequestedAtMs > 0
	return task, nil
}

func (s *Store) ListEvents(ctx context.Context, sessionID string, sinceSeq int64) ([]runtime.Event, error) {
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM sessions WHERE id = $1)`, sessionID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, runtime.ErrNotFound
	}
	return queryEvents(ctx, s.pool, sessionID, sinceSeq)
}

func (s *Store) SubmitUserMessage(ctx context.Context, sessionID, text string) (string, runtime.Event, runtime.Task, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", runtime.Event{}, runtime.Task{}, err
	}
	defer tx.Rollback(ctx)

	var (
		agentID string
		title   string
		status  string
		lastSeq int64
	)
	err = tx.QueryRow(ctx, `
		SELECT agent_id, title, status, last_seq FROM sessions WHERE id = $1 FOR UPDATE
	`, sessionID).Scan(&agentID, &title, &status, &lastSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", runtime.Event{}, runtime.Task{}, runtime.ErrNotFound
	}
	if err != nil {
		return "", runtime.Event{}, runtime.Task{}, err
	}
	if status != runtime.SessionStatusIdle {
		return "", runtime.Event{}, runtime.Task{}, runtime.ErrSessionBusy
	}

	now := s.nowMs()
	turnID := uuid.NewString()
	payload, _ := json.Marshal(map[string]string{"text": text})
	ev := runtime.Event{
		ID:        uuid.NewString(),
		Seq:       lastSeq + 1,
		SessionID: sessionID,
		TurnID:    turnID,
		Type:      "user",
		Payload:   payload,
		TsMs:      now,
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO events (id, session_id, seq, turn_id, type, payload, ts_ms)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`, ev.ID, ev.SessionID, ev.Seq, ev.TurnID, ev.Type, ev.Payload, ev.TsMs); err != nil {
		return "", runtime.Event{}, runtime.Task{}, err
	}

	if title == "" {
		runes := []rune(text)
		if len(runes) > 40 {
			runes = runes[:40]
		}
		title = string(runes)
	}
	traceparent := telemetry.InjectTraceparent(ctx)
	traceID := telemetry.TraceIDFromTraceparent(traceparent)
	if _, err := tx.Exec(ctx, `
		UPDATE sessions
		SET title = $1, status = $2, last_seq = $3,
		    last_trace_id = CASE WHEN $4 <> '' THEN $4 ELSE last_trace_id END,
		    updated_at_ms = $5
		WHERE id = $6
	`, title, runtime.SessionStatusRunning, ev.Seq, traceID, now, sessionID); err != nil {
		return "", runtime.Event{}, runtime.Task{}, err
	}

	task := runtime.Task{
		ID:          uuid.NewString(),
		SessionID:   sessionID,
		TurnID:      turnID,
		AgentID:     agentID,
		Status:      runtime.TaskStatusPending,
		MaxAttempts: s.maxAttempts,
		Traceparent: traceparent,
		CreatedAtMs: now,
		UpdatedAtMs: now,
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO tasks (id, session_id, turn_id, agent_id, status, max_attempts, traceparent, created_at_ms, updated_at_ms)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8)
	`, task.ID, task.SessionID, task.TurnID, task.AgentID, task.Status, task.MaxAttempts, task.Traceparent, now); err != nil {
		return "", runtime.Event{}, runtime.Task{}, err
	}

	if err := notifyEvents(ctx, tx, sessionID, ev.Seq); err != nil {
		return "", runtime.Event{}, runtime.Task{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", runtime.Event{}, runtime.Task{}, err
	}
	return turnID, ev, task, nil
}

func (s *Store) ResolveApproval(ctx context.Context, sessionID, toolCallID string, approved bool, reason string) (runtime.Event, runtime.Task, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return runtime.Event{}, runtime.Task{}, err
	}
	defer tx.Rollback(ctx)

	var (
		agentID string
		status  string
		lastSeq int64
	)
	err = tx.QueryRow(ctx, `
		SELECT agent_id, status, last_seq FROM sessions WHERE id = $1 FOR UPDATE
	`, sessionID).Scan(&agentID, &status, &lastSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return runtime.Event{}, runtime.Task{}, runtime.ErrNotFound
	}
	if err != nil {
		return runtime.Event{}, runtime.Task{}, err
	}
	if status != runtime.SessionStatusWaitingApproval {
		return runtime.Event{}, runtime.Task{}, runtime.ErrNotWaitingReview
	}

	var turnID string
	err = tx.QueryRow(ctx, `
		SELECT turn_id FROM events WHERE session_id = $1 ORDER BY seq DESC LIMIT 1
	`, sessionID).Scan(&turnID)
	if errors.Is(err, pgx.ErrNoRows) {
		turnID = uuid.NewString()
	} else if err != nil {
		return runtime.Event{}, runtime.Task{}, err
	}

	now := s.nowMs()
	payload, _ := json.Marshal(map[string]any{
		"toolCallId": toolCallID,
		"approved":   approved,
		"reason":     reason,
	})
	ev := runtime.Event{
		ID:        uuid.NewString(),
		Seq:       lastSeq + 1,
		SessionID: sessionID,
		TurnID:    turnID,
		Type:      "approval-resolved",
		Payload:   payload,
		TsMs:      now,
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO events (id, session_id, seq, turn_id, type, payload, ts_ms)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`, ev.ID, ev.SessionID, ev.Seq, ev.TurnID, ev.Type, ev.Payload, ev.TsMs); err != nil {
		return runtime.Event{}, runtime.Task{}, err
	}
	traceparent := telemetry.InjectTraceparent(ctx)
	traceID := telemetry.TraceIDFromTraceparent(traceparent)
	if _, err := tx.Exec(ctx, `
		UPDATE sessions
		SET status = $1, last_seq = $2,
		    last_trace_id = CASE WHEN $3 <> '' THEN $3 ELSE last_trace_id END,
		    updated_at_ms = $4
		WHERE id = $5
	`, runtime.SessionStatusRunning, ev.Seq, traceID, now, sessionID); err != nil {
		return runtime.Event{}, runtime.Task{}, err
	}

	task := runtime.Task{
		ID:          uuid.NewString(),
		SessionID:   sessionID,
		TurnID:      turnID,
		AgentID:     agentID,
		Status:      runtime.TaskStatusPending,
		MaxAttempts: s.maxAttempts,
		Traceparent: traceparent,
		CreatedAtMs: now,
		UpdatedAtMs: now,
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO tasks (id, session_id, turn_id, agent_id, status, max_attempts, traceparent, created_at_ms, updated_at_ms)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8)
	`, task.ID, task.SessionID, task.TurnID, task.AgentID, task.Status, task.MaxAttempts, task.Traceparent, now); err != nil {
		return runtime.Event{}, runtime.Task{}, err
	}
	if err := notifyEvents(ctx, tx, sessionID, ev.Seq); err != nil {
		return runtime.Event{}, runtime.Task{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return runtime.Event{}, runtime.Task{}, err
	}
	return ev, task, nil
}

func (s *Store) ResumeSession(ctx context.Context, sessionID string) (runtime.Task, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return runtime.Task{}, err
	}
	defer tx.Rollback(ctx)

	var (
		agentID string
		status  string
		lastSeq int64
	)
	err = tx.QueryRow(ctx, `
		SELECT agent_id, status, last_seq FROM sessions WHERE id = $1 FOR UPDATE
	`, sessionID).Scan(&agentID, &status, &lastSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return runtime.Task{}, runtime.ErrNotFound
	}
	if err != nil {
		return runtime.Task{}, err
	}
	if status != runtime.SessionStatusIdle {
		return runtime.Task{}, runtime.ErrSessionBusy
	}

	var turnID string
	err = tx.QueryRow(ctx, `
		SELECT turn_id FROM events WHERE session_id = $1 ORDER BY seq DESC LIMIT 1
	`, sessionID).Scan(&turnID)
	if errors.Is(err, pgx.ErrNoRows) {
		turnID = uuid.NewString()
	} else if err != nil {
		return runtime.Task{}, err
	}

	now := s.nowMs()
	if _, err := tx.Exec(ctx, `UPDATE sessions SET status = $1, updated_at_ms = $2 WHERE id = $3`,
		runtime.SessionStatusRunning, now, sessionID); err != nil {
		return runtime.Task{}, err
	}
	task := runtime.Task{
		ID:          uuid.NewString(),
		SessionID:   sessionID,
		TurnID:      turnID,
		AgentID:     agentID,
		Status:      runtime.TaskStatusPending,
		MaxAttempts: s.maxAttempts,
		CreatedAtMs: now,
		UpdatedAtMs: now,
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO tasks (id, session_id, turn_id, agent_id, status, max_attempts, created_at_ms, updated_at_ms)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $7)
	`, task.ID, task.SessionID, task.TurnID, task.AgentID, task.Status, task.MaxAttempts, now); err != nil {
		return runtime.Task{}, err
	}
	if err := notifyEvents(ctx, tx, sessionID, lastSeq); err != nil {
		return runtime.Task{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return runtime.Task{}, err
	}
	return task, nil
}

func (s *Store) CancelSession(ctx context.Context, sessionID string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var (
		prevStatus string
		lastSeq    int64
	)
	err = tx.QueryRow(ctx, `
		SELECT status, last_seq FROM sessions WHERE id = $1 FOR UPDATE
	`, sessionID).Scan(&prevStatus, &lastSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return runtime.ErrNotFound
	}
	if err != nil {
		return err
	}

	now := s.nowMs()
	rows, err := tx.Query(ctx, `
		UPDATE tasks SET status = $1, cancel_requested_at_ms = $2, updated_at_ms = $2
		WHERE session_id = $3 AND status IN ($4, $5)
		RETURNING turn_id
	`, runtime.TaskStatusCancelled, now, sessionID, runtime.TaskStatusPending, runtime.TaskStatusLeased)
	if err != nil {
		return err
	}
	var cancelledTurnID string
	cancelledCount := 0
	for rows.Next() {
		var tid string
		if err := rows.Scan(&tid); err != nil {
			rows.Close()
			return err
		}
		if cancelledTurnID == "" {
			cancelledTurnID = tid
		}
		cancelledCount++
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	if cancelledCount > 0 || prevStatus != runtime.SessionStatusIdle {
		turnID := cancelledTurnID
		if turnID == "" {
			err = tx.QueryRow(ctx, `
				SELECT turn_id FROM events WHERE session_id = $1 ORDER BY seq DESC LIMIT 1
			`, sessionID).Scan(&turnID)
			if errors.Is(err, pgx.ErrNoRows) {
				turnID = uuid.NewString()
			} else if err != nil {
				return err
			}
		}
		seq, err := insertTurnCancelledEventTx(ctx, tx, sessionID, turnID, lastSeq, now)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE sessions SET status = $1, active_worker_id = '', last_seq = $2, updated_at_ms = $3 WHERE id = $4
		`, runtime.SessionStatusIdle, seq, now, sessionID); err != nil {
			return err
		}
		if err := notifyEvents(ctx, tx, sessionID, seq); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (s *Store) CancelTask(ctx context.Context, taskID string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var (
		sessionID string
		lastSeq   int64
	)
	err = tx.QueryRow(ctx, `
		SELECT id, last_seq FROM sessions
		WHERE id = (SELECT session_id FROM tasks WHERE id = $1)
		FOR UPDATE
	`, taskID).Scan(&sessionID, &lastSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return runtime.ErrNotFound
	}
	if err != nil {
		return err
	}

	var (
		turnID string
		status string
	)
	err = tx.QueryRow(ctx, `
		SELECT turn_id, status FROM tasks WHERE id = $1 FOR UPDATE
	`, taskID).Scan(&turnID, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return runtime.ErrNotFound
	}
	if err != nil {
		return err
	}
	if status == runtime.TaskStatusCancelled {
		return nil
	}
	if runtime.IsTerminalTaskStatus(status) || status == runtime.TaskStatusSuspended {
		return runtime.ErrTaskTerminal
	}

	now := s.nowMs()
	if _, err := tx.Exec(ctx, `
		UPDATE tasks SET status = $1, cancel_requested_at_ms = $2, updated_at_ms = $2 WHERE id = $3
	`, runtime.TaskStatusCancelled, now, taskID); err != nil {
		return err
	}
	seq, err := insertTurnCancelledEventTx(ctx, tx, sessionID, turnID, lastSeq, now)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE sessions
		SET status = CASE WHEN status = $1 THEN $2 ELSE status END,
		    active_worker_id = CASE WHEN status = $1 THEN '' ELSE active_worker_id END,
		    last_seq = $3,
		    updated_at_ms = $4
		WHERE id = $5
	`, runtime.SessionStatusRunning, runtime.SessionStatusIdle, seq, now, sessionID); err != nil {
		return err
	}
	if err := notifyEvents(ctx, tx, sessionID, seq); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func insertTurnCancelledEventTx(ctx context.Context, tx pgx.Tx, sessionID, turnID string, lastSeq, now int64) (int64, error) {
	payload, err := json.Marshal(map[string]string{
		"status": "cancelled",
		"error":  "cancelled by user",
	})
	if err != nil {
		return 0, err
	}
	seq := lastSeq + 1
	if _, err := tx.Exec(ctx, `
		INSERT INTO events (id, session_id, seq, turn_id, type, payload, ts_ms)
		VALUES ($1, $2, $3, $4, 'turn-ended', $5, $6)
	`, uuid.NewString(), sessionID, seq, turnID, payload, now); err != nil {
		return 0, err
	}
	return seq, nil
}

func (s *Store) ListCancelledTasks(ctx context.Context, workerID string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id FROM tasks
		WHERE worker_id = $1 AND status = $2 AND lease_expires_at_ms > $3
		ORDER BY cancel_requested_at_ms ASC, created_at_ms ASC
	`, workerID, runtime.TaskStatusCancelled, s.nowMs())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// AcquireTask claims one pending or lease-expired task using FOR UPDATE SKIP LOCKED.
// Tasks whose attempts have reached max_attempts are transitioned to dead_lettered and skipped.
func (s *Store) AcquireTask(ctx context.Context, workerID string, leaseTTL time.Duration) (*runtime.AcquiredTask, error) {
	for {
		acq, deadLetterCandidate, err := s.tryAcquireOnce(ctx, workerID, leaseTTL)
		if err != nil {
			return nil, err
		}
		if deadLetterCandidate != nil {
			transitioned, err := s.deadLetterClaimableTask(ctx, deadLetterCandidate.ID, deadLetterCandidate.SessionID)
			if err != nil {
				return nil, err
			}
			if transitioned {
				s.notifySessionUpdated(deadLetterCandidate.SessionID)
			}
			continue
		}
		return acq, nil
	}
}

func (s *Store) tryAcquireOnce(ctx context.Context, workerID string, leaseTTL time.Duration) (*runtime.AcquiredTask, *runtime.Task, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback(ctx)

	now := s.nowMs()
	var task runtime.Task
	err = tx.QueryRow(ctx, `
		SELECT id, session_id, turn_id, agent_id, status, lease_epoch,
		       attempts, max_attempts, last_error_at_ms, cancel_requested_at_ms,
		       traceparent, error, created_at_ms
		FROM tasks
		WHERE status = $1
		   OR (status = $2 AND lease_expires_at_ms <= $3)
		ORDER BY created_at_ms ASC
		FOR UPDATE SKIP LOCKED
		LIMIT 1
	`, runtime.TaskStatusPending, runtime.TaskStatusLeased, now).Scan(
		&task.ID, &task.SessionID, &task.TurnID, &task.AgentID, &task.Status, &task.Lease.Epoch,
		&task.Attempts, &task.MaxAttempts, &task.LastErrorAtMs, &task.CancelRequestedAtMs,
		&task.Traceparent, &task.Error, &task.CreatedAtMs,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}

	maxAtt := effectiveMaxAttempts(task.MaxAttempts)
	if task.Attempts >= maxAtt {
		return nil, &task, nil
	}

	expiredLease := task.Status == runtime.TaskStatusLeased
	if expiredLease {
		task.LastErrorAtMs = now
		if task.Error == "" {
			task.Error = "worker lease expired"
		}
	}

	task.Attempts++
	task.Status = runtime.TaskStatusLeased
	task.WorkerID = workerID
	task.Lease.LeaseID = uuid.NewString()
	task.Lease.Epoch++
	task.Lease.ExpiresAtMs = now + leaseTTL.Milliseconds()
	task.Lease.CancelRequested = task.CancelRequestedAtMs > 0
	task.UpdatedAtMs = now

	if _, err := tx.Exec(ctx, `
		UPDATE tasks
		SET status = $1, worker_id = $2, lease_id = $3, lease_epoch = $4, lease_expires_at_ms = $5,
		    attempts = $6, last_error_at_ms = $7, error = $8, updated_at_ms = $9
		WHERE id = $10
	`, task.Status, task.WorkerID, task.Lease.LeaseID, task.Lease.Epoch, task.Lease.ExpiresAtMs,
		task.Attempts, task.LastErrorAtMs, task.Error, now, task.ID); err != nil {
		return nil, nil, err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE sessions
		SET status = $1, active_worker_id = $2, lease_epoch = $3, updated_at_ms = $4
		WHERE id = $5
	`, runtime.SessionStatusRunning, workerID, task.Lease.Epoch, now, task.SessionID); err != nil {
		return nil, nil, err
	}

	evs, err := queryEvents(ctx, tx, task.SessionID, 0)
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, nil, err
	}
	return &runtime.AcquiredTask{Task: task, Events: evs}, nil, nil
}

// deadLetterClaimableTask locks sessions -> tasks in canonical order and transitions an exhausted
// task to dead_lettered while appending a task-dead-lettered event and returning session to idle.
func (s *Store) deadLetterClaimableTask(ctx context.Context, taskID, sessionID string) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	var lastSeq int64
	err = tx.QueryRow(ctx, `SELECT last_seq FROM sessions WHERE id = $1 FOR UPDATE`, sessionID).Scan(&lastSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	now := s.nowMs()
	var (
		turnID      string
		status      string
		attempts    int
		maxAttempts int
		prevErr     string
	)
	err = tx.QueryRow(ctx, `
		SELECT turn_id, status, attempts, max_attempts, error
		FROM tasks
		WHERE id = $1
		  AND (status = $2 OR (status = $3 AND lease_expires_at_ms <= $4))
		FOR UPDATE
	`, taskID, runtime.TaskStatusPending, runtime.TaskStatusLeased, now).Scan(
		&turnID, &status, &attempts, &maxAttempts, &prevErr,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	maxAtt := effectiveMaxAttempts(maxAttempts)
	if attempts < maxAtt {
		return false, nil
	}

	reason := prevErr
	if status == runtime.TaskStatusLeased {
		reason = "worker lease expired"
	}
	if err := writeDeadLetterTx(ctx, tx, taskID, sessionID, turnID, lastSeq, attempts, maxAtt, now, reason); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) RenewLease(ctx context.Context, taskID, leaseID string, epoch int64, leaseTTL time.Duration) (runtime.Lease, error) {
	now := s.nowMs()
	expiresAt := now + leaseTTL.Milliseconds()
	var cancelRequestedAtMs int64
	err := s.pool.QueryRow(ctx, `
		UPDATE tasks
		SET lease_expires_at_ms = $1, updated_at_ms = $2
		WHERE id = $3 AND status = $4 AND lease_id = $5 AND lease_epoch = $6
		RETURNING cancel_requested_at_ms
	`, expiresAt, now, taskID, runtime.TaskStatusLeased, leaseID, epoch).Scan(&cancelRequestedAtMs)
	if err == nil {
		return runtime.Lease{
			LeaseID:         leaseID,
			Epoch:           epoch,
			ExpiresAtMs:     expiresAt,
			CancelRequested: cancelRequestedAtMs > 0,
		}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return runtime.Lease{}, err
	}

	var existingExpiresAt int64
	err = s.pool.QueryRow(ctx, `
		SELECT lease_expires_at_ms FROM tasks
		WHERE id = $1 AND status = $2 AND lease_id = $3 AND lease_epoch = $4
	`, taskID, runtime.TaskStatusCancelled, leaseID, epoch).Scan(&existingExpiresAt)
	if err == nil {
		return runtime.Lease{
			LeaseID:         leaseID,
			Epoch:           epoch,
			ExpiresAtMs:     existingExpiresAt,
			CancelRequested: true,
		}, nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return runtime.Lease{}, runtime.ErrStaleEpoch
	}
	return runtime.Lease{}, err
}

// AppendEvents enforces Write-Ahead monotonic seq + lease/epoch fencing inside one ACID transaction.
func (s *Store) AppendEvents(ctx context.Context, sessionID, leaseID string, epoch int64, events []runtime.Event) (int64, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	var lastSeq int64
	err = tx.QueryRow(ctx, `SELECT last_seq FROM sessions WHERE id = $1 FOR UPDATE`, sessionID).Scan(&lastSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, runtime.ErrNotFound
	}
	if err != nil {
		return 0, err
	}

	now := s.nowMs()
	var (
		activeLeaseID string
		activeEpoch   int64
		expiresAtMs   int64
	)
	err = tx.QueryRow(ctx, `
		SELECT lease_id, lease_epoch, lease_expires_at_ms
		FROM tasks
		WHERE session_id = $1 AND status = $2
		FOR UPDATE
	`, sessionID, runtime.TaskStatusLeased).Scan(&activeLeaseID, &activeEpoch, &expiresAtMs)
	if errors.Is(err, pgx.ErrNoRows) || activeLeaseID != leaseID || activeEpoch != epoch || expiresAtMs <= now {
		var cancelledMatch bool
		if qErr := tx.QueryRow(ctx, `
			SELECT EXISTS(
				SELECT 1 FROM tasks
				WHERE session_id = $1 AND status = $2 AND lease_id = $3 AND lease_epoch = $4
			)
		`, sessionID, runtime.TaskStatusCancelled, leaseID, epoch).Scan(&cancelledMatch); qErr == nil && cancelledMatch {
			return 0, runtime.ErrTaskCancelled
		}
		return 0, runtime.ErrStaleEpoch
	}
	if err != nil {
		return 0, err
	}

	nextSeq := lastSeq
	for _, ev := range events {
		nextSeq++
		if ev.Seq != 0 && ev.Seq != nextSeq {
			return 0, runtime.ErrSeqConflict
		}
		if ev.ID == "" {
			ev.ID = uuid.NewString()
		}
		if ev.TsMs == 0 {
			ev.TsMs = now
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO events (id, session_id, seq, turn_id, type, payload, ts_ms)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
		`, ev.ID, sessionID, nextSeq, ev.TurnID, ev.Type, ev.Payload, ev.TsMs); err != nil {
			return 0, err
		}
	}

	if _, err := tx.Exec(ctx, `
		UPDATE sessions SET last_seq = $1, updated_at_ms = $2 WHERE id = $3
	`, nextSeq, now, sessionID); err != nil {
		return 0, err
	}
	if err := notifyEvents(ctx, tx, sessionID, nextSeq); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return nextSeq, nil
}

func (s *Store) CompleteTask(ctx context.Context, taskID, leaseID string, epoch int64) error {
	return s.finishTask(ctx, taskID, leaseID, epoch, runtime.TaskStatusCompleted, runtime.SessionStatusIdle, "")
}

func (s *Store) SuspendTask(ctx context.Context, taskID, leaseID string, epoch int64, reason string) error {
	return s.finishTask(ctx, taskID, leaseID, epoch, runtime.TaskStatusSuspended, runtime.SessionStatusWaitingApproval, reason)
}

func (s *Store) FailTask(ctx context.Context, taskID, leaseID string, epoch int64, errMsg string, retryable bool) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var (
		sessionID string
		lastSeq   int64
	)
	err = tx.QueryRow(ctx, `
		SELECT id, last_seq FROM sessions
		WHERE id = (SELECT session_id FROM tasks WHERE id = $1)
		FOR UPDATE
	`, taskID).Scan(&sessionID, &lastSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return runtime.ErrStaleEpoch
	}
	if err != nil {
		return err
	}

	var (
		turnID      string
		status      string
		attempts    int
		maxAttempts int
	)
	err = tx.QueryRow(ctx, `
		SELECT turn_id, status, attempts, max_attempts
		FROM tasks
		WHERE id = $1 AND lease_id = $2 AND lease_epoch = $3
		FOR UPDATE
	`, taskID, leaseID, epoch).Scan(&turnID, &status, &attempts, &maxAttempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return runtime.ErrStaleEpoch
	}
	if err != nil {
		return err
	}
	if status == runtime.TaskStatusCancelled {
		return runtime.ErrTaskCancelled
	}
	if status != runtime.TaskStatusLeased {
		return runtime.ErrStaleEpoch
	}

	now := s.nowMs()
	if retryable {
		maxAtt := effectiveMaxAttempts(maxAttempts)
		if attempts >= maxAtt {
			if err := writeDeadLetterTx(ctx, tx, taskID, sessionID, turnID, lastSeq, attempts, maxAtt, now, errMsg); err != nil {
				return err
			}
			if err := tx.Commit(ctx); err != nil {
				return err
			}
			s.notifySessionUpdated(sessionID)
			return nil
		}
		if _, err := tx.Exec(ctx, `
			UPDATE tasks
			SET status = $1, worker_id = '', lease_id = '', lease_expires_at_ms = 0,
			    error = $2, last_error_at_ms = $3, updated_at_ms = $3
			WHERE id = $4
		`, runtime.TaskStatusPending, errMsg, now, taskID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE sessions SET active_worker_id = '', updated_at_ms = $1 WHERE id = $2
		`, now, sessionID); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE tasks
		SET status = $1, error = $2, last_error_at_ms = $3, updated_at_ms = $3
		WHERE id = $4
	`, runtime.TaskStatusFailed, errMsg, now, taskID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE sessions SET status = $1, active_worker_id = '', updated_at_ms = $2 WHERE id = $3
	`, runtime.SessionStatusIdle, now, sessionID); err != nil {
		return err
	}
	if err := notifyEvents(ctx, tx, sessionID, lastSeq); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func writeDeadLetterTx(
	ctx context.Context,
	tx pgx.Tx,
	taskID, sessionID, turnID string,
	lastSeq int64,
	attempts, maxAtt int,
	now int64,
	reason string,
) error {
	if reason == "" {
		reason = "max attempts exceeded"
	}
	errMsg := fmt.Sprintf("task dead-lettered after %d/%d attempts: %s", attempts, maxAtt, reason)

	if _, err := tx.Exec(ctx, `
		UPDATE tasks
		SET status = $1, worker_id = '', lease_id = '', lease_expires_at_ms = 0,
		    last_error_at_ms = $2, error = $3, updated_at_ms = $2
		WHERE id = $4
	`, runtime.TaskStatusDeadLettered, now, errMsg, taskID); err != nil {
		return err
	}

	payload, err := json.Marshal(runtime.TaskDeadLetteredPayload{
		TaskID:      taskID,
		Attempts:    attempts,
		MaxAttempts: maxAtt,
		Error:       errMsg,
	})
	if err != nil {
		return err
	}
	seq := lastSeq + 1
	if _, err := tx.Exec(ctx, `
		INSERT INTO events (id, session_id, seq, turn_id, type, payload, ts_ms)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`, uuid.NewString(), sessionID, seq, turnID, runtime.EventTypeTaskDeadLettered, payload, now); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE sessions SET status = $1, active_worker_id = '', last_seq = $2, updated_at_ms = $3
		WHERE id = $4
	`, runtime.SessionStatusIdle, seq, now, sessionID); err != nil {
		return err
	}
	return notifyEvents(ctx, tx, sessionID, seq)
}

func (s *Store) finishTask(ctx context.Context, taskID, leaseID string, epoch int64, taskStatus, sessionStatus, note string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	now := s.nowMs()
	var sessionID string
	err = tx.QueryRow(ctx, `
		UPDATE tasks
		SET status = $1, error = $2, updated_at_ms = $3
		WHERE id = $4 AND status = $5 AND lease_id = $6 AND lease_epoch = $7
		RETURNING session_id
	`, taskStatus, note, now, taskID, runtime.TaskStatusLeased, leaseID, epoch).Scan(&sessionID)
	if errors.Is(err, pgx.ErrNoRows) {
		var status string
		if qErr := tx.QueryRow(ctx, `
			SELECT status FROM tasks WHERE id = $1 AND lease_id = $2 AND lease_epoch = $3
		`, taskID, leaseID, epoch).Scan(&status); qErr == nil && status == runtime.TaskStatusCancelled {
			return runtime.ErrTaskCancelled
		}
		return runtime.ErrStaleEpoch
	}
	if err != nil {
		return err
	}
	var lastSeq int64
	if err := tx.QueryRow(ctx, `
		UPDATE sessions SET status = $1, active_worker_id = '', updated_at_ms = $2
		WHERE id = $3
		RETURNING last_seq
	`, sessionStatus, now, sessionID).Scan(&lastSeq); err != nil {
		return err
	}
	if err := notifyEvents(ctx, tx, sessionID, lastSeq); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type eventQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func queryEvents(ctx context.Context, q eventQuerier, sessionID string, sinceSeq int64) ([]runtime.Event, error) {
	rows, err := q.Query(ctx, `
		SELECT id, seq, session_id, turn_id, type, payload, ts_ms
		FROM events
		WHERE session_id = $1 AND seq > $2
		ORDER BY seq ASC
	`, sessionID, sinceSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []runtime.Event
	for rows.Next() {
		var ev runtime.Event
		if err := rows.Scan(&ev.ID, &ev.Seq, &ev.SessionID, &ev.TurnID, &ev.Type, &ev.Payload, &ev.TsMs); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

func notifyEvents(ctx context.Context, tx pgx.Tx, sessionID string, lastSeq int64) error {
	payload := fmt.Sprintf(`{"sessionId":%q,"lastSeq":%d}`, sessionID, lastSeq)
	_, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, NotifyChannel, payload)
	return err
}
