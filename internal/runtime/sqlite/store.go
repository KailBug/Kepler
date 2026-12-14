package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/KailBug/Kepler/internal/runtime"
	"github.com/KailBug/Kepler/internal/telemetry"
	"github.com/KailBug/Kepler/migrations"
	"github.com/google/uuid"
)

// Store implements runtime.Store backed by embedded SQLite with full ACID
// transactions, monotonic event sequencing, and lease/epoch fencing parity with PostgreSQL.
type Store struct {
	db               *sql.DB
	now              func() time.Time
	maxAttempts      int
	mu               sync.RWMutex
	onSessionUpdated func(sessionID string)
}

var _ runtime.Store = (*Store)(nil)

func New(db *sql.DB) *Store {
	return &Store{
		db:          db,
		now:         time.Now,
		maxAttempts: runtime.DefaultMaxTaskAttempts,
	}
}

// WithClock overrides the clock (useful in tests for lease expiration).
func (s *Store) WithClock(fn func() time.Time) *Store {
	if fn != nil {
		s.now = fn
	}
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

// Migrate applies the embedded SQLite runtime schema idempotently via schema_migrations.
func (s *Store) Migrate(ctx context.Context) error {
	return migrations.ApplySQLite(ctx, s.db, []migrations.Migration{
		{Version: "sqlite_001_runtime", SQL: migrations.SQLiteRuntimeSQL},
	})
}

func (s *Store) RegisterWorker(ctx context.Context, reg runtime.WorkerRegistration) error {
	caps, err := json.Marshal(reg.Capabilities)
	if err != nil {
		return err
	}
	if len(caps) == 0 || string(caps) == "null" {
		caps = []byte("[]")
	}
	now := s.nowMs()
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO workers (id, runtime, version, capabilities, active_tasks, last_heartbeat_ms, created_at_ms)
		VALUES (?, ?, ?, ?, 0, ?, ?)
		ON CONFLICT (id) DO UPDATE SET
			runtime = excluded.runtime,
			version = excluded.version,
			capabilities = excluded.capabilities,
			last_heartbeat_ms = excluded.last_heartbeat_ms
	`, reg.WorkerID, reg.Runtime, reg.Version, string(caps), now, now)
	return err
}

func (s *Store) HeartbeatWorker(ctx context.Context, workerID string, activeTasks int32) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE workers SET active_tasks = ?, last_heartbeat_ms = ? WHERE id = ?
	`, activeTasks, s.nowMs(), workerID)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return runtime.ErrNotFound
	}
	return nil
}

func (s *Store) ListWorkers(ctx context.Context) ([]runtime.WorkerInfo, error) {
	rows, err := s.db.QueryContext(ctx, `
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
			rawCaps string
		)
		if err := rows.Scan(&w.ID, &w.Runtime, &w.Version, &rawCaps, &w.ActiveTasks, &w.LastHeartbeatMs, &w.CreatedAtMs); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(rawCaps), &w.Capabilities)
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
	_, err := s.db.ExecContext(ctx, `
		INSERT OR IGNORE INTO sessions (
			id, agent_id, title, status, last_seq, active_worker_id, lease_epoch, last_trace_id, created_at_ms, updated_at_ms
		) VALUES (?, ?, '', ?, 0, '', 0, '', ?, ?)
	`, sess.ID, sess.AgentID, sess.Status, now, now)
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
		rows *sql.Rows
		err  error
	)
	if agentID != "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, agent_id, title, status, last_seq, active_worker_id, lease_epoch, last_trace_id, created_at_ms, updated_at_ms
			FROM sessions WHERE agent_id = ?
			ORDER BY updated_at_ms DESC, id DESC LIMIT ?
		`, agentID, limit)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, agent_id, title, status, last_seq, active_worker_id, lease_epoch, last_trace_id, created_at_ms, updated_at_ms
			FROM sessions
			ORDER BY updated_at_ms DESC, id DESC LIMIT ?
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
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return runtime.Session{}, nil, err
	}
	defer tx.Rollback()

	var sess runtime.Session
	err = tx.QueryRowContext(ctx, `
		SELECT id, agent_id, title, status, last_seq, active_worker_id, lease_epoch, last_trace_id, created_at_ms, updated_at_ms
		FROM sessions WHERE id = ?
	`, sessionID).Scan(
		&sess.ID, &sess.AgentID, &sess.Title, &sess.Status, &sess.LastSeq,
		&sess.ActiveWorkerID, &sess.LeaseEpoch, &sess.LastTraceID, &sess.CreatedAtMs, &sess.UpdatedAtMs,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return runtime.Session{}, nil, runtime.ErrNotFound
	}
	if err != nil {
		return runtime.Session{}, nil, err
	}
	evs, err := queryEvents(ctx, tx, sessionID, 0)
	if err != nil {
		return runtime.Session{}, nil, err
	}
	return sess, evs, nil
}

func (s *Store) GetTask(ctx context.Context, taskID string) (runtime.Task, error) {
	var task runtime.Task
	err := s.db.QueryRowContext(ctx, `
		SELECT id, session_id, turn_id, agent_id, status, worker_id,
		       lease_id, lease_epoch, lease_expires_at_ms,
		       attempts, max_attempts, last_error_at_ms, cancel_requested_at_ms,
		       traceparent, error, created_at_ms, updated_at_ms
		FROM tasks WHERE id = ?
	`, taskID).Scan(
		&task.ID, &task.SessionID, &task.TurnID, &task.AgentID, &task.Status, &task.WorkerID,
		&task.Lease.LeaseID, &task.Lease.Epoch, &task.Lease.ExpiresAtMs,
		&task.Attempts, &task.MaxAttempts, &task.LastErrorAtMs, &task.CancelRequestedAtMs,
		&task.Traceparent, &task.Error, &task.CreatedAtMs, &task.UpdatedAtMs,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return runtime.Task{}, runtime.ErrNotFound
	}
	if err != nil {
		return runtime.Task{}, err
	}
	task.Lease.CancelRequested = task.CancelRequestedAtMs > 0
	return task, nil
}

func (s *Store) ListEvents(ctx context.Context, sessionID string, sinceSeq int64) ([]runtime.Event, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var one int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM sessions WHERE id = ?`, sessionID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, runtime.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return queryEvents(ctx, tx, sessionID, sinceSeq)
}

func (s *Store) SubmitUserMessage(ctx context.Context, sessionID, text string) (string, runtime.Event, runtime.Task, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", runtime.Event{}, runtime.Task{}, err
	}
	defer tx.Rollback()

	var (
		agentID string
		title   string
		status  string
		lastSeq int64
	)
	err = tx.QueryRowContext(ctx, `
		SELECT agent_id, title, status, last_seq FROM sessions WHERE id = ?
	`, sessionID).Scan(&agentID, &title, &status, &lastSeq)
	if errors.Is(err, sql.ErrNoRows) {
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
	evID := uuid.NewString()
	taskID := uuid.NewString()
	payload, _ := json.Marshal(map[string]string{"text": text})
	ev := runtime.Event{
		ID:        evID,
		Seq:       lastSeq + 1,
		SessionID: sessionID,
		TurnID:    turnID,
		Type:      "user",
		Payload:   payload,
		TsMs:      now,
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO events (id, session_id, seq, turn_id, type, payload, ts_ms)
		VALUES (?, ?, ?, ?, ?, ?, ?)
	`, ev.ID, ev.SessionID, ev.Seq, ev.TurnID, ev.Type, string(ev.Payload), ev.TsMs); err != nil {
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
	if _, err := tx.ExecContext(ctx, `
		UPDATE sessions
		SET title = ?, status = ?, last_seq = ?,
		    last_trace_id = CASE WHEN ? <> '' THEN ? ELSE last_trace_id END,
		    updated_at_ms = ?
		WHERE id = ?
	`, title, runtime.SessionStatusRunning, ev.Seq, traceID, traceID, now, sessionID); err != nil {
		return "", runtime.Event{}, runtime.Task{}, err
	}

	task := runtime.Task{
		ID:          taskID,
		SessionID:   sessionID,
		TurnID:      turnID,
		AgentID:     agentID,
		Status:      runtime.TaskStatusPending,
		MaxAttempts: s.maxAttempts,
		Traceparent: traceparent,
		CreatedAtMs: now,
		UpdatedAtMs: now,
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO tasks (id, session_id, turn_id, agent_id, status, max_attempts, traceparent, created_at_ms, updated_at_ms)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, task.ID, task.SessionID, task.TurnID, task.AgentID, task.Status, task.MaxAttempts, task.Traceparent, now, now); err != nil {
		return "", runtime.Event{}, runtime.Task{}, err
	}

	if err := tx.Commit(); err != nil {
		return "", runtime.Event{}, runtime.Task{}, err
	}
	return turnID, ev, task, nil
}

func (s *Store) ResolveApproval(ctx context.Context, sessionID, toolCallID string, approved bool, reason string) (runtime.Event, runtime.Task, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return runtime.Event{}, runtime.Task{}, err
	}
	defer tx.Rollback()

	var (
		agentID string
		status  string
		lastSeq int64
	)
	err = tx.QueryRowContext(ctx, `
		SELECT agent_id, status, last_seq FROM sessions WHERE id = ?
	`, sessionID).Scan(&agentID, &status, &lastSeq)
	if errors.Is(err, sql.ErrNoRows) {
		return runtime.Event{}, runtime.Task{}, runtime.ErrNotFound
	}
	if err != nil {
		return runtime.Event{}, runtime.Task{}, err
	}
	if status != runtime.SessionStatusWaitingApproval {
		return runtime.Event{}, runtime.Task{}, runtime.ErrNotWaitingReview
	}

	var turnID string
	err = tx.QueryRowContext(ctx, `
		SELECT turn_id FROM events WHERE session_id = ? ORDER BY seq DESC LIMIT 1
	`, sessionID).Scan(&turnID)
	if errors.Is(err, sql.ErrNoRows) {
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
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO events (id, session_id, seq, turn_id, type, payload, ts_ms)
		VALUES (?, ?, ?, ?, ?, ?, ?)
	`, ev.ID, ev.SessionID, ev.Seq, ev.TurnID, ev.Type, string(ev.Payload), ev.TsMs); err != nil {
		return runtime.Event{}, runtime.Task{}, err
	}

	traceparent := telemetry.InjectTraceparent(ctx)
	traceID := telemetry.TraceIDFromTraceparent(traceparent)
	if _, err := tx.ExecContext(ctx, `
		UPDATE sessions
		SET status = ?, last_seq = ?,
		    last_trace_id = CASE WHEN ? <> '' THEN ? ELSE last_trace_id END,
		    updated_at_ms = ?
		WHERE id = ?
	`, runtime.SessionStatusRunning, ev.Seq, traceID, traceID, now, sessionID); err != nil {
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
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO tasks (id, session_id, turn_id, agent_id, status, max_attempts, traceparent, created_at_ms, updated_at_ms)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, task.ID, task.SessionID, task.TurnID, task.AgentID, task.Status, task.MaxAttempts, task.Traceparent, now, now); err != nil {
		return runtime.Event{}, runtime.Task{}, err
	}

	if err := tx.Commit(); err != nil {
		return runtime.Event{}, runtime.Task{}, err
	}
	return ev, task, nil
}

func (s *Store) ResumeSession(ctx context.Context, sessionID string) (runtime.Task, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return runtime.Task{}, err
	}
	defer tx.Rollback()

	var (
		agentID string
		status  string
	)
	err = tx.QueryRowContext(ctx, `
		SELECT agent_id, status FROM sessions WHERE id = ?
	`, sessionID).Scan(&agentID, &status)
	if errors.Is(err, sql.ErrNoRows) {
		return runtime.Task{}, runtime.ErrNotFound
	}
	if err != nil {
		return runtime.Task{}, err
	}
	if status != runtime.SessionStatusIdle {
		return runtime.Task{}, runtime.ErrSessionBusy
	}

	var turnID string
	err = tx.QueryRowContext(ctx, `
		SELECT turn_id FROM events WHERE session_id = ? ORDER BY seq DESC LIMIT 1
	`, sessionID).Scan(&turnID)
	if errors.Is(err, sql.ErrNoRows) {
		turnID = uuid.NewString()
	} else if err != nil {
		return runtime.Task{}, err
	}

	now := s.nowMs()
	if _, err := tx.ExecContext(ctx, `
		UPDATE sessions SET status = ?, updated_at_ms = ? WHERE id = ?
	`, runtime.SessionStatusRunning, now, sessionID); err != nil {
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
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO tasks (id, session_id, turn_id, agent_id, status, max_attempts, created_at_ms, updated_at_ms)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
	`, task.ID, task.SessionID, task.TurnID, task.AgentID, task.Status, task.MaxAttempts, now, now); err != nil {
		return runtime.Task{}, err
	}
	if err := tx.Commit(); err != nil {
		return runtime.Task{}, err
	}
	return task, nil
}

func (s *Store) CancelSession(ctx context.Context, sessionID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var (
		prevStatus string
		lastSeq    int64
	)
	err = tx.QueryRowContext(ctx, `
		SELECT status, last_seq FROM sessions WHERE id = ?
	`, sessionID).Scan(&prevStatus, &lastSeq)
	if errors.Is(err, sql.ErrNoRows) {
		return runtime.ErrNotFound
	}
	if err != nil {
		return err
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT turn_id FROM tasks
		WHERE session_id = ? AND status IN (?, ?)
		ORDER BY created_at_ms ASC
	`, sessionID, runtime.TaskStatusPending, runtime.TaskStatusLeased)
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

	now := s.nowMs()
	if cancelledCount > 0 {
		if _, err := tx.ExecContext(ctx, `
			UPDATE tasks SET status = ?, cancel_requested_at_ms = ?, updated_at_ms = ?
			WHERE session_id = ? AND status IN (?, ?)
		`, runtime.TaskStatusCancelled, now, now, sessionID, runtime.TaskStatusPending, runtime.TaskStatusLeased); err != nil {
			return err
		}
	}

	if cancelledCount > 0 || prevStatus != runtime.SessionStatusIdle {
		turnID := cancelledTurnID
		if turnID == "" {
			err = tx.QueryRowContext(ctx, `
				SELECT turn_id FROM events WHERE session_id = ? ORDER BY seq DESC LIMIT 1
			`, sessionID).Scan(&turnID)
			if errors.Is(err, sql.ErrNoRows) {
				turnID = uuid.NewString()
			} else if err != nil {
				return err
			}
		}
		seq, err := insertTurnCancelledEventTx(ctx, tx, sessionID, turnID, lastSeq, now)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE sessions SET status = ?, active_worker_id = '', last_seq = ?, updated_at_ms = ? WHERE id = ?
		`, runtime.SessionStatusIdle, seq, now, sessionID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) CancelTask(ctx context.Context, taskID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var (
		sessionID string
		turnID    string
		status    string
	)
	err = tx.QueryRowContext(ctx, `
		SELECT session_id, turn_id, status FROM tasks WHERE id = ?
	`, taskID).Scan(&sessionID, &turnID, &status)
	if errors.Is(err, sql.ErrNoRows) {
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

	var lastSeq int64
	err = tx.QueryRowContext(ctx, `
		SELECT last_seq FROM sessions WHERE id = ?
	`, sessionID).Scan(&lastSeq)
	if errors.Is(err, sql.ErrNoRows) {
		return runtime.ErrNotFound
	}
	if err != nil {
		return err
	}

	now := s.nowMs()
	if _, err := tx.ExecContext(ctx, `
		UPDATE tasks SET status = ?, cancel_requested_at_ms = ?, updated_at_ms = ? WHERE id = ?
	`, runtime.TaskStatusCancelled, now, now, taskID); err != nil {
		return err
	}
	seq, err := insertTurnCancelledEventTx(ctx, tx, sessionID, turnID, lastSeq, now)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE sessions
		SET status = CASE WHEN status = ? THEN ? ELSE status END,
		    active_worker_id = CASE WHEN status = ? THEN '' ELSE active_worker_id END,
		    last_seq = ?,
		    updated_at_ms = ?
		WHERE id = ?
	`, runtime.SessionStatusRunning, runtime.SessionStatusIdle, runtime.SessionStatusRunning, seq, now, sessionID); err != nil {
		return err
	}
	return tx.Commit()
}

func insertTurnCancelledEventTx(ctx context.Context, tx *sql.Tx, sessionID, turnID string, lastSeq, now int64) (int64, error) {
	payload, err := json.Marshal(map[string]string{
		"status": "cancelled",
		"error":  "cancelled by user",
	})
	if err != nil {
		return 0, err
	}
	seq := lastSeq + 1
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO events (id, session_id, seq, turn_id, type, payload, ts_ms)
		VALUES (?, ?, ?, ?, 'turn-ended', ?, ?)
	`, uuid.NewString(), sessionID, seq, turnID, string(payload), now); err != nil {
		return 0, err
	}
	return seq, nil
}

func (s *Store) ListCancelledTasks(ctx context.Context, workerID string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id FROM tasks
		WHERE worker_id = ? AND status = ? AND lease_expires_at_ms > ?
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

// AcquireTask claims one pending or lease-expired task atomically.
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
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()

	now := s.nowMs()
	var task runtime.Task
	err = tx.QueryRowContext(ctx, `
		SELECT id, session_id, turn_id, agent_id, status, lease_epoch,
		       attempts, max_attempts, last_error_at_ms, cancel_requested_at_ms,
		       traceparent, error, created_at_ms
		FROM tasks
		WHERE status = ?
		   OR (status = ? AND lease_expires_at_ms <= ?)
		ORDER BY created_at_ms ASC
		LIMIT 1
	`, runtime.TaskStatusPending, runtime.TaskStatusLeased, now).Scan(
		&task.ID, &task.SessionID, &task.TurnID, &task.AgentID, &task.Status, &task.Lease.Epoch,
		&task.Attempts, &task.MaxAttempts, &task.LastErrorAtMs, &task.CancelRequestedAtMs,
		&task.Traceparent, &task.Error, &task.CreatedAtMs,
	)
	if errors.Is(err, sql.ErrNoRows) {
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

	if _, err := tx.ExecContext(ctx, `
		UPDATE tasks
		SET status = ?, worker_id = ?, lease_id = ?, lease_epoch = ?, lease_expires_at_ms = ?,
		    attempts = ?, last_error_at_ms = ?, error = ?, updated_at_ms = ?
		WHERE id = ?
	`, task.Status, task.WorkerID, task.Lease.LeaseID, task.Lease.Epoch, task.Lease.ExpiresAtMs,
		task.Attempts, task.LastErrorAtMs, task.Error, now, task.ID); err != nil {
		return nil, nil, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE sessions
		SET status = ?, active_worker_id = ?, lease_epoch = ?, updated_at_ms = ?
		WHERE id = ?
	`, runtime.SessionStatusRunning, workerID, task.Lease.Epoch, now, task.SessionID); err != nil {
		return nil, nil, err
	}

	evs, err := queryEvents(ctx, tx, task.SessionID, 0)
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, err
	}
	return &runtime.AcquiredTask{Task: task, Events: evs}, nil, nil
}

func (s *Store) deadLetterClaimableTask(ctx context.Context, taskID, sessionID string) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var lastSeq int64
	err = tx.QueryRowContext(ctx, `SELECT last_seq FROM sessions WHERE id = ?`, sessionID).Scan(&lastSeq)
	if errors.Is(err, sql.ErrNoRows) {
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
	err = tx.QueryRowContext(ctx, `
		SELECT turn_id, status, attempts, max_attempts, error
		FROM tasks
		WHERE id = ?
		  AND (status = ? OR (status = ? AND lease_expires_at_ms <= ?))
	`, taskID, runtime.TaskStatusPending, runtime.TaskStatusLeased, now).Scan(
		&turnID, &status, &attempts, &maxAttempts, &prevErr,
	)
	if errors.Is(err, sql.ErrNoRows) {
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
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) RenewLease(ctx context.Context, taskID, leaseID string, epoch int64, leaseTTL time.Duration) (runtime.Lease, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return runtime.Lease{}, err
	}
	defer tx.Rollback()

	var (
		status              string
		existingExpiresAt   int64
		cancelRequestedAtMs int64
	)
	err = tx.QueryRowContext(ctx, `
		SELECT status, lease_expires_at_ms, cancel_requested_at_ms
		FROM tasks
		WHERE id = ? AND lease_id = ? AND lease_epoch = ?
	`, taskID, leaseID, epoch).Scan(&status, &existingExpiresAt, &cancelRequestedAtMs)
	if errors.Is(err, sql.ErrNoRows) {
		return runtime.Lease{}, runtime.ErrStaleEpoch
	}
	if err != nil {
		return runtime.Lease{}, err
	}

	if status == runtime.TaskStatusLeased {
		now := s.nowMs()
		expiresAt := now + leaseTTL.Milliseconds()
		if _, err := tx.ExecContext(ctx, `
			UPDATE tasks SET lease_expires_at_ms = ?, updated_at_ms = ?
			WHERE id = ? AND status = ? AND lease_id = ? AND lease_epoch = ?
		`, expiresAt, now, taskID, runtime.TaskStatusLeased, leaseID, epoch); err != nil {
			return runtime.Lease{}, err
		}
		if err := tx.Commit(); err != nil {
			return runtime.Lease{}, err
		}
		return runtime.Lease{
			LeaseID:         leaseID,
			Epoch:           epoch,
			ExpiresAtMs:     expiresAt,
			CancelRequested: cancelRequestedAtMs > 0,
		}, nil
	}

	if status == runtime.TaskStatusCancelled {
		return runtime.Lease{
			LeaseID:         leaseID,
			Epoch:           epoch,
			ExpiresAtMs:     existingExpiresAt,
			CancelRequested: true,
		}, nil
	}
	return runtime.Lease{}, runtime.ErrStaleEpoch
}

func (s *Store) AppendEvents(ctx context.Context, sessionID, leaseID string, epoch int64, events []runtime.Event) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	var lastSeq int64
	err = tx.QueryRowContext(ctx, `SELECT last_seq FROM sessions WHERE id = ?`, sessionID).Scan(&lastSeq)
	if errors.Is(err, sql.ErrNoRows) {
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
	err = tx.QueryRowContext(ctx, `
		SELECT lease_id, lease_epoch, lease_expires_at_ms
		FROM tasks
		WHERE session_id = ? AND status = ?
	`, sessionID, runtime.TaskStatusLeased).Scan(&activeLeaseID, &activeEpoch, &expiresAtMs)
	if errors.Is(err, sql.ErrNoRows) || activeLeaseID != leaseID || activeEpoch != epoch || expiresAtMs <= now {
		var one int
		if qErr := tx.QueryRowContext(ctx, `
			SELECT 1 FROM tasks
			WHERE session_id = ? AND status = ? AND lease_id = ? AND lease_epoch = ?
			LIMIT 1
		`, sessionID, runtime.TaskStatusCancelled, leaseID, epoch).Scan(&one); qErr == nil {
			return 0, runtime.ErrTaskCancelled
		}
		return 0, runtime.ErrStaleEpoch
	}
	if err != nil {
		return 0, err
	}

	nextSeq := lastSeq
	inserted := 0
	for _, ev := range events {
		if ev.ID != "" && ev.Seq > 0 && ev.Seq <= lastSeq {
			var existingSeq int64
			qErr := tx.QueryRowContext(ctx, `
				SELECT seq FROM events WHERE id = ? AND session_id = ?
			`, ev.ID, sessionID).Scan(&existingSeq)
			if qErr == nil && existingSeq == ev.Seq {
				continue
			}
			if qErr != nil && !errors.Is(qErr, sql.ErrNoRows) {
				return 0, qErr
			}
			return 0, runtime.ErrSeqConflict
		}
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
		payload := string(ev.Payload)
		if payload == "" {
			payload = "{}"
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO events (id, session_id, seq, turn_id, type, payload, ts_ms)
			VALUES (?, ?, ?, ?, ?, ?, ?)
		`, ev.ID, sessionID, nextSeq, ev.TurnID, ev.Type, payload, ev.TsMs); err != nil {
			return 0, err
		}
		inserted++
	}

	if inserted == 0 {
		return lastSeq, nil
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE sessions SET last_seq = ?, updated_at_ms = ? WHERE id = ?
	`, nextSeq, now, sessionID); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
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
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var (
		sessionID   string
		turnID      string
		status      string
		attempts    int
		maxAttempts int
	)
	err = tx.QueryRowContext(ctx, `
		SELECT session_id, turn_id, status, attempts, max_attempts
		FROM tasks
		WHERE id = ? AND lease_id = ? AND lease_epoch = ?
	`, taskID, leaseID, epoch).Scan(&sessionID, &turnID, &status, &attempts, &maxAttempts)
	if errors.Is(err, sql.ErrNoRows) {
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

	var lastSeq int64
	if err := tx.QueryRowContext(ctx, `SELECT last_seq FROM sessions WHERE id = ?`, sessionID).Scan(&lastSeq); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return runtime.ErrStaleEpoch
		}
		return err
	}

	now := s.nowMs()
	if retryable {
		maxAtt := effectiveMaxAttempts(maxAttempts)
		if attempts >= maxAtt {
			if err := writeDeadLetterTx(ctx, tx, taskID, sessionID, turnID, lastSeq, attempts, maxAtt, now, errMsg); err != nil {
				return err
			}
			if err := tx.Commit(); err != nil {
				return err
			}
			s.notifySessionUpdated(sessionID)
			return nil
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE tasks
			SET status = ?, worker_id = '', lease_id = '', lease_expires_at_ms = 0,
			    error = ?, last_error_at_ms = ?, updated_at_ms = ?
			WHERE id = ?
		`, runtime.TaskStatusPending, errMsg, now, now, taskID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE sessions SET active_worker_id = '', updated_at_ms = ? WHERE id = ?
		`, now, sessionID); err != nil {
			return err
		}
		return tx.Commit()
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE tasks
		SET status = ?, error = ?, last_error_at_ms = ?, updated_at_ms = ?
		WHERE id = ?
	`, runtime.TaskStatusFailed, errMsg, now, now, taskID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE sessions SET status = ?, active_worker_id = '', updated_at_ms = ? WHERE id = ?
	`, runtime.SessionStatusIdle, now, sessionID); err != nil {
		return err
	}
	return tx.Commit()
}

func writeDeadLetterTx(
	ctx context.Context,
	tx *sql.Tx,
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

	if _, err := tx.ExecContext(ctx, `
		UPDATE tasks
		SET status = ?, worker_id = '', lease_id = '', lease_expires_at_ms = 0,
		    last_error_at_ms = ?, error = ?, updated_at_ms = ?
		WHERE id = ?
	`, runtime.TaskStatusDeadLettered, now, errMsg, now, taskID); err != nil {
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
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO events (id, session_id, seq, turn_id, type, payload, ts_ms)
		VALUES (?, ?, ?, ?, ?, ?, ?)
	`, uuid.NewString(), sessionID, seq, turnID, runtime.EventTypeTaskDeadLettered, string(payload), now); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
		UPDATE sessions SET status = ?, active_worker_id = '', last_seq = ?, updated_at_ms = ?
		WHERE id = ?
	`, runtime.SessionStatusIdle, seq, now, sessionID)
	return err
}

func (s *Store) finishTask(ctx context.Context, taskID, leaseID string, epoch int64, taskStatus, sessionStatus, note string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var (
		sessionID string
		status    string
	)
	err = tx.QueryRowContext(ctx, `
		SELECT session_id, status FROM tasks
		WHERE id = ? AND lease_id = ? AND lease_epoch = ?
	`, taskID, leaseID, epoch).Scan(&sessionID, &status)
	if errors.Is(err, sql.ErrNoRows) {
		return runtime.ErrStaleEpoch
	}
	if err != nil {
		return err
	}
	if status == taskStatus {
		return nil
	}
	if status == runtime.TaskStatusCancelled {
		return runtime.ErrTaskCancelled
	}
	if status != runtime.TaskStatusLeased {
		return runtime.ErrStaleEpoch
	}

	now := s.nowMs()
	if _, err := tx.ExecContext(ctx, `
		UPDATE tasks SET status = ?, error = ?, updated_at_ms = ? WHERE id = ?
	`, taskStatus, note, now, taskID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE sessions SET status = ?, active_worker_id = '', updated_at_ms = ? WHERE id = ?
	`, sessionStatus, now, sessionID); err != nil {
		return err
	}
	return tx.Commit()
}

type eventQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func queryEvents(ctx context.Context, q eventQuerier, sessionID string, sinceSeq int64) ([]runtime.Event, error) {
	rows, err := q.QueryContext(ctx, `
		SELECT id, seq, session_id, turn_id, type, payload, ts_ms
		FROM events
		WHERE session_id = ? AND seq > ?
		ORDER BY seq ASC
	`, sessionID, sinceSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []runtime.Event
	for rows.Next() {
		var (
			ev      runtime.Event
			payload string
		)
		if err := rows.Scan(&ev.ID, &ev.Seq, &ev.SessionID, &ev.TurnID, &ev.Type, &payload, &ev.TsMs); err != nil {
			return nil, err
		}
		ev.Payload = json.RawMessage(payload)
		out = append(out, ev)
	}
	return out, rows.Err()
}
