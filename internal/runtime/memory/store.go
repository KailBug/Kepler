package memory

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/KailBug/Kepler/internal/runtime"
	"github.com/KailBug/Kepler/internal/telemetry"
	"github.com/google/uuid"
)

// Store is an in-memory implementation of runtime.Store for fast unit tests.
type Store struct {
	mu               sync.Mutex
	now              func() time.Time
	maxAttempts      int
	onSessionUpdated func(sessionID string)
	sessions         map[string]*runtime.Session
	events           map[string][]runtime.Event
	tasks            map[string]*runtime.Task
	taskSeq          []string
	workers          map[string]workerRecord
}

type workerRecord struct {
	reg         runtime.WorkerRegistration
	activeTasks int32
	heartbeatMs int64
	createdMs   int64
}

func New() *Store {
	return &Store{
		now:         time.Now,
		maxAttempts: runtime.DefaultMaxTaskAttempts,
		sessions:    make(map[string]*runtime.Session),
		events:      make(map[string][]runtime.Event),
		tasks:       make(map[string]*runtime.Task),
		workers:     make(map[string]workerRecord),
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

func effectiveMaxAttempts(n int) int {
	if n <= 0 {
		return runtime.DefaultMaxTaskAttempts
	}
	return n
}

func (s *Store) nowMs() int64 { return s.now().UnixMilli() }

func (s *Store) RegisterWorker(_ context.Context, reg runtime.WorkerRegistration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowMs()
	rec := s.workers[reg.WorkerID]
	if rec.createdMs == 0 {
		rec.createdMs = now
	}
	rec.reg = reg
	rec.heartbeatMs = now
	s.workers[reg.WorkerID] = rec
	return nil
}

func (s *Store) HeartbeatWorker(_ context.Context, workerID string, activeTasks int32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.workers[workerID]
	if !ok {
		return runtime.ErrNotFound
	}
	rec.activeTasks = activeTasks
	rec.heartbeatMs = s.nowMs()
	s.workers[workerID] = rec
	return nil
}

func (s *Store) ListWorkers(_ context.Context) ([]runtime.WorkerInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]runtime.WorkerInfo, 0, len(s.workers))
	for _, rec := range s.workers {
		out = append(out, runtime.WorkerInfo{
			ID:              rec.reg.WorkerID,
			Runtime:         rec.reg.Runtime,
			Version:         rec.reg.Version,
			Capabilities:    append([]string(nil), rec.reg.Capabilities...),
			ActiveTasks:     rec.activeTasks,
			LastHeartbeatMs: rec.heartbeatMs,
			CreatedAtMs:     rec.createdMs,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].LastHeartbeatMs == out[j].LastHeartbeatMs {
			return out[i].ID < out[j].ID
		}
		return out[i].LastHeartbeatMs > out[j].LastHeartbeatMs
	})
	return out, nil
}

func (s *Store) CreateSession(_ context.Context, agentID string) (runtime.Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowMs()
	sess := &runtime.Session{
		ID:          uuid.NewString(),
		AgentID:     agentID,
		Status:      runtime.SessionStatusIdle,
		CreatedAtMs: now,
		UpdatedAtMs: now,
	}
	s.sessions[sess.ID] = sess
	return *sess, nil
}

func (s *Store) ListSessions(_ context.Context, agentID string, limit int) ([]runtime.Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]runtime.Session, 0, len(s.sessions))
	for _, sess := range s.sessions {
		if agentID != "" && sess.AgentID != agentID {
			continue
		}
		out = append(out, *sess)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].UpdatedAtMs == out[j].UpdatedAtMs {
			return out[i].ID > out[j].ID
		}
		return out[i].UpdatedAtMs > out[j].UpdatedAtMs
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *Store) GetSession(_ context.Context, sessionID string) (runtime.Session, []runtime.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[sessionID]
	if !ok {
		return runtime.Session{}, nil, runtime.ErrNotFound
	}
	evs := append([]runtime.Event(nil), s.events[sessionID]...)
	return *sess, evs, nil
}

func (s *Store) GetTask(_ context.Context, taskID string) (runtime.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	task, ok := s.tasks[taskID]
	if !ok {
		return runtime.Task{}, runtime.ErrNotFound
	}
	return *task, nil
}

func (s *Store) ListEvents(_ context.Context, sessionID string, sinceSeq int64) ([]runtime.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sessions[sessionID]; !ok {
		return nil, runtime.ErrNotFound
	}
	var out []runtime.Event
	for _, ev := range s.events[sessionID] {
		if ev.Seq > sinceSeq {
			out = append(out, ev)
		}
	}
	return out, nil
}

func (s *Store) SubmitUserMessage(ctx context.Context, sessionID, text string) (string, runtime.Event, runtime.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[sessionID]
	if !ok {
		return "", runtime.Event{}, runtime.Task{}, runtime.ErrNotFound
	}
	if sess.Status != runtime.SessionStatusIdle {
		return "", runtime.Event{}, runtime.Task{}, runtime.ErrSessionBusy
	}

	now := s.nowMs()
	turnID := uuid.NewString()
	traceparent := telemetry.InjectTraceparent(ctx)
	if tid := telemetry.TraceIDFromTraceparent(traceparent); tid != "" {
		sess.LastTraceID = tid
	}
	payload, _ := json.Marshal(map[string]string{"text": text})
	sess.LastSeq++
	ev := runtime.Event{
		ID:        uuid.NewString(),
		Seq:       sess.LastSeq,
		SessionID: sessionID,
		TurnID:    turnID,
		Type:      "user",
		Payload:   payload,
		TsMs:      now,
	}
	s.events[sessionID] = append(s.events[sessionID], ev)

	if sess.Title == "" {
		runes := []rune(text)
		if len(runes) > 40 {
			runes = runes[:40]
		}
		sess.Title = string(runes)
	}
	sess.Status = runtime.SessionStatusRunning
	sess.UpdatedAtMs = now

	task := &runtime.Task{
		ID:          uuid.NewString(),
		SessionID:   sessionID,
		TurnID:      turnID,
		AgentID:     sess.AgentID,
		Status:      runtime.TaskStatusPending,
		MaxAttempts: s.maxAttempts,
		Traceparent: traceparent,
		CreatedAtMs: now,
		UpdatedAtMs: now,
	}
	s.tasks[task.ID] = task
	s.taskSeq = append(s.taskSeq, task.ID)
	return turnID, ev, *task, nil
}

func (s *Store) ResolveApproval(ctx context.Context, sessionID, toolCallID string, approved bool, reason string) (runtime.Event, runtime.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[sessionID]
	if !ok {
		return runtime.Event{}, runtime.Task{}, runtime.ErrNotFound
	}
	if sess.Status != runtime.SessionStatusWaitingApproval {
		return runtime.Event{}, runtime.Task{}, runtime.ErrNotWaitingReview
	}

	evs := s.events[sessionID]
	turnID := ""
	if len(evs) > 0 {
		turnID = evs[len(evs)-1].TurnID
	} else {
		turnID = uuid.NewString()
	}

	now := s.nowMs()
	traceparent := telemetry.InjectTraceparent(ctx)
	if tid := telemetry.TraceIDFromTraceparent(traceparent); tid != "" {
		sess.LastTraceID = tid
	}
	payload, _ := json.Marshal(map[string]any{
		"toolCallId": toolCallID,
		"approved":   approved,
		"reason":     reason,
	})
	sess.LastSeq++
	ev := runtime.Event{
		ID:        uuid.NewString(),
		Seq:       sess.LastSeq,
		SessionID: sessionID,
		TurnID:    turnID,
		Type:      "approval-resolved",
		Payload:   payload,
		TsMs:      now,
	}
	s.events[sessionID] = append(s.events[sessionID], ev)
	sess.Status = runtime.SessionStatusRunning
	sess.UpdatedAtMs = now

	task := &runtime.Task{
		ID:          uuid.NewString(),
		SessionID:   sessionID,
		TurnID:      turnID,
		AgentID:     sess.AgentID,
		Status:      runtime.TaskStatusPending,
		MaxAttempts: s.maxAttempts,
		Traceparent: traceparent,
		CreatedAtMs: now,
		UpdatedAtMs: now,
	}
	s.tasks[task.ID] = task
	s.taskSeq = append(s.taskSeq, task.ID)
	return ev, *task, nil
}

func (s *Store) ResumeSession(_ context.Context, sessionID string) (runtime.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[sessionID]
	if !ok {
		return runtime.Task{}, runtime.ErrNotFound
	}
	if sess.Status != runtime.SessionStatusIdle {
		return runtime.Task{}, runtime.ErrSessionBusy
	}
	evs := s.events[sessionID]
	turnID := uuid.NewString()
	if len(evs) > 0 {
		turnID = evs[len(evs)-1].TurnID
	}
	now := s.nowMs()
	sess.Status = runtime.SessionStatusRunning
	sess.UpdatedAtMs = now
	task := &runtime.Task{
		ID:          uuid.NewString(),
		SessionID:   sessionID,
		TurnID:      turnID,
		AgentID:     sess.AgentID,
		Status:      runtime.TaskStatusPending,
		MaxAttempts: s.maxAttempts,
		CreatedAtMs: now,
		UpdatedAtMs: now,
	}
	s.tasks[task.ID] = task
	s.taskSeq = append(s.taskSeq, task.ID)
	return *task, nil
}

func (s *Store) CancelSession(_ context.Context, sessionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[sessionID]
	if !ok {
		return runtime.ErrNotFound
	}
	now := s.nowMs()
	cancelledTurnID := ""
	cancelledAny := false
	for _, id := range s.taskSeq {
		task := s.tasks[id]
		if task.SessionID == sessionID && (task.Status == runtime.TaskStatusPending || task.Status == runtime.TaskStatusLeased) {
			task.Status = runtime.TaskStatusCancelled
			task.CancelRequestedAtMs = now
			task.Lease.CancelRequested = true
			task.UpdatedAtMs = now
			cancelledAny = true
			if cancelledTurnID == "" {
				cancelledTurnID = task.TurnID
			}
		}
	}
	if cancelledAny || sess.Status != runtime.SessionStatusIdle {
		turnID := cancelledTurnID
		if turnID == "" {
			if evs := s.events[sessionID]; len(evs) > 0 {
				turnID = evs[len(evs)-1].TurnID
			} else {
				turnID = uuid.NewString()
			}
		}
		s.appendTurnCancelledLocked(sess, turnID, now)
		sess.Status = runtime.SessionStatusIdle
		sess.ActiveWorkerID = ""
		sess.UpdatedAtMs = now
	}
	return nil
}

func (s *Store) CancelTask(_ context.Context, taskID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	task, ok := s.tasks[taskID]
	if !ok {
		return runtime.ErrNotFound
	}
	if task.Status == runtime.TaskStatusCancelled {
		return nil
	}
	if runtime.IsTerminalTaskStatus(task.Status) || task.Status == runtime.TaskStatusSuspended {
		return runtime.ErrTaskTerminal
	}
	now := s.nowMs()
	task.Status = runtime.TaskStatusCancelled
	task.CancelRequestedAtMs = now
	task.Lease.CancelRequested = true
	task.UpdatedAtMs = now
	if sess, ok := s.sessions[task.SessionID]; ok {
		s.appendTurnCancelledLocked(sess, task.TurnID, now)
		if sess.Status == runtime.SessionStatusRunning {
			sess.Status = runtime.SessionStatusIdle
			sess.ActiveWorkerID = ""
		}
		sess.UpdatedAtMs = now
	}
	return nil
}

func (s *Store) appendTurnCancelledLocked(sess *runtime.Session, turnID string, now int64) {
	payload, _ := json.Marshal(map[string]string{
		"status": "cancelled",
		"error":  "cancelled by user",
	})
	sess.LastSeq++
	s.events[sess.ID] = append(s.events[sess.ID], runtime.Event{
		ID:        uuid.NewString(),
		Seq:       sess.LastSeq,
		SessionID: sess.ID,
		TurnID:    turnID,
		Type:      "turn-ended",
		Payload:   payload,
		TsMs:      now,
	})
}

func (s *Store) ListCancelledTasks(_ context.Context, workerID string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowMs()
	var out []string
	for _, id := range s.taskSeq {
		task := s.tasks[id]
		if task.WorkerID == workerID && task.Status == runtime.TaskStatusCancelled && task.Lease.ExpiresAtMs > now {
			out = append(out, task.ID)
		}
	}
	return out, nil
}

func (s *Store) AcquireTask(_ context.Context, workerID string, leaseTTL time.Duration) (*runtime.AcquiredTask, error) {
	var (
		deadLetteredSessions []string
		notify               func(string)
	)
	defer func() {
		if notify != nil {
			for _, sid := range deadLetteredSessions {
				notify(sid)
			}
		}
	}()

	s.mu.Lock()
	defer s.mu.Unlock()
	notify = s.onSessionUpdated
	now := s.nowMs()
	for _, id := range s.taskSeq {
		task := s.tasks[id]
		expiredLease := task.Status == runtime.TaskStatusLeased && task.Lease.ExpiresAtMs <= now
		if task.Status != runtime.TaskStatusPending && !expiredLease {
			continue
		}

		maxAtt := effectiveMaxAttempts(task.MaxAttempts)
		if task.Attempts >= maxAtt {
			reason := task.Error
			if expiredLease {
				reason = "worker lease expired"
			}
			s.deadLetterTaskLocked(task, now, reason)
			deadLetteredSessions = append(deadLetteredSessions, task.SessionID)
			continue
		}

		if expiredLease {
			task.LastErrorAtMs = now
			if task.Error == "" {
				task.Error = "worker lease expired"
			}
		}
		task.Attempts++
		task.Status = runtime.TaskStatusLeased
		task.WorkerID = workerID
		task.Lease = runtime.Lease{
			LeaseID:         uuid.NewString(),
			Epoch:           task.Lease.Epoch + 1,
			ExpiresAtMs:     now + leaseTTL.Milliseconds(),
			CancelRequested: task.CancelRequestedAtMs > 0,
		}
		task.UpdatedAtMs = now

		if sess, ok := s.sessions[task.SessionID]; ok {
			sess.Status = runtime.SessionStatusRunning
			sess.ActiveWorkerID = workerID
			sess.LeaseEpoch = task.Lease.Epoch
			sess.UpdatedAtMs = now
		}
		evs := append([]runtime.Event(nil), s.events[task.SessionID]...)
		return &runtime.AcquiredTask{Task: *task, Events: evs}, nil
	}
	return nil, nil
}

func (s *Store) RenewLease(_ context.Context, taskID, leaseID string, epoch int64, leaseTTL time.Duration) (runtime.Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	task, ok := s.tasks[taskID]
	if !ok || task.Lease.LeaseID != leaseID || task.Lease.Epoch != epoch {
		return runtime.Lease{}, runtime.ErrStaleEpoch
	}
	if task.Status == runtime.TaskStatusCancelled {
		lease := task.Lease
		lease.CancelRequested = true
		return lease, nil
	}
	if task.Status != runtime.TaskStatusLeased {
		return runtime.Lease{}, runtime.ErrStaleEpoch
	}
	now := s.nowMs()
	task.Lease.ExpiresAtMs = now + leaseTTL.Milliseconds()
	task.Lease.CancelRequested = task.CancelRequestedAtMs > 0
	task.UpdatedAtMs = now
	return task.Lease, nil
}

func (s *Store) AppendEvents(_ context.Context, sessionID, leaseID string, epoch int64, events []runtime.Event) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[sessionID]
	if !ok {
		return 0, runtime.ErrNotFound
	}
	now := s.nowMs()
	var (
		activeTask        *runtime.Task
		cancelledMatching bool
	)
	for _, task := range s.tasks {
		if task.SessionID != sessionID {
			continue
		}
		if task.Status == runtime.TaskStatusLeased {
			activeTask = task
			break
		}
		if task.Status == runtime.TaskStatusCancelled && task.Lease.LeaseID == leaseID && task.Lease.Epoch == epoch {
			cancelledMatching = true
		}
	}
	if activeTask == nil {
		if cancelledMatching {
			return 0, runtime.ErrTaskCancelled
		}
		return 0, runtime.ErrStaleEpoch
	}
	if activeTask.Lease.LeaseID != leaseID || activeTask.Lease.Epoch != epoch || activeTask.Lease.ExpiresAtMs <= now {
		if cancelledMatching {
			return 0, runtime.ErrTaskCancelled
		}
		return 0, runtime.ErrStaleEpoch
	}

	nextSeq := sess.LastSeq
	staged := make([]runtime.Event, 0, len(events))
	existing := s.events[sessionID]
	for _, ev := range events {
		if ev.ID != "" && ev.Seq > 0 && ev.Seq <= sess.LastSeq {
			idx := int(ev.Seq - 1)
			if idx >= 0 && idx < len(existing) && existing[idx].ID == ev.ID && existing[idx].Seq == ev.Seq {
				continue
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
		ev.Seq = nextSeq
		ev.SessionID = sessionID
		staged = append(staged, ev)
	}
	if len(staged) == 0 {
		return sess.LastSeq, nil
	}
	s.events[sessionID] = append(s.events[sessionID], staged...)
	sess.LastSeq = nextSeq
	sess.UpdatedAtMs = now
	return nextSeq, nil
}

func (s *Store) CompleteTask(_ context.Context, taskID, leaseID string, epoch int64) error {
	return s.finishTask(taskID, leaseID, epoch, runtime.TaskStatusCompleted, runtime.SessionStatusIdle, "")
}

func (s *Store) SuspendTask(_ context.Context, taskID, leaseID string, epoch int64, reason string) error {
	return s.finishTask(taskID, leaseID, epoch, runtime.TaskStatusSuspended, runtime.SessionStatusWaitingApproval, reason)
}

func (s *Store) FailTask(_ context.Context, taskID, leaseID string, epoch int64, errMsg string, retryable bool) error {
	var (
		deadLetteredSession string
		notify              func(string)
	)
	defer func() {
		if notify != nil && deadLetteredSession != "" {
			notify(deadLetteredSession)
		}
	}()

	s.mu.Lock()
	defer s.mu.Unlock()
	task, ok := s.tasks[taskID]
	if !ok || task.Lease.LeaseID != leaseID || task.Lease.Epoch != epoch {
		return runtime.ErrStaleEpoch
	}
	if task.Status == runtime.TaskStatusCancelled {
		return runtime.ErrTaskCancelled
	}
	if task.Status != runtime.TaskStatusLeased {
		return runtime.ErrStaleEpoch
	}
	now := s.nowMs()
	task.Error = errMsg
	task.LastErrorAtMs = now
	task.UpdatedAtMs = now
	if retryable {
		if task.Attempts >= effectiveMaxAttempts(task.MaxAttempts) {
			s.deadLetterTaskLocked(task, now, errMsg)
			notify = s.onSessionUpdated
			deadLetteredSession = task.SessionID
			return nil
		}
		task.Status = runtime.TaskStatusPending
		task.WorkerID = ""
		task.Lease.LeaseID = ""
		task.Lease.ExpiresAtMs = 0
		if sess, ok := s.sessions[task.SessionID]; ok {
			sess.ActiveWorkerID = ""
			sess.UpdatedAtMs = now
		}
		return nil
	}
	task.Status = runtime.TaskStatusFailed
	if sess, ok := s.sessions[task.SessionID]; ok {
		sess.Status = runtime.SessionStatusIdle
		sess.ActiveWorkerID = ""
		sess.UpdatedAtMs = now
	}
	return nil
}

func (s *Store) deadLetterTaskLocked(task *runtime.Task, now int64, reason string) {
	maxAtt := effectiveMaxAttempts(task.MaxAttempts)
	if reason == "" {
		reason = "max attempts exceeded"
	}
	errMsg := fmt.Sprintf("task dead-lettered after %d/%d attempts: %s", task.Attempts, maxAtt, reason)
	task.Status = runtime.TaskStatusDeadLettered
	task.WorkerID = ""
	task.Lease.LeaseID = ""
	task.Lease.ExpiresAtMs = 0
	task.LastErrorAtMs = now
	task.Error = errMsg
	task.UpdatedAtMs = now

	if sess, ok := s.sessions[task.SessionID]; ok {
		payload, _ := json.Marshal(runtime.TaskDeadLetteredPayload{
			TaskID:      task.ID,
			Attempts:    task.Attempts,
			MaxAttempts: maxAtt,
			Error:       errMsg,
		})
		sess.LastSeq++
		ev := runtime.Event{
			ID:        uuid.NewString(),
			Seq:       sess.LastSeq,
			SessionID: task.SessionID,
			TurnID:    task.TurnID,
			Type:      runtime.EventTypeTaskDeadLettered,
			Payload:   payload,
			TsMs:      now,
		}
		s.events[task.SessionID] = append(s.events[task.SessionID], ev)
		sess.Status = runtime.SessionStatusIdle
		sess.ActiveWorkerID = ""
		sess.UpdatedAtMs = now
	}
}

func (s *Store) finishTask(taskID, leaseID string, epoch int64, taskStatus, sessionStatus, note string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	task, ok := s.tasks[taskID]
	if !ok || task.Lease.LeaseID != leaseID || task.Lease.Epoch != epoch {
		return runtime.ErrStaleEpoch
	}
	if task.Status == taskStatus {
		return nil
	}
	if task.Status == runtime.TaskStatusCancelled {
		return runtime.ErrTaskCancelled
	}
	if task.Status != runtime.TaskStatusLeased {
		return runtime.ErrStaleEpoch
	}
	now := s.nowMs()
	task.Status = taskStatus
	task.Error = note
	task.UpdatedAtMs = now
	if sess, ok := s.sessions[task.SessionID]; ok {
		sess.Status = sessionStatus
		sess.ActiveWorkerID = ""
		sess.UpdatedAtMs = now
	}
	return nil
}
