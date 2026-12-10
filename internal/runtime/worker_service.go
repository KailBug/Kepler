package runtime

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	connect "connectrpc.com/connect/v2"
	keplerv1 "github.com/KailBug/Kepler/gen/go/kepler/v1"
	"github.com/KailBug/Kepler/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

const (
	defaultLeaseTTL         = 30 * time.Second
	defaultHeartbeatMs      = 10_000
	defaultPollInterval     = 100 * time.Millisecond
	maxAcquireWaitTimeoutMs = 30_000
)

// WorkerServiceOptions customizes timing and notification hooks for WorkerService.
type WorkerServiceOptions struct {
	LeaseTTL         time.Duration
	HeartbeatMs      int64
	PollInterval     time.Duration
	Notifier         Notifier
	OnEventsAppended func(sessionID string, lastSeq int64)
}

// WorkerService implements keplerv1connect.WorkerServiceHandler.
type WorkerService struct {
	store            Store
	leaseTTL         time.Duration
	heartbeatMs      int64
	pollInterval     time.Duration
	notifier         Notifier
	onEventsAppended func(sessionID string, lastSeq int64)
	taskNotify       chan struct{}
	taskSessions     sync.Map // taskID -> sessionID for status broadcast on task finish
}

func NewWorkerService(store Store, opts WorkerServiceOptions) *WorkerService {
	leaseTTL := opts.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = defaultLeaseTTL
	}
	heartbeatMs := opts.HeartbeatMs
	if heartbeatMs <= 0 {
		heartbeatMs = defaultHeartbeatMs
	}
	pollInterval := opts.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultPollInterval
	}
	if opts.Notifier != nil {
		if hook, ok := store.(interface{ SetOnSessionUpdated(func(string)) }); ok {
			hook.SetOnSessionUpdated(opts.Notifier.Notify)
		}
	}
	return &WorkerService{
		store:            store,
		leaseTTL:         leaseTTL,
		heartbeatMs:      heartbeatMs,
		pollInterval:     pollInterval,
		notifier:         opts.Notifier,
		onEventsAppended: opts.OnEventsAppended,
		taskNotify:       make(chan struct{}, 1),
	}
}

func (w *WorkerService) notifySession(sessionID string) {
	if w.notifier != nil && sessionID != "" {
		w.notifier.Notify(sessionID)
	}
}

// NotifyNewTask wakes up a long-polling AcquireTask caller immediately.
func (w *WorkerService) NotifyNewTask() {
	select {
	case w.taskNotify <- struct{}{}:
	default:
	}
}

func (w *WorkerService) RegisterWorker(ctx context.Context, req *keplerv1.RegisterWorkerRequest) (*keplerv1.RegisterWorkerResponse, error) {
	if req.GetWorkerId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "worker_id is required")
	}
	if req.GetRuntime() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "runtime is required")
	}
	if err := w.store.RegisterWorker(ctx, WorkerRegistration{
		WorkerID:     req.GetWorkerId(),
		Runtime:      req.GetRuntime(),
		Version:      req.GetVersion(),
		Capabilities: req.GetCapabilities(),
	}); err != nil {
		return nil, mapStoreError(err)
	}
	return &keplerv1.RegisterWorkerResponse{HeartbeatIntervalMs: w.heartbeatMs}, nil
}

func (w *WorkerService) Heartbeat(ctx context.Context, req *keplerv1.HeartbeatRequest) (*keplerv1.HeartbeatResponse, error) {
	if req.GetWorkerId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "worker_id is required")
	}
	if err := w.store.HeartbeatWorker(ctx, req.GetWorkerId(), req.GetActiveTasks()); err != nil {
		return nil, mapStoreError(err)
	}
	cancelTaskIDs, err := w.store.ListCancelledTasks(ctx, req.GetWorkerId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	return &keplerv1.HeartbeatResponse{CancelTaskIds: cancelTaskIDs}, nil
}

func (w *WorkerService) AcquireTask(ctx context.Context, req *keplerv1.AcquireTaskRequest) (*keplerv1.AcquireTaskResponse, error) {
	if req.GetWorkerId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "worker_id is required")
	}

	waitMs := req.GetWaitTimeoutMs()
	if waitMs < 0 {
		waitMs = 0
	}
	if waitMs > maxAcquireWaitTimeoutMs {
		waitMs = maxAcquireWaitTimeoutMs
	}
	deadline := time.Now().Add(time.Duration(waitMs) * time.Millisecond)

	for {
		acq, err := w.store.AcquireTask(ctx, req.GetWorkerId(), w.leaseTTL)
		if err != nil {
			return nil, mapStoreError(err)
		}
		if acq != nil {
			w.taskSessions.Store(acq.Task.ID, acq.Task.SessionID)
			spanCtx := telemetry.ExtractTraceparent(ctx, acq.Task.Traceparent)
			_, acqSpan := telemetry.Tracer("kepler.runtime").Start(spanCtx, "kepler.worker.acquire_task")
			acqSpan.SetAttributes(
				attribute.String("kepler.worker_id", req.GetWorkerId()),
				attribute.String("kepler.session_id", acq.Task.SessionID),
				attribute.String("kepler.task_id", acq.Task.ID),
				attribute.String("kepler.turn_id", acq.Task.TurnID),
				attribute.Int64("kepler.lease_epoch", acq.Task.Lease.Epoch),
			)
			acqSpan.End()
			pbEvents := make([]*keplerv1.SessionEvent, len(acq.Events))
			for i, ev := range acq.Events {
				pbEv, err := EventToProto(ev)
				if err != nil {
					return nil, connect.NewError(connect.CodeInternal, err.Error())
				}
				pbEvents[i] = pbEv
			}
			return &keplerv1.AcquireTaskResponse{
				Task: &keplerv1.WorkerTask{
					TaskId:      acq.Task.ID,
					SessionId:   acq.Task.SessionID,
					TurnId:      acq.Task.TurnID,
					AgentId:     acq.Task.AgentID,
					Lease:       LeaseToProto(acq.Task.Lease),
					Events:      pbEvents,
					Traceparent: acq.Task.Traceparent,
				},
			}, nil
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			return &keplerv1.AcquireTaskResponse{}, nil
		}
		sleep := w.pollInterval
		if remaining < sleep {
			sleep = remaining
		}
		timer := time.NewTimer(sleep)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, connect.NewError(connect.CodeCanceled, ctx.Err().Error())
		case <-w.taskNotify:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (w *WorkerService) RenewLease(ctx context.Context, req *keplerv1.RenewLeaseRequest) (*keplerv1.RenewLeaseResponse, error) {
	if err := validateLeaseArgs(req.GetTaskId(), req.GetLeaseId(), req.GetEpoch()); err != nil {
		return nil, err
	}
	lease, err := w.store.RenewLease(ctx, req.GetTaskId(), req.GetLeaseId(), req.GetEpoch(), w.leaseTTL)
	if err != nil {
		return nil, mapStoreError(err)
	}
	return &keplerv1.RenewLeaseResponse{
		Lease:           LeaseToProto(lease),
		CancelRequested: lease.CancelRequested,
	}, nil
}

func (w *WorkerService) AppendEvents(ctx context.Context, req *keplerv1.AppendEventsRequest) (*keplerv1.AppendEventsResponse, error) {
	if req.GetSessionId() == "" || req.GetLeaseId() == "" || req.GetEpoch() <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, "session_id, lease_id, and positive epoch are required")
	}
	ctx, span := telemetry.Tracer("kepler.runtime").Start(ctx, "kepler.runtime.append_events")
	defer span.End()
	span.SetAttributes(
		attribute.String("kepler.session_id", req.GetSessionId()),
		attribute.Int64("kepler.lease_epoch", req.GetEpoch()),
		attribute.Int("kepler.events_count", len(req.GetEvents())),
	)
	events := make([]Event, len(req.GetEvents()))
	for i, pbEv := range req.GetEvents() {
		ev, err := EventFromProto(pbEv)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
		}
		events[i] = ev
	}
	lastSeq, err := w.store.AppendEvents(ctx, req.GetSessionId(), req.GetLeaseId(), req.GetEpoch(), events)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return nil, mapStoreError(err)
	}
	span.SetAttributes(attribute.Int64("kepler.last_seq", lastSeq))
	if w.onEventsAppended != nil && len(events) > 0 {
		w.onEventsAppended(req.GetSessionId(), lastSeq)
	}
	if len(events) > 0 {
		w.notifySession(req.GetSessionId())
	}
	return &keplerv1.AppendEventsResponse{LastSeq: lastSeq}, nil
}

func (w *WorkerService) CompleteTask(ctx context.Context, req *keplerv1.CompleteTaskRequest) (*keplerv1.CompleteTaskResponse, error) {
	if err := validateLeaseArgs(req.GetTaskId(), req.GetLeaseId(), req.GetEpoch()); err != nil {
		return nil, err
	}
	if err := w.store.CompleteTask(ctx, req.GetTaskId(), req.GetLeaseId(), req.GetEpoch()); err != nil {
		return nil, mapStoreError(err)
	}
	w.notifyTaskFinished(req.GetTaskId())
	return &keplerv1.CompleteTaskResponse{}, nil
}

func (w *WorkerService) SuspendTask(ctx context.Context, req *keplerv1.SuspendTaskRequest) (*keplerv1.SuspendTaskResponse, error) {
	if err := validateLeaseArgs(req.GetTaskId(), req.GetLeaseId(), req.GetEpoch()); err != nil {
		return nil, err
	}
	if err := w.store.SuspendTask(ctx, req.GetTaskId(), req.GetLeaseId(), req.GetEpoch(), req.GetReason()); err != nil {
		return nil, mapStoreError(err)
	}
	w.notifyTaskFinished(req.GetTaskId())
	return &keplerv1.SuspendTaskResponse{}, nil
}

func (w *WorkerService) FailTask(ctx context.Context, req *keplerv1.FailTaskRequest) (*keplerv1.FailTaskResponse, error) {
	if err := validateLeaseArgs(req.GetTaskId(), req.GetLeaseId(), req.GetEpoch()); err != nil {
		return nil, err
	}
	if err := w.store.FailTask(ctx, req.GetTaskId(), req.GetLeaseId(), req.GetEpoch(), req.GetError(), req.GetRetryable()); err != nil {
		return nil, mapStoreError(err)
	}
	w.notifyTaskFinished(req.GetTaskId())
	if req.GetRetryable() {
		w.NotifyNewTask()
	}
	return &keplerv1.FailTaskResponse{}, nil
}

func (w *WorkerService) notifyTaskFinished(taskID string) {
	if val, ok := w.taskSessions.LoadAndDelete(taskID); ok {
		if sessionID, ok := val.(string); ok {
			w.notifySession(sessionID)
		}
	}
}

func validateLeaseArgs(taskID, leaseID string, epoch int64) error {
	if taskID == "" || leaseID == "" || epoch <= 0 {
		return connect.NewError(connect.CodeInvalidArgument, "task_id, lease_id, and positive epoch are required")
	}
	return nil
}

func mapStoreError(err error) error {
	switch {
	case errors.Is(err, ErrNotFound):
		return connect.NewError(connect.CodeNotFound, err.Error())
	case errors.Is(err, ErrTaskCancelled):
		return connect.NewError(connect.CodeCanceled, err.Error())
	case errors.Is(err, ErrStaleEpoch), errors.Is(err, ErrTaskDeadLettered), errors.Is(err, ErrTaskTerminal):
		return connect.NewError(connect.CodeFailedPrecondition, err.Error())
	case errors.Is(err, ErrSeqConflict):
		return connect.NewError(connect.CodeAborted, err.Error())
	case errors.Is(err, ErrSessionBusy), errors.Is(err, ErrNotWaitingReview):
		return connect.NewError(connect.CodeFailedPrecondition, err.Error())
	case isTransientStoreError(err):
		return connect.NewError(connect.CodeUnavailable, err.Error())
	default:
		return connect.NewError(connect.CodeInternal, err.Error())
	}
}

func isTransientStoreError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "57p01") ||
		strings.Contains(msg, "57p02") ||
		strings.Contains(msg, "57p03") ||
		strings.Contains(msg, "terminating connection") ||
		strings.Contains(msg, "conn closed") ||
		strings.Contains(msg, "connection closed") ||
		strings.Contains(msg, "unexpected eof") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "wsarecv") ||
		strings.Contains(msg, "wsasend") ||
		strings.Contains(msg, "sqlstate 08")
}
