package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/runtime"
)

// Factory creates a clean Store and a controllable clock for each test case.
type Factory func(t *testing.T) (store runtime.Store, advance func(time.Duration))

// Run exercises the full runtime.Store contract against any implementation (memory / postgres).
func Run(t *testing.T, newStore Factory) {
	t.Run("SessionAndUserMessageFlow", func(t *testing.T) {
		ctx := context.Background()
		store, _ := newStore(t)

		sess, err := store.CreateSession(ctx, "default-agent")
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		if sess.Status != runtime.SessionStatusIdle || sess.LastSeq != 0 {
			t.Fatalf("unexpected initial session: %+v", sess)
		}

		turnID, ev, task, err := store.SubmitUserMessage(ctx, sess.ID, "Hello, Kepler")
		if err != nil {
			t.Fatalf("SubmitUserMessage: %v", err)
		}
		if turnID == "" || ev.Seq != 1 || ev.Type != "user" || task.Status != runtime.TaskStatusPending {
			t.Fatalf("unexpected submit result: turn=%s ev=%+v task=%+v", turnID, ev, task)
		}

		// Submitting while running must be rejected.
		if _, _, _, err := store.SubmitUserMessage(ctx, sess.ID, "concurrent input"); !errors.Is(err, runtime.ErrSessionBusy) {
			t.Fatalf("expected ErrSessionBusy, got %v", err)
		}

		gotSess, gotEvs, err := store.GetSession(ctx, sess.ID)
		if err != nil {
			t.Fatalf("GetSession: %v", err)
		}
		if gotSess.Title != "Hello, Kepler" || gotSess.LastSeq != 1 || len(gotEvs) != 1 {
			t.Fatalf("unexpected GetSession: sess=%+v evs=%d", gotSess, len(gotEvs))
		}
	})

	t.Run("AcquireLeaseFencingAndZombieRejection", func(t *testing.T) {
		ctx := context.Background()
		store, advance := newStore(t)

		if err := store.RegisterWorker(ctx, runtime.WorkerRegistration{
			WorkerID:     "worker-a",
			Runtime:      "kepler-harness-ts",
			Version:      "0.1.0",
			Capabilities: []string{"default"},
		}); err != nil {
			t.Fatalf("RegisterWorker: %v", err)
		}
		if err := store.HeartbeatWorker(ctx, "worker-a", 1); err != nil {
			t.Fatalf("HeartbeatWorker: %v", err)
		}
		workers, err := store.ListWorkers(ctx)
		if err != nil || len(workers) != 1 || workers[0].ID != "worker-a" || workers[0].ActiveTasks != 1 {
			t.Fatalf("ListWorkers: workers=%+v err=%v", workers, err)
		}

		sess, err := store.CreateSession(ctx, "agent-1")
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		turnID, _, _, err := store.SubmitUserMessage(ctx, sess.ID, "compute 2+3")
		if err != nil {
			t.Fatalf("SubmitUserMessage: %v", err)
		}

		// Worker A claims the task.
		acqA, err := store.AcquireTask(ctx, "worker-a", 10*time.Second)
		if err != nil || acqA == nil {
			t.Fatalf("AcquireTask(A): acq=%v err=%v", acqA, err)
		}
		if acqA.Task.Lease.Epoch != 1 || len(acqA.Events) != 1 {
			t.Fatalf("unexpected acqA: %+v", acqA)
		}

		// Worker B gets nothing while lease is valid.
		if acqNone, err := store.AcquireTask(ctx, "worker-b", 10*time.Second); err != nil || acqNone != nil {
			t.Fatalf("expected no claimable task, got acq=%v err=%v", acqNone, err)
		}

		// Worker A renews lease once.
		if _, err := store.RenewLease(ctx, acqA.Task.ID, acqA.Task.Lease.LeaseID, 1, 10*time.Second); err != nil {
			t.Fatalf("RenewLease(A): %v", err)
		}

		// Worker A appends an assistant event (seq=2) with deterministic ID.
		lastSeq, err := store.AppendEvents(ctx, sess.ID, acqA.Task.Lease.LeaseID, 1, []runtime.Event{{
			ID:      "evt-idempotent-2",
			Seq:     2,
			TurnID:  turnID,
			Type:    "assistant",
			Payload: json.RawMessage(`{"text":"thinking"}`),
		}})
		if err != nil || lastSeq != 2 {
			t.Fatalf("AppendEvents(A): lastSeq=%d err=%v", lastSeq, err)
		}

		// Replaying the exact same (id, seq) after an ambiguous commit is idempotent.
		replaySeq, err := store.AppendEvents(ctx, sess.ID, acqA.Task.Lease.LeaseID, 1, []runtime.Event{{
			ID:      "evt-idempotent-2",
			Seq:     2,
			TurnID:  turnID,
			Type:    "assistant",
			Payload: json.RawMessage(`{"text":"thinking"}`),
		}})
		if err != nil || replaySeq != 2 {
			t.Fatalf("idempotent AppendEvents replay: lastSeq=%d err=%v", replaySeq, err)
		}

		// Conflicting event ID at an already-committed seq must still be rejected with ErrSeqConflict.
		if _, err := store.AppendEvents(ctx, sess.ID, acqA.Task.Lease.LeaseID, 1, []runtime.Event{{
			ID:      "evt-conflict-2",
			Seq:     2,
			TurnID:  turnID,
			Type:    "assistant",
			Payload: json.RawMessage(`{"text":"conflict"}`),
		}}); !errors.Is(err, runtime.ErrSeqConflict) {
			t.Fatalf("expected ErrSeqConflict for different event id at seq=2, got %v", err)
		}

		// Bad seq must be rejected with ErrSeqConflict.
		if _, err := store.AppendEvents(ctx, sess.ID, acqA.Task.Lease.LeaseID, 1, []runtime.Event{{
			Seq:     99,
			TurnID:  turnID,
			Type:    "turn-ended",
			Payload: json.RawMessage(`{"status":"completed"}`),
		}}); !errors.Is(err, runtime.ErrSeqConflict) {
			t.Fatalf("expected ErrSeqConflict, got %v", err)
		}

		// Simulate Worker A freeze/crash: advance clock past lease TTL.
		advance(15 * time.Second)

		// Worker B reclaims the task and gets epoch=2 + both events.
		acqB, err := store.AcquireTask(ctx, "worker-b", 10*time.Second)
		if err != nil || acqB == nil {
			t.Fatalf("AcquireTask(B) after expiry: acq=%v err=%v", acqB, err)
		}
		if acqB.Task.Lease.Epoch != 2 || len(acqB.Events) != 2 {
			t.Fatalf("unexpected acqB: epoch=%d events=%d", acqB.Task.Lease.Epoch, len(acqB.Events))
		}

		// Zombie Worker A tries AppendEvents / RenewLease / CompleteTask with stale epoch=1 -> all MUST fail.
		if _, err := store.AppendEvents(ctx, sess.ID, acqA.Task.Lease.LeaseID, 1, []runtime.Event{{
			TurnID:  turnID,
			Type:    "turn-ended",
			Payload: json.RawMessage(`{"status":"completed"}`),
		}}); !errors.Is(err, runtime.ErrStaleEpoch) {
			t.Fatalf("zombie AppendEvents expected ErrStaleEpoch, got %v", err)
		}
		if _, err := store.RenewLease(ctx, acqA.Task.ID, acqA.Task.Lease.LeaseID, 1, 10*time.Second); !errors.Is(err, runtime.ErrStaleEpoch) {
			t.Fatalf("zombie RenewLease expected ErrStaleEpoch, got %v", err)
		}
		if err := store.CompleteTask(ctx, acqA.Task.ID, acqA.Task.Lease.LeaseID, 1); !errors.Is(err, runtime.ErrStaleEpoch) {
			t.Fatalf("zombie CompleteTask expected ErrStaleEpoch, got %v", err)
		}

		// Worker B finishes cleanly with epoch=2.
		lastSeq, err = store.AppendEvents(ctx, sess.ID, acqB.Task.Lease.LeaseID, 2, []runtime.Event{{
			TurnID:  turnID,
			Type:    "turn-ended",
			Payload: json.RawMessage(`{"status":"completed"}`),
		}})
		if err != nil || lastSeq != 3 {
			t.Fatalf("AppendEvents(B): lastSeq=%d err=%v", lastSeq, err)
		}
		if err := store.CompleteTask(ctx, acqB.Task.ID, acqB.Task.Lease.LeaseID, 2); err != nil {
			t.Fatalf("CompleteTask(B): %v", err)
		}
		if err := store.CompleteTask(ctx, acqB.Task.ID, acqB.Task.Lease.LeaseID, 2); err != nil {
			t.Fatalf("CompleteTask(B) idempotent replay: %v", err)
		}

		gotSess, evs, err := store.GetSession(ctx, sess.ID)
		if err != nil {
			t.Fatalf("GetSession: %v", err)
		}
		if gotSess.Status != runtime.SessionStatusIdle || gotSess.LastSeq != 3 || len(evs) != 3 {
			t.Fatalf("unexpected final session: %+v evs=%d", gotSess, len(evs))
		}
	})

	t.Run("SuspendAndResolveApproval", func(t *testing.T) {
		ctx := context.Background()
		store, _ := newStore(t)

		sess, err := store.CreateSession(ctx, "agent-hitl")
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		turnID, _, _, err := store.SubmitUserMessage(ctx, sess.ID, "write file")
		if err != nil {
			t.Fatalf("SubmitUserMessage: %v", err)
		}

		acq, err := store.AcquireTask(ctx, "worker-1", 10*time.Second)
		if err != nil || acq == nil {
			t.Fatalf("AcquireTask: %v", err)
		}
		if _, err := store.AppendEvents(ctx, sess.ID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch, []runtime.Event{
			{TurnID: turnID, Type: "approval-requested", Payload: json.RawMessage(`{"toolCallId":"call-1","name":"write_file"}`)},
			{TurnID: turnID, Type: "turn-ended", Payload: json.RawMessage(`{"status":"suspended"}`)},
		}); err != nil {
			t.Fatalf("AppendEvents: %v", err)
		}
		if err := store.SuspendTask(ctx, acq.Task.ID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch, "needs approval"); err != nil {
			t.Fatalf("SuspendTask: %v", err)
		}

		// User approves -> new pending task is queued with approval-resolved event.
		resEv, _, err := store.ResolveApproval(ctx, sess.ID, "call-1", true, "approved by admin")
		if err != nil {
			t.Fatalf("ResolveApproval: %v", err)
		}
		if resEv.Seq != 4 || resEv.Type != "approval-resolved" {
			t.Fatalf("unexpected approval-resolved event: %+v", resEv)
		}

		resumed, err := store.AcquireTask(ctx, "worker-2", 10*time.Second)
		if err != nil || resumed == nil {
			t.Fatalf("AcquireTask(resumed): acq=%v err=%v", resumed, err)
		}
		if len(resumed.Events) != 4 {
			t.Fatalf("expected 4 events on resume, got %d", len(resumed.Events))
		}
	})

	t.Run("TaskMetadataGetAndCancel", func(t *testing.T) {
		ctx := context.Background()
		store, advance := newStore(t)

		if _, err := store.GetTask(ctx, "missing-task"); !errors.Is(err, runtime.ErrNotFound) {
			t.Fatalf("expected ErrNotFound for missing task, got %v", err)
		}
		if err := store.CancelTask(ctx, "missing-task"); !errors.Is(err, runtime.ErrNotFound) {
			t.Fatalf("expected ErrNotFound cancelling missing task, got %v", err)
		}

		sess, err := store.CreateSession(ctx, "agent-meta")
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		_, _, createdTask, err := store.SubmitUserMessage(ctx, sess.ID, "test retry metadata")
		if err != nil {
			t.Fatalf("SubmitUserMessage: %v", err)
		}
		if createdTask.MaxAttempts != runtime.DefaultMaxTaskAttempts || createdTask.Attempts != 0 {
			t.Fatalf("unexpected default task attempts: %+v", createdTask)
		}

		gotTask, err := store.GetTask(ctx, createdTask.ID)
		if err != nil {
			t.Fatalf("GetTask: %v", err)
		}
		if gotTask.MaxAttempts != runtime.DefaultMaxTaskAttempts || gotTask.Attempts != 0 || gotTask.LastErrorAtMs != 0 {
			t.Fatalf("unexpected persisted task metadata: %+v", gotTask)
		}

		acq, err := store.AcquireTask(ctx, "worker-meta", 10*time.Second)
		if err != nil || acq == nil {
			t.Fatalf("AcquireTask: acq=%v err=%v", acq, err)
		}
		advance(2 * time.Second)
		if err := store.FailTask(ctx, acq.Task.ID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch, "transient upstream error", true); err != nil {
			t.Fatalf("FailTask(retryable): %v", err)
		}

		afterFail, err := store.GetTask(ctx, createdTask.ID)
		if err != nil {
			t.Fatalf("GetTask after retryable fail: %v", err)
		}
		if afterFail.Status != runtime.TaskStatusPending || afterFail.Error != "transient upstream error" || afterFail.LastErrorAtMs <= 0 {
			t.Fatalf("unexpected task after retryable fail: %+v", afterFail)
		}

		// Cancel pending task -> idempotent on repeat -> session returns to idle.
		advance(time.Second)
		if err := store.CancelTask(ctx, createdTask.ID); err != nil {
			t.Fatalf("CancelTask: %v", err)
		}
		if err := store.CancelTask(ctx, createdTask.ID); err != nil {
			t.Fatalf("CancelTask(idempotent): %v", err)
		}
		cancelled, err := store.GetTask(ctx, createdTask.ID)
		if err != nil {
			t.Fatalf("GetTask after cancel: %v", err)
		}
		if cancelled.Status != runtime.TaskStatusCancelled || cancelled.CancelRequestedAtMs <= 0 || !cancelled.Lease.CancelRequested {
			t.Fatalf("unexpected cancelled task: %+v", cancelled)
		}
		gotSess, _, err := store.GetSession(ctx, sess.ID)
		if err != nil || gotSess.Status != runtime.SessionStatusIdle {
			t.Fatalf("expected session idle after CancelTask, got sess=%+v err=%v", gotSess, err)
		}

		// Completed task cannot be cancelled -> ErrTaskTerminal.
		_, _, task2, err := store.SubmitUserMessage(ctx, sess.ID, "second turn completed")
		if err != nil {
			t.Fatalf("SubmitUserMessage(2): %v", err)
		}
		acq2, err := store.AcquireTask(ctx, "worker-meta", 10*time.Second)
		if err != nil || acq2 == nil {
			t.Fatalf("AcquireTask(2): acq=%v err=%v", acq2, err)
		}
		if err := store.CompleteTask(ctx, acq2.Task.ID, acq2.Task.Lease.LeaseID, acq2.Task.Lease.Epoch); err != nil {
			t.Fatalf("CompleteTask(2): %v", err)
		}
		if err := store.CancelTask(ctx, task2.ID); !errors.Is(err, runtime.ErrTaskTerminal) {
			t.Fatalf("expected ErrTaskTerminal cancelling completed task, got %v", err)
		}
	})

	t.Run("CrashLoopExceedsMaxAttemptsAndDeadLetters", func(t *testing.T) {
		ctx := context.Background()
		store, advance := newStore(t)

		sess1, err := store.CreateSession(ctx, "agent-crash")
		if err != nil {
			t.Fatalf("CreateSession(1): %v", err)
		}
		_, _, task1, err := store.SubmitUserMessage(ctx, sess1.ID, "crash-loop task")
		if err != nil {
			t.Fatalf("SubmitUserMessage(1): %v", err)
		}

		// Exhaust all MaxAttempts (default 3) via consecutive worker crashes (lease expiry).
		var lastAcq *runtime.AcquiredTask
		for attempt := 1; attempt <= runtime.DefaultMaxTaskAttempts; attempt++ {
			acq, err := store.AcquireTask(ctx, "worker-crash", 10*time.Second)
			if err != nil || acq == nil {
				t.Fatalf("AcquireTask attempt %d: acq=%v err=%v", attempt, acq, err)
			}
			if acq.Task.ID != task1.ID || acq.Task.Attempts != attempt || int(acq.Task.Lease.Epoch) != attempt {
				t.Fatalf("unexpected acquire on attempt %d: %+v", attempt, acq.Task)
			}
			if attempt > 1 && acq.Task.LastErrorAtMs <= 0 {
				t.Fatalf("expected positive LastErrorAtMs on reclaimed attempt %d: %+v", attempt, acq.Task)
			}
			lastAcq = acq
			advance(15 * time.Second)
		}

		// Enqueue a second healthy session task behind task1 to ensure dead-lettering does not block the queue.
		sess2, err := store.CreateSession(ctx, "agent-healthy")
		if err != nil {
			t.Fatalf("CreateSession(2): %v", err)
		}
		_, _, task2, err := store.SubmitUserMessage(ctx, sess2.ID, "subsequent healthy task")
		if err != nil {
			t.Fatalf("SubmitUserMessage(2): %v", err)
		}

		// Next AcquireTask must dead-letter task1 AND immediately claim task2 in the same call.
		acqHealthy, err := store.AcquireTask(ctx, "worker-healthy", 10*time.Second)
		if err != nil || acqHealthy == nil {
			t.Fatalf("AcquireTask after task1 exhaustion: acq=%v err=%v", acqHealthy, err)
		}
		if acqHealthy.Task.ID != task2.ID || acqHealthy.Task.Attempts != 1 {
			t.Fatalf("expected task2 to be acquired, got %+v", acqHealthy.Task)
		}

		// Verify task1 state is dead_lettered.
		dlTask, err := store.GetTask(ctx, task1.ID)
		if err != nil {
			t.Fatalf("GetTask(task1): %v", err)
		}
		if dlTask.Status != runtime.TaskStatusDeadLettered ||
			dlTask.Attempts != runtime.DefaultMaxTaskAttempts ||
			dlTask.WorkerID != "" ||
			dlTask.Lease.LeaseID != "" ||
			dlTask.LastErrorAtMs <= 0 ||
			!strings.Contains(dlTask.Error, "dead-lettered") {
			t.Fatalf("unexpected dead-lettered task1: %+v", dlTask)
		}

		// Verify session1 returned to idle and appended task-dead-lettered event.
		gotSess1, evs1, err := store.GetSession(ctx, sess1.ID)
		if err != nil {
			t.Fatalf("GetSession(sess1): %v", err)
		}
		if gotSess1.Status != runtime.SessionStatusIdle || gotSess1.ActiveWorkerID != "" || gotSess1.LastSeq != 2 || len(evs1) != 2 {
			t.Fatalf("unexpected sess1 state after dead-letter: sess=%+v evs=%d", gotSess1, len(evs1))
		}
		dlEv := evs1[1]
		if dlEv.Type != runtime.EventTypeTaskDeadLettered || dlEv.Seq != 2 {
			t.Fatalf("unexpected dead-letter event: %+v", dlEv)
		}
		var dlPayload runtime.TaskDeadLetteredPayload
		if err := json.Unmarshal(dlEv.Payload, &dlPayload); err != nil {
			t.Fatalf("unmarshal TaskDeadLetteredPayload: %v", err)
		}
		if dlPayload.TaskID != task1.ID || dlPayload.Attempts != runtime.DefaultMaxTaskAttempts || dlPayload.MaxAttempts != runtime.DefaultMaxTaskAttempts || dlPayload.Error == "" {
			t.Fatalf("unexpected dead-letter payload: %+v", dlPayload)
		}
		if _, err := runtime.EventToProto(dlEv); err != nil {
			t.Fatalf("EventToProto(task-dead-lettered): %v", err)
		}

		// Zombie worker from final attempt must be fenced off.
		if _, err := store.AppendEvents(ctx, sess1.ID, lastAcq.Task.Lease.LeaseID, lastAcq.Task.Lease.Epoch, []runtime.Event{{
			TurnID:  task1.TurnID,
			Type:    "assistant",
			Payload: json.RawMessage(`{"text":"zombie"}`),
		}}); !errors.Is(err, runtime.ErrStaleEpoch) {
			t.Fatalf("expected ErrStaleEpoch from zombie worker after dead-letter, got %v", err)
		}
		if err := store.CompleteTask(ctx, task1.ID, lastAcq.Task.Lease.LeaseID, lastAcq.Task.Lease.Epoch); !errors.Is(err, runtime.ErrStaleEpoch) {
			t.Fatalf("expected ErrStaleEpoch completing dead-lettered task, got %v", err)
		}

		// Finish task2 -> queue must now be completely empty (task1 is never scheduled again).
		if err := store.CompleteTask(ctx, acqHealthy.Task.ID, acqHealthy.Task.Lease.LeaseID, acqHealthy.Task.Lease.Epoch); err != nil {
			t.Fatalf("CompleteTask(task2): %v", err)
		}
		if none, err := store.AcquireTask(ctx, "worker-idle", 10*time.Second); err != nil || none != nil {
			t.Fatalf("expected no claimable tasks after dead-letter, got acq=%v err=%v", none, err)
		}

		// User can submit a new message on sess1 since it returned to idle.
		if _, _, followTask, err := store.SubmitUserMessage(ctx, sess1.ID, "continue after dead-letter"); err != nil || followTask.Attempts != 0 {
			t.Fatalf("SubmitUserMessage after dead-letter: task=%+v err=%v", followTask, err)
		}
	})

	t.Run("RetryableFailTaskExceedsMaxAttemptsAndDeadLetters", func(t *testing.T) {
		ctx := context.Background()
		store, advance := newStore(t)

		sess, err := store.CreateSession(ctx, "agent-retry-fail")
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		_, _, task, err := store.SubmitUserMessage(ctx, sess.ID, "429 retries exhausted")
		if err != nil {
			t.Fatalf("SubmitUserMessage: %v", err)
		}

		for attempt := 1; attempt <= runtime.DefaultMaxTaskAttempts; attempt++ {
			acq, err := store.AcquireTask(ctx, "worker-r", 10*time.Second)
			if err != nil || acq == nil {
				t.Fatalf("AcquireTask attempt %d: acq=%v err=%v", attempt, acq, err)
			}
			advance(time.Second)
			if err := store.FailTask(ctx, acq.Task.ID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch, "429 upstream rate limited", true); err != nil {
				t.Fatalf("FailTask attempt %d: %v", attempt, err)
			}

			got, err := store.GetTask(ctx, task.ID)
			if err != nil {
				t.Fatalf("GetTask attempt %d: %v", attempt, err)
			}
			if attempt < runtime.DefaultMaxTaskAttempts {
				if got.Status != runtime.TaskStatusPending || got.Attempts != attempt {
					t.Fatalf("expected pending after retryable fail %d, got %+v", attempt, got)
				}
			} else {
				if got.Status != runtime.TaskStatusDeadLettered || got.Attempts != runtime.DefaultMaxTaskAttempts || !strings.Contains(got.Error, "429 upstream rate limited") {
					t.Fatalf("expected dead_lettered on final retryable fail, got %+v", got)
				}
			}
		}

		gotSess, evs, err := store.GetSession(ctx, sess.ID)
		if err != nil {
			t.Fatalf("GetSession: %v", err)
		}
		if gotSess.Status != runtime.SessionStatusIdle || len(evs) != 2 || evs[1].Type != runtime.EventTypeTaskDeadLettered {
			t.Fatalf("unexpected session/events after retryable fail dead-letter: sess=%+v evs=%+v", gotSess, evs)
		}
		if none, err := store.AcquireTask(ctx, "worker-r", 10*time.Second); err != nil || none != nil {
			t.Fatalf("expected dead-lettered task not to be scheduled again, got acq=%v err=%v", none, err)
		}
	})

	t.Run("CancelLeasedTaskSignalsRenewAndHeartbeat", func(t *testing.T) {
		ctx := context.Background()
		store, advance := newStore(t)

		if err := store.RegisterWorker(ctx, runtime.WorkerRegistration{
			WorkerID: "worker-cancel",
			Runtime:  "kepler-harness-ts",
			Version:  "0.1.0",
		}); err != nil {
			t.Fatalf("RegisterWorker: %v", err)
		}

		sess, err := store.CreateSession(ctx, "agent-cancel")
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		turnID, _, task1, err := store.SubmitUserMessage(ctx, sess.ID, "cancel running task")
		if err != nil {
			t.Fatalf("SubmitUserMessage(1): %v", err)
		}

		acq, err := store.AcquireTask(ctx, "worker-cancel", 10*time.Second)
		if err != nil || acq == nil {
			t.Fatalf("AcquireTask(1): acq=%v err=%v", acq, err)
		}

		// Before cancel: RenewLease reports CancelRequested=false and ListCancelledTasks is empty.
		lease, err := store.RenewLease(ctx, acq.Task.ID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch, 10*time.Second)
		if err != nil || lease.CancelRequested {
			t.Fatalf("RenewLease before cancel: lease=%+v err=%v", lease, err)
		}
		if ids, err := store.ListCancelledTasks(ctx, "worker-cancel"); err != nil || len(ids) != 0 {
			t.Fatalf("ListCancelledTasks before cancel: ids=%v err=%v", ids, err)
		}

		// CancelTask transitions task -> cancelled, session -> idle, appends turn-ended(cancelled).
		advance(time.Second)
		if err := store.CancelTask(ctx, task1.ID); err != nil {
			t.Fatalf("CancelTask: %v", err)
		}

		gotTask, err := store.GetTask(ctx, task1.ID)
		if err != nil || gotTask.Status != runtime.TaskStatusCancelled || gotTask.CancelRequestedAtMs <= 0 {
			t.Fatalf("unexpected cancelled task1: task=%+v err=%v", gotTask, err)
		}
		gotSess, evs, err := store.GetSession(ctx, sess.ID)
		if err != nil || gotSess.Status != runtime.SessionStatusIdle || len(evs) != 2 || evs[1].Type != "turn-ended" {
			t.Fatalf("unexpected session/events after CancelTask: sess=%+v evs=%+v err=%v", gotSess, evs, err)
		}
		if !strings.Contains(string(evs[1].Payload), `"cancelled"`) {
			t.Fatalf("expected cancelled turn-ended payload, got %s", evs[1].Payload)
		}

		// Active worker renewing lease receives CancelRequested=true; wrong epoch still gets ErrStaleEpoch.
		cancelledLease, err := store.RenewLease(ctx, acq.Task.ID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch, 10*time.Second)
		if err != nil || !cancelledLease.CancelRequested {
			t.Fatalf("RenewLease after cancel: lease=%+v err=%v", cancelledLease, err)
		}
		if _, err := store.RenewLease(ctx, acq.Task.ID, acq.Task.Lease.LeaseID, 99, 10*time.Second); !errors.Is(err, runtime.ErrStaleEpoch) {
			t.Fatalf("RenewLease stale epoch after cancel expected ErrStaleEpoch, got %v", err)
		}

		// ListCancelledTasks reports task1 while within lease window, and clears once lease window expires.
		ids, err := store.ListCancelledTasks(ctx, "worker-cancel")
		if err != nil || len(ids) != 1 || ids[0] != task1.ID {
			t.Fatalf("ListCancelledTasks after cancel: ids=%v err=%v", ids, err)
		}

		// Cancelled worker attempting to write events or finish task gets ErrTaskCancelled.
		if _, err := store.AppendEvents(ctx, sess.ID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch, []runtime.Event{{
			TurnID:  turnID,
			Type:    "assistant",
			Payload: json.RawMessage(`{"text":"late"}`),
		}}); !errors.Is(err, runtime.ErrTaskCancelled) {
			t.Fatalf("AppendEvents on cancelled task expected ErrTaskCancelled, got %v", err)
		}
		if err := store.CompleteTask(ctx, acq.Task.ID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch); !errors.Is(err, runtime.ErrTaskCancelled) {
			t.Fatalf("CompleteTask on cancelled task expected ErrTaskCancelled, got %v", err)
		}
		if err := store.FailTask(ctx, acq.Task.ID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch, "err", false); !errors.Is(err, runtime.ErrTaskCancelled) {
			t.Fatalf("FailTask on cancelled task expected ErrTaskCancelled, got %v", err)
		}

		// Idempotent CancelSession when already idle must not append duplicate turn-ended events.
		if err := store.CancelSession(ctx, sess.ID); err != nil {
			t.Fatalf("CancelSession(idle idempotent): %v", err)
		}
		_, evsAfterIdleCancel, err := store.GetSession(ctx, sess.ID)
		if err != nil || len(evsAfterIdleCancel) != 2 {
			t.Fatalf("expected no duplicate event on idle CancelSession, got %d events (err=%v)", len(evsAfterIdleCancel), err)
		}

		// After lease expiry, ListCancelledTasks no longer lists task1.
		advance(15 * time.Second)
		if ids, err := store.ListCancelledTasks(ctx, "worker-cancel"); err != nil || len(ids) != 0 {
			t.Fatalf("expected empty ListCancelledTasks after lease expiry, got ids=%v err=%v", ids, err)
		}
	})
}
