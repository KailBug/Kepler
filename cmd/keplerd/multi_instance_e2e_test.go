package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	keplerv1 "github.com/KailBug/Kepler/gen/go/kepler/v1"
	"github.com/KailBug/Kepler/gen/go/kepler/v1/keplerv1connect"
	"github.com/KailBug/Kepler/internal/config"
	"github.com/jackc/pgx/v5/pgxpool"
)

type keplerdTestInstance struct {
	name          string
	baseURL       string
	workerClient  keplerv1connect.WorkerServiceClient
	sessionClient keplerv1connect.SessionServiceClient
}

type multiSSEFrame struct {
	ID         int64
	Event      string
	Data       map[string]any
	ReceivedAt time.Time
}

func startPGKeplerdInstance(t *testing.T, name, dsn string) *keplerdTestInstance {
	t.Helper()
	cfg := config.Config{
		HTTPAddr:        "127.0.0.1:0",
		StoreBackend:    "postgres",
		NotifierBackend: config.NotifierPG,
		DatabaseURL:     dsn,
		LeaseTTL:        5 * time.Second,
		SandboxRuntime:  "runc",
		SandboxImage:    "python:3.12-alpine",
		DockerCmd:       "docker",
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg, srv, err := buildServer(cfg, logger)
	if err != nil {
		t.Fatalf("buildServer(%s): %v", name, err)
	}
	startCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := reg.StartAll(startCtx); err != nil {
		t.Fatalf("StartAll(%s): %v", name, err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		if err := reg.StopAll(stopCtx); err != nil {
			t.Errorf("StopAll(%s): %v", name, err)
		}
	})

	baseURL := "http://" + srv.Addr()
	resp, err := http.Get(baseURL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s/healthz: resp=%v err=%v", baseURL, resp, err)
	}
	resp.Body.Close()

	cc := connect.NewClient(connecthttp.NewTransport(&http.Client{Timeout: 15 * time.Second}, baseURL))
	return &keplerdTestInstance{
		name:          name,
		baseURL:       baseURL,
		workerClient:  keplerv1connect.NewWorkerServiceClient(cc),
		sessionClient: keplerv1connect.NewSessionServiceClient(cc),
	}
}

func openSSEStream(t *testing.T, ctx context.Context, url, lastEventID string) (<-chan multiSSEFrame, <-chan error) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("NewRequest(%s): %v", url, err)
	}
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	// Dedicated client without global timeout so SSE stays open until ctx is cancelled.
	resp, err := (&http.Client{}).Do(req)
	if err != nil {
		t.Fatalf("SSE GET %s: %v", url, err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Fatalf("SSE status = %d (body=%s), want 200", resp.StatusCode, string(body))
	}

	frames := make(chan multiSSEFrame, 256)
	errCh := make(chan error, 1)
	go func() {
		defer resp.Body.Close()
		defer close(frames)
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		var cur multiSSEFrame
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				if cur.Event != "" {
					cur.ReceivedAt = time.Now()
					select {
					case frames <- cur:
					case <-ctx.Done():
						return
					}
					cur = multiSSEFrame{}
				}
				continue
			}
			if strings.HasPrefix(line, "id: ") {
				if id, err := strconv.ParseInt(strings.TrimPrefix(line, "id: "), 10, 64); err == nil {
					cur.ID = id
				}
			} else if strings.HasPrefix(line, "event: ") {
				cur.Event = strings.TrimPrefix(line, "event: ")
			} else if strings.HasPrefix(line, "data: ") {
				var m map[string]any
				if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &m); err != nil {
					errCh <- fmt.Errorf("unmarshal SSE frame %q: %w", line, err)
					return
				}
				cur.Data = m
			}
		}
		if err := scanner.Err(); err != nil && ctx.Err() == nil {
			errCh <- err
		}
	}()
	return frames, errCh
}

func waitSSEFrame(t *testing.T, frames <-chan multiSSEFrame, errCh <-chan error, timeout time.Duration, match func(multiSSEFrame) bool) multiSSEFrame {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case err := <-errCh:
			t.Fatalf("SSE stream error: %v", err)
		case f, ok := <-frames:
			if !ok {
				t.Fatalf("SSE stream closed unexpectedly before matching frame")
			}
			if match(f) {
				return f
			}
		case <-deadline:
			t.Fatalf("timed out after %v waiting for matching SSE frame", timeout)
		}
	}
}

func restCreateSession(t *testing.T, baseURL, agentID string) string {
	t.Helper()
	resp, err := http.Post(baseURL+"/api/sessions", "application/json", bytes.NewBufferString(fmt.Sprintf(`{"agentId":%q}`, agentID)))
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST %s/api/sessions: resp=%v err=%v", baseURL, resp, err)
	}
	defer resp.Body.Close()
	var body struct {
		Session struct {
			ID string `json:"id"`
		} `json:"session"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || body.Session.ID == "" {
		t.Fatalf("decode create session response: body=%+v err=%v", body, err)
	}
	return body.Session.ID
}

func restSendMessage(t *testing.T, baseURL, sessionID, text string) string {
	t.Helper()
	resp, err := http.Post(
		baseURL+"/api/sessions/"+sessionID+"/messages",
		"application/json",
		bytes.NewBufferString(fmt.Sprintf(`{"text":%q}`, text)),
	)
	if err != nil || resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST %s/api/sessions/%s/messages: resp=%v err=%v", baseURL, sessionID, resp, err)
	}
	defer resp.Body.Close()
	var body struct {
		TurnID string `json:"turnId"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || body.TurnID == "" {
		t.Fatalf("decode send message response: body=%+v err=%v", body, err)
	}
	return body.TurnID
}

func percentileDuration(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	cp := slices.Clone(samples)
	slices.Sort(cp)
	idx := int(float64(len(cp)-1) * p)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

func TestMultiInstanceKeplerdSharedPostgresE2E(t *testing.T) {
	dsn := os.Getenv("KEPLER_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set KEPLER_TEST_DATABASE_URL to run 2-instance keplerd PostgreSQL E2E tests")
	}

	ctx := context.Background()
	adminPool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(adminPool.Close)

	instA := startPGKeplerdInstance(t, "keplerd-A", dsn)
	instB := startPGKeplerdInstance(t, "keplerd-B", dsn)
	if instA.baseURL == instB.baseURL {
		t.Fatalf("expected distinct addresses for instA and instB, got %s", instA.baseURL)
	}

	resetDB := func(t *testing.T) {
		t.Helper()
		if _, err := adminPool.Exec(ctx, `TRUNCATE TABLE events, tasks, sessions, workers CASCADE`); err != nil {
			t.Fatalf("TRUNCATE: %v", err)
		}
	}

	t.Run("WorkerOnInstanceA_SSEOnInstanceB_RealtimeAndLatencyP99", func(t *testing.T) {
		resetDB(t)

		if _, err := instA.workerClient.RegisterWorker(ctx, &keplerv1.RegisterWorkerRequest{
			WorkerId:     "worker-a",
			Runtime:      "kepler-harness-ts",
			Version:      "0.2.0",
			Capabilities: []string{"default"},
		}); err != nil {
			t.Fatalf("RegisterWorker on A: %v", err)
		}

		// Create session & open SSE on Instance B before submitting any messages.
		sessID := restCreateSession(t, instB.baseURL, "multi-inst-agent")
		sseCtx, cancelSSE := context.WithCancel(ctx)
		defer cancelSSE()
		frames, errCh := openSSEStream(t, sseCtx, instB.baseURL+"/api/sessions/"+sessID+"/events?since=0", "")

		// Drain initial status=idle frame.
		waitSSEFrame(t, frames, errCh, 2*time.Second, func(f multiSSEFrame) bool {
			return f.Event == "status" && f.Data["status"] == "idle"
		})

		// Submit message on Instance B -> verify SSE on B receives user event seq=1 + status=running.
		turnID := restSendMessage(t, instB.baseURL, sessID, "cross-instance realtime benchmark")
		waitSSEFrame(t, frames, errCh, 2*time.Second, func(f multiSSEFrame) bool {
			return f.Event == "event" && f.ID == 1 && f.Data["type"] == "user"
		})
		waitSSEFrame(t, frames, errCh, 2*time.Second, func(f multiSSEFrame) bool {
			return f.Event == "status" && f.Data["status"] == "running"
		})

		// Worker connected to Instance A acquires the task created on Instance B.
		acqResp, err := instA.workerClient.AcquireTask(ctx, &keplerv1.AcquireTaskRequest{
			WorkerId:      "worker-a",
			WaitTimeoutMs: 2000,
		})
		if err != nil || acqResp.GetTask() == nil {
			t.Fatalf("AcquireTask on A: resp=%v err=%v", acqResp, err)
		}
		task := acqResp.GetTask()
		if task.GetSessionId() != sessID || task.GetTurnId() != turnID {
			t.Fatalf("unexpected acquired task: %+v", task)
		}

		// Stream 50 sequential events from Worker on Instance A and measure real-time delivery latency on Instance B SSE.
		const sampleCount = 50
		e2eLatencies := make([]time.Duration, 0, sampleCount)
		propLatencies := make([]time.Duration, 0, sampleCount)
		for i := 1; i <= sampleCount; i++ {
			wantSeq := int64(i + 1)
			wantText := fmt.Sprintf("event-%02d", i)

			tStart := time.Now()
			appendResp, err := instA.workerClient.AppendEvents(ctx, &keplerv1.AppendEventsRequest{
				SessionId: sessID,
				LeaseId:   task.GetLease().GetLeaseId(),
				Epoch:     task.GetLease().GetEpoch(),
				Events: []*keplerv1.SessionEvent{{
					TurnId: turnID,
					Payload: &keplerv1.SessionEvent_Assistant{
						Assistant: &keplerv1.AssistantEvent{Text: wantText},
					},
				}},
			})
			tCommitted := time.Now()
			if err != nil || appendResp.GetLastSeq() != wantSeq {
				t.Fatalf("AppendEvents #%d on A: resp=%v err=%v", i, appendResp, err)
			}

			frame := waitSSEFrame(t, frames, errCh, 2*time.Second, func(f multiSSEFrame) bool {
				return f.Event == "event"
			})
			if frame.ID != wantSeq || frame.Data["text"] != wantText {
				t.Fatalf("SSE frame #%d mismatch: got id=%d data=%v, want id=%d text=%q", i, frame.ID, frame.Data, wantSeq, wantText)
			}

			e2eLatencies = append(e2eLatencies, frame.ReceivedAt.Sub(tStart))
			prop := frame.ReceivedAt.Sub(tCommitted)
			if prop < 0 {
				prop = 0
			}
			propLatencies = append(propLatencies, prop)
		}

		// Finish turn on Instance A -> verify Instance B SSE receives turn-ended + status=idle in real time.
		finalSeq := int64(sampleCount + 2)
		if _, err := instA.workerClient.AppendEvents(ctx, &keplerv1.AppendEventsRequest{
			SessionId: sessID,
			LeaseId:   task.GetLease().GetLeaseId(),
			Epoch:     task.GetLease().GetEpoch(),
			Events: []*keplerv1.SessionEvent{{
				TurnId: turnID,
				Payload: &keplerv1.SessionEvent_TurnEnded{
					TurnEnded: &keplerv1.TurnEndedEvent{Status: keplerv1.TurnStatus_TURN_STATUS_COMPLETED},
				},
			}},
		}); err != nil {
			t.Fatalf("AppendEvents(turn-ended) on A: %v", err)
		}
		if _, err := instA.workerClient.CompleteTask(ctx, &keplerv1.CompleteTaskRequest{
			TaskId:  task.GetTaskId(),
			LeaseId: task.GetLease().GetLeaseId(),
			Epoch:   task.GetLease().GetEpoch(),
		}); err != nil {
			t.Fatalf("CompleteTask on A: %v", err)
		}

		waitSSEFrame(t, frames, errCh, 2*time.Second, func(f multiSSEFrame) bool {
			return f.Event == "event" && f.ID == finalSeq && f.Data["type"] == "turn-ended"
		})
		waitSSEFrame(t, frames, errCh, 2*time.Second, func(f multiSSEFrame) bool {
			return f.Event == "status" && f.Data["status"] == "idle"
		})

		p50 := percentileDuration(e2eLatencies, 0.50)
		p95 := percentileDuration(e2eLatencies, 0.95)
		p99 := percentileDuration(e2eLatencies, 0.99)
		maxLat := percentileDuration(e2eLatencies, 1.0)
		propP99 := percentileDuration(propLatencies, 0.99)
		t.Logf("Cross-instance SSE latency (n=%d, Worker@A -> PG LISTEN/NOTIFY -> SSE@B): e2e p50=%v p95=%v p99=%v max=%v | post-commit p99=%v",
			sampleCount, p50, p95, p99, maxLat, propP99)

		if p99 > 250*time.Millisecond {
			t.Fatalf("cross-instance SSE e2e P99 = %v exceeded 250ms budget", p99)
		}
	})

	t.Run("LastEventIDReplayAndLiveResumeAcrossInstances", func(t *testing.T) {
		resetDB(t)

		sessID := restCreateSession(t, instA.baseURL, "resume-agent")
		turnID := restSendMessage(t, instA.baseURL, sessID, "first message")
		acqResp, err := instA.workerClient.AcquireTask(ctx, &keplerv1.AcquireTaskRequest{
			WorkerId:      "worker-resume",
			WaitTimeoutMs: 2000,
		})
		if err != nil || acqResp.GetTask() == nil {
			t.Fatalf("AcquireTask: resp=%v err=%v", acqResp, err)
		}
		task := acqResp.GetTask()

		appendMsg := func(text string) {
			t.Helper()
			if _, err := instA.workerClient.AppendEvents(ctx, &keplerv1.AppendEventsRequest{
				SessionId: sessID,
				LeaseId:   task.GetLease().GetLeaseId(),
				Epoch:     task.GetLease().GetEpoch(),
				Events: []*keplerv1.SessionEvent{{
					TurnId:  turnID,
					Payload: &keplerv1.SessionEvent_Assistant{Assistant: &keplerv1.AssistantEvent{Text: text}},
				}},
			}); err != nil {
				t.Fatalf("AppendEvents(%q): %v", text, err)
			}
		}

		appendMsg("msg-2")
		appendMsg("msg-3")

		// Phase 1: SSE client connects to Instance B, receives seq 1..3, then disconnects.
		ctx1, cancel1 := context.WithCancel(ctx)
		frames1, errCh1 := openSSEStream(t, ctx1, instB.baseURL+"/api/sessions/"+sessID+"/events?since=0", "")
		var seenPhase1 []int64
		for len(seenPhase1) < 3 {
			f := waitSSEFrame(t, frames1, errCh1, 2*time.Second, func(f multiSSEFrame) bool { return f.Event == "event" })
			seenPhase1 = append(seenPhase1, f.ID)
		}
		cancel1()
		if !slices.Equal(seenPhase1, []int64{1, 2, 3}) {
			t.Fatalf("phase 1 seqs = %v, want [1 2 3]", seenPhase1)
		}

		// While disconnected, Worker on Instance A appends seq=4 and seq=5.
		appendMsg("offline-4")
		appendMsg("offline-5")

		// Phase 2: Reconnect SSE on Instance B with Last-Event-ID: 3.
		ctx2, cancel2 := context.WithCancel(ctx)
		defer cancel2()
		frames2, errCh2 := openSSEStream(t, ctx2, instB.baseURL+"/api/sessions/"+sessID+"/events", "3")

		// Must replay ONLY seq=4 and seq=5, never re-sending <= 3.
		var replayed []int64
		for len(replayed) < 2 {
			f := waitSSEFrame(t, frames2, errCh2, 2*time.Second, func(f multiSSEFrame) bool { return f.Event == "event" })
			if f.ID <= 3 {
				t.Fatalf("Last-Event-ID=3 must not replay seq=%d", f.ID)
			}
			replayed = append(replayed, f.ID)
		}
		if !slices.Equal(replayed, []int64{4, 5}) {
			t.Fatalf("replayed seqs = %v, want [4 5]", replayed)
		}

		// Now append live seq=6 on Instance A and complete task on Instance B (stateless cross-instance RPC!).
		if _, err := instA.workerClient.AppendEvents(ctx, &keplerv1.AppendEventsRequest{
			SessionId: sessID,
			LeaseId:   task.GetLease().GetLeaseId(),
			Epoch:     task.GetLease().GetEpoch(),
			Events: []*keplerv1.SessionEvent{{
				TurnId: turnID,
				Payload: &keplerv1.SessionEvent_TurnEnded{
					TurnEnded: &keplerv1.TurnEndedEvent{Status: keplerv1.TurnStatus_TURN_STATUS_COMPLETED},
				},
			}},
		}); err != nil {
			t.Fatalf("AppendEvents(seq=6): %v", err)
		}
		if _, err := instB.workerClient.CompleteTask(ctx, &keplerv1.CompleteTaskRequest{
			TaskId:  task.GetTaskId(),
			LeaseId: task.GetLease().GetLeaseId(),
			Epoch:   task.GetLease().GetEpoch(),
		}); err != nil {
			t.Fatalf("CompleteTask on B (stateless cross-instance): %v", err)
		}

		live6 := waitSSEFrame(t, frames2, errCh2, 2*time.Second, func(f multiSSEFrame) bool {
			return f.Event == "event"
		})
		if live6.ID != 6 || live6.Data["type"] != "turn-ended" {
			t.Fatalf("expected live seq=6 turn-ended, got %+v", live6)
		}
		waitSSEFrame(t, frames2, errCh2, 2*time.Second, func(f multiSSEFrame) bool {
			return f.Event == "status" && f.Data["status"] == "idle"
		})
	})

	t.Run("MultiInstanceWorkerHeartbeatSchedulingAndCancel", func(t *testing.T) {
		resetDB(t)

		// 1. Register & heartbeat workers across both instances and verify shared visibility.
		if _, err := instA.workerClient.RegisterWorker(ctx, &keplerv1.RegisterWorkerRequest{
			WorkerId:     "wk-A",
			Runtime:      "kepler-harness-ts",
			Version:      "0.2.0",
			Capabilities: []string{"default"},
		}); err != nil {
			t.Fatalf("RegisterWorker(wk-A on A): %v", err)
		}
		if _, err := instB.workerClient.RegisterWorker(ctx, &keplerv1.RegisterWorkerRequest{
			WorkerId:     "wk-B",
			Runtime:      "kepler-harness-ts",
			Version:      "0.2.0",
			Capabilities: []string{"default"},
		}); err != nil {
			t.Fatalf("RegisterWorker(wk-B on B): %v", err)
		}
		if _, err := instA.workerClient.Heartbeat(ctx, &keplerv1.HeartbeatRequest{WorkerId: "wk-A", ActiveTasks: 1}); err != nil {
			t.Fatalf("Heartbeat(wk-A on A): %v", err)
		}
		if _, err := instB.workerClient.Heartbeat(ctx, &keplerv1.HeartbeatRequest{WorkerId: "wk-B", ActiveTasks: 2}); err != nil {
			t.Fatalf("Heartbeat(wk-B on B): %v", err)
		}

		type workerRow struct {
			ID          string `json:"id"`
			Status      string `json:"status"`
			ActiveTasks int32  `json:"activeTasks"`
		}
		fetchWorkers := func(baseURL string) map[string]workerRow {
			resp, err := http.Get(baseURL + "/api/v1/workers")
			if err != nil || resp.StatusCode != http.StatusOK {
				t.Fatalf("GET %s/api/v1/workers: resp=%v err=%v", baseURL, resp, err)
			}
			defer resp.Body.Close()
			var body struct {
				Workers []workerRow `json:"workers"`
			}
			if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
				t.Fatalf("decode workers from %s: %v", baseURL, err)
			}
			out := make(map[string]workerRow, len(body.Workers))
			for _, w := range body.Workers {
				out[w.ID] = w
			}
			return out
		}

		for _, inst := range []*keplerdTestInstance{instA, instB} {
			ws := fetchWorkers(inst.baseURL)
			if len(ws) != 2 || ws["wk-A"].Status != "online" || ws["wk-A"].ActiveTasks != 1 || ws["wk-B"].Status != "online" || ws["wk-B"].ActiveTasks != 2 {
				t.Fatalf("workers view on %s = %+v, want wk-A(online,1) & wk-B(online,2)", inst.name, ws)
			}
		}

		// Cross-instance heartbeat: wk-A sends Heartbeat to Instance B -> visible on Instance A.
		if _, err := instB.workerClient.Heartbeat(ctx, &keplerv1.HeartbeatRequest{WorkerId: "wk-A", ActiveTasks: 0}); err != nil {
			t.Fatalf("Heartbeat(wk-A on B): %v", err)
		}
		if got := fetchWorkers(instA.baseURL)["wk-A"].ActiveTasks; got != 0 {
			t.Fatalf("wk-A activeTasks on A after cross-instance heartbeat on B = %d, want 0", got)
		}

		// 2. Concurrent multi-instance scheduling: 12 tasks alternating submission across A & B,
		//    claimed concurrently by wk-A (connected to A) and wk-B (connected to B) via SKIP LOCKED.
		const totalTasks = 12
		sessionIDs := make([]string, totalTasks)
		for i := range totalTasks {
			target := instA.baseURL
			if i%2 == 1 {
				target = instB.baseURL
			}
			sid := restCreateSession(t, target, "sched-agent")
			restSendMessage(t, target, sid, fmt.Sprintf("job-%02d", i))
			sessionIDs[i] = sid
		}

		var (
			claimedMu    sync.Mutex
			claimedTasks = make(map[string]string) // taskID -> workerID
			byWorker     = make(map[string]int)
			completed    atomic.Int32
			workerErrs   = make(chan error, 4)
		)
		runWorkerLoop := func(workerID string, inst *keplerdTestInstance) {
			for completed.Load() < totalTasks {
				acq, err := inst.workerClient.AcquireTask(ctx, &keplerv1.AcquireTaskRequest{
					WorkerId:      workerID,
					WaitTimeoutMs: 250,
				})
				if err != nil {
					workerErrs <- fmt.Errorf("%s AcquireTask: %w", workerID, err)
					return
				}
				task := acq.GetTask()
				if task == nil {
					continue
				}
				claimedMu.Lock()
				if prev, dup := claimedTasks[task.GetTaskId()]; dup {
					claimedMu.Unlock()
					workerErrs <- fmt.Errorf("duplicate task claim: task %s claimed by both %s and %s", task.GetTaskId(), prev, workerID)
					return
				}
				claimedTasks[task.GetTaskId()] = workerID
				byWorker[workerID]++
				claimedMu.Unlock()

				// Brief simulated work so both instances actively share the queue.
				time.Sleep(15 * time.Millisecond)

				if _, err := inst.workerClient.AppendEvents(ctx, &keplerv1.AppendEventsRequest{
					SessionId: task.GetSessionId(),
					LeaseId:   task.GetLease().GetLeaseId(),
					Epoch:     task.GetLease().GetEpoch(),
					Events: []*keplerv1.SessionEvent{
						{TurnId: task.GetTurnId(), Payload: &keplerv1.SessionEvent_Assistant{Assistant: &keplerv1.AssistantEvent{Text: "done-by-" + workerID}}},
						{TurnId: task.GetTurnId(), Payload: &keplerv1.SessionEvent_TurnEnded{TurnEnded: &keplerv1.TurnEndedEvent{Status: keplerv1.TurnStatus_TURN_STATUS_COMPLETED}}},
					},
				}); err != nil {
					workerErrs <- fmt.Errorf("%s AppendEvents(%s): %w", workerID, task.GetTaskId(), err)
					return
				}
				if _, err := inst.workerClient.CompleteTask(ctx, &keplerv1.CompleteTaskRequest{
					TaskId:  task.GetTaskId(),
					LeaseId: task.GetLease().GetLeaseId(),
					Epoch:   task.GetLease().GetEpoch(),
				}); err != nil {
					workerErrs <- fmt.Errorf("%s CompleteTask(%s): %w", workerID, task.GetTaskId(), err)
					return
				}
				completed.Add(1)
			}
		}

		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); runWorkerLoop("wk-A", instA) }()
		go func() { defer wg.Done(); runWorkerLoop("wk-B", instB) }()
		wg.Wait()
		close(workerErrs)
		for err := range workerErrs {
			t.Fatal(err)
		}

		if len(claimedTasks) != totalTasks {
			t.Fatalf("claimed unique tasks = %d, want %d", len(claimedTasks), totalTasks)
		}
		if byWorker["wk-A"] == 0 || byWorker["wk-B"] == 0 {
			t.Fatalf("expected both multi-instance workers to claim tasks, got distribution: %+v", byWorker)
		}
		t.Logf("Multi-instance scheduling distribution across 2 keplerd instances (total=%d): %+v", totalTasks, byWorker)

		for _, sid := range sessionIDs {
			got, err := instB.sessionClient.GetSession(ctx, &keplerv1.GetSessionRequest{SessionId: sid})
			if err != nil {
				t.Fatalf("GetSession(%s): %v", sid, err)
			}
			if got.GetSession().GetStatus() != keplerv1.SessionStatus_SESSION_STATUS_IDLE || len(got.GetEvents()) != 3 {
				t.Fatalf("session %s state = %v events=%d, want IDLE & 3 events", sid, got.GetSession().GetStatus(), len(got.GetEvents()))
			}
		}

		// 3. Cross-instance cancel: task leased by wk-A on Instance A, cancelled via REST on Instance B.
		cancelSessID := restCreateSession(t, instA.baseURL, "cancel-multi-agent")
		restSendMessage(t, instA.baseURL, cancelSessID, "long running job")
		acqCancel, err := instA.workerClient.AcquireTask(ctx, &keplerv1.AcquireTaskRequest{
			WorkerId:      "wk-A",
			WaitTimeoutMs: 2000,
		})
		if err != nil || acqCancel.GetTask() == nil {
			t.Fatalf("AcquireTask(cancel): resp=%v err=%v", acqCancel, err)
		}
		cancelTask := acqCancel.GetTask()

		sseCancelCtx, stopCancelSSE := context.WithCancel(ctx)
		defer stopCancelSSE()
		cancelFrames, cancelErrCh := openSSEStream(t, sseCancelCtx, instB.baseURL+"/api/sessions/"+cancelSessID+"/events?since=1", "")
		waitSSEFrame(t, cancelFrames, cancelErrCh, 2*time.Second, func(f multiSSEFrame) bool {
			return f.Event == "status" && f.Data["status"] == "running"
		})

		cancelResp, err := http.Post(instB.baseURL+"/api/sessions/"+cancelSessID+"/cancel", "application/json", nil)
		if err != nil || cancelResp.StatusCode != http.StatusAccepted {
			t.Fatalf("POST cancel on B: resp=%v err=%v", cancelResp, err)
		}
		cancelResp.Body.Close()

		waitSSEFrame(t, cancelFrames, cancelErrCh, 2*time.Second, func(f multiSSEFrame) bool {
			return f.Event == "event" && f.Data["type"] == "turn-ended" && f.Data["status"] == "cancelled"
		})
		waitSSEFrame(t, cancelFrames, cancelErrCh, 2*time.Second, func(f multiSSEFrame) bool {
			return f.Event == "status" && f.Data["status"] == "idle"
		})

		renewResp, err := instA.workerClient.RenewLease(ctx, &keplerv1.RenewLeaseRequest{
			TaskId:  cancelTask.GetTaskId(),
			LeaseId: cancelTask.GetLease().GetLeaseId(),
			Epoch:   cancelTask.GetLease().GetEpoch(),
		})
		if err != nil || !renewResp.GetCancelRequested() {
			t.Fatalf("RenewLease on A after cancel on B: resp=%+v err=%v", renewResp, err)
		}
		hbResp, err := instA.workerClient.Heartbeat(ctx, &keplerv1.HeartbeatRequest{WorkerId: "wk-A", ActiveTasks: 1})
		if err != nil || !slices.Contains(hbResp.GetCancelTaskIds(), cancelTask.GetTaskId()) {
			t.Fatalf("Heartbeat on A after cancel on B: resp=%+v err=%v", hbResp, err)
		}
		_, appendErr := instA.workerClient.AppendEvents(ctx, &keplerv1.AppendEventsRequest{
			SessionId: cancelSessID,
			LeaseId:   cancelTask.GetLease().GetLeaseId(),
			Epoch:     cancelTask.GetLease().GetEpoch(),
			Events: []*keplerv1.SessionEvent{{
				TurnId:  cancelTask.GetTurnId(),
				Payload: &keplerv1.SessionEvent_Assistant{Assistant: &keplerv1.AssistantEvent{Text: "late write"}},
			}},
		})
		if connect.CodeOf(appendErr) != connect.CodeCanceled {
			t.Fatalf("AppendEvents on A after cancel on B code=%v (err=%v), want CodeCanceled", connect.CodeOf(appendErr), appendErr)
		}
	})

	t.Run("CrossInstanceConnectRPCStreamEvents", func(t *testing.T) {
		resetDB(t)

		created, err := instB.sessionClient.CreateSession(ctx, &keplerv1.CreateSessionRequest{AgentId: "rpc-stream-agent"})
		if err != nil {
			t.Fatalf("CreateSession on B: %v", err)
		}
		sessID := created.GetSession().GetId()

		streamCtx, cancelStream := context.WithTimeout(ctx, 5*time.Second)
		defer cancelStream()
		stream, err := instB.sessionClient.StreamEvents(streamCtx, &keplerv1.StreamEventsRequest{
			SessionId: sessID,
			SinceSeq:  0,
		})
		if err != nil {
			t.Fatalf("StreamEvents on B: %v", err)
		}
		defer stream.Close()

		// Initial status=IDLE frame.
		f0, err := stream.Receive()
		if err != nil || f0.GetStatus().GetStatus() != keplerv1.SessionStatus_SESSION_STATUS_IDLE {
			t.Fatalf("initial frame = %+v, err=%v", f0, err)
		}

		// SendMessage on A -> StreamEvents on B receives user + RUNNING.
		sent, err := instA.sessionClient.SendMessage(ctx, &keplerv1.SendMessageRequest{
			SessionId: sessID,
			Text:      "rpc across instances",
		})
		if err != nil {
			t.Fatalf("SendMessage on A: %v", err)
		}
		acq, err := instA.workerClient.AcquireTask(ctx, &keplerv1.AcquireTaskRequest{
			WorkerId:      "wk-rpc",
			WaitTimeoutMs: 2000,
		})
		if err != nil || acq.GetTask() == nil {
			t.Fatalf("AcquireTask on A: resp=%v err=%v", acq, err)
		}
		task := acq.GetTask()
		if _, err := instA.workerClient.AppendEvents(ctx, &keplerv1.AppendEventsRequest{
			SessionId: sessID,
			LeaseId:   task.GetLease().GetLeaseId(),
			Epoch:     task.GetLease().GetEpoch(),
			Events: []*keplerv1.SessionEvent{
				{TurnId: sent.GetTurnId(), Payload: &keplerv1.SessionEvent_Assistant{Assistant: &keplerv1.AssistantEvent{Text: "rpc-live-reply"}}},
				{TurnId: sent.GetTurnId(), Payload: &keplerv1.SessionEvent_TurnEnded{TurnEnded: &keplerv1.TurnEndedEvent{Status: keplerv1.TurnStatus_TURN_STATUS_COMPLETED}}},
			},
		}); err != nil {
			t.Fatalf("AppendEvents on A: %v", err)
		}
		if _, err := instA.workerClient.CompleteTask(ctx, &keplerv1.CompleteTaskRequest{
			TaskId:  task.GetTaskId(),
			LeaseId: task.GetLease().GetLeaseId(),
			Epoch:   task.GetLease().GetEpoch(),
		}); err != nil {
			t.Fatalf("CompleteTask on A: %v", err)
		}

		var gotSeqs []int64
		gotFinalIdle := false
		for !gotFinalIdle {
			frame, err := stream.Receive()
			if err != nil {
				t.Fatalf("StreamEvents.Receive: %v", err)
			}
			if ev := frame.GetEvent(); ev != nil {
				gotSeqs = append(gotSeqs, ev.GetSeq())
			}
			if st := frame.GetStatus(); st != nil && st.GetStatus() == keplerv1.SessionStatus_SESSION_STATUS_IDLE && len(gotSeqs) == 3 {
				gotFinalIdle = true
			}
		}
		if !slices.Equal(gotSeqs, []int64{1, 2, 3}) {
			t.Fatalf("Connect-RPC StreamEvents seqs = %v, want [1 2 3]", gotSeqs)
		}
	})
}
