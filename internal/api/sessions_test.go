package api_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/api"
	"github.com/KailBug/Kepler/internal/runtime"
	"github.com/KailBug/Kepler/internal/runtime/memory"
)

type sseFrame struct {
	ID    string
	Event string
	Data  map[string]any
}

func readSSEUntil(t *testing.T, url, lastEventID string, stop func(sseFrame) bool) []sseFrame {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("SSE GET: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want 200", resp.StatusCode)
	}

	var frames []sseFrame
	var cur sseFrame
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if cur.Event != "" {
				frames = append(frames, cur)
				if stop(cur) {
					return frames
				}
				cur = sseFrame{}
			}
			continue
		}
		if strings.HasPrefix(line, "id: ") {
			cur.ID = strings.TrimPrefix(line, "id: ")
		} else if strings.HasPrefix(line, "event: ") {
			cur.Event = strings.TrimPrefix(line, "event: ")
		} else if strings.HasPrefix(line, "data: ") {
			var m map[string]any
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &m); err != nil {
				t.Fatalf("unmarshal SSE data: %v", err)
			}
			cur.Data = m
		}
	}
	return frames
}

func TestSessionRESTAndSSE(t *testing.T) {
	store := memory.New()
	notifier := runtime.NewLocalNotifier()
	srv := api.NewServer("127.0.0.1:0", func() []string { return []string{"runtime", "api"} }, nil)
	api.MountSessionRoutes(srv.Mux(), api.SessionRoutesOptions{
		Store:    store,
		Notifier: notifier,
	})
	ts := httptest.NewServer(srv.Mux())
	defer ts.Close()

	// 1. POST /api/sessions
	resp, err := http.Post(ts.URL+"/api/sessions", "application/json", bytes.NewBufferString(`{"agentId":"demo"}`))
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /api/sessions: resp=%v err=%v", resp, err)
	}
	var createBody struct {
		Session struct {
			ID string `json:"id"`
		} `json:"session"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&createBody)
	resp.Body.Close()
	sessID := createBody.Session.ID

	// 2. POST /api/sessions/{id}/messages -> 202
	resp, err = http.Post(ts.URL+"/api/sessions/"+sessID+"/messages", "application/json", bytes.NewBufferString(`{"text":"hello sse"}`))
	if err != nil || resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST messages: resp=%v err=%v", resp, err)
	}
	resp.Body.Close()

	// 3. Simulate worker appending seq=2 while SSE client is connected with Last-Event-ID=1
	go func() {
		time.Sleep(40 * time.Millisecond)
		ctx := context.Background()
		acq, err := store.AcquireTask(ctx, "w1", 10*time.Second)
		if err != nil || acq == nil {
			return
		}
		_, _ = store.AppendEvents(ctx, sessID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch, []runtime.Event{{
			TurnID:  acq.Task.TurnID,
			Type:    "assistant",
			Payload: json.RawMessage(`{"text":"world"}`),
		}})
		notifier.Notify(sessID)
		_ = store.CompleteTask(ctx, acq.Task.ID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch)
		notifier.Notify(sessID)
	}()

	frames := readSSEUntil(t, ts.URL+"/api/sessions/"+sessID+"/events", "1", func(f sseFrame) bool {
		return f.Event == "status" && f.Data["status"] == "idle"
	})

	var gotAssistant bool
	for _, f := range frames {
		if f.Event == "event" {
			if f.ID == "1" {
				t.Fatalf("Last-Event-ID=1 should not replay seq 1, got %+v", f)
			}
			if f.ID == "2" && f.Data["type"] == "assistant" && f.Data["text"] == "world" {
				gotAssistant = true
			}
		}
	}
	if !gotAssistant {
		t.Fatalf("expected live assistant event seq=2, got frames: %+v", frames)
	}
}

func TestSessionAndTaskCancelRESTAndSSE(t *testing.T) {
	store := memory.New()
	notifier := runtime.NewLocalNotifier()
	srv := api.NewServer("127.0.0.1:0", func() []string { return []string{"runtime", "api"} }, nil)
	api.MountSessionRoutes(srv.Mux(), api.SessionRoutesOptions{
		Store:    store,
		Notifier: notifier,
	})
	ts := httptest.NewServer(srv.Mux())
	defer ts.Close()

	sess, err := store.CreateSession(context.Background(), "demo-cancel")
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	_, _, task, err := store.SubmitUserMessage(context.Background(), sess.ID, "task to be cancelled")
	if err != nil {
		t.Fatalf("SubmitUserMessage: %v", err)
	}
	acq, err := store.AcquireTask(context.Background(), "w-rest", 10*time.Second)
	if err != nil || acq == nil {
		t.Fatalf("AcquireTask: acq=%v err=%v", acq, err)
	}

	// Trigger POST /api/sessions/{id}/cancel while SSE is listening from seq=1.
	go func() {
		time.Sleep(40 * time.Millisecond)
		resp, err := http.Post(ts.URL+"/api/sessions/"+sess.ID+"/cancel", "application/json", nil)
		if err == nil {
			resp.Body.Close()
		}
	}()

	frames := readSSEUntil(t, ts.URL+"/api/sessions/"+sess.ID+"/events", "1", func(f sseFrame) bool {
		return f.Event == "status" && f.Data["status"] == "idle"
	})
	var gotCancelled bool
	for _, f := range frames {
		if f.Event == "event" && f.Data["type"] == "turn-ended" && f.Data["status"] == "cancelled" {
			gotCancelled = true
		}
	}
	if !gotCancelled {
		t.Fatalf("expected turn-ended(cancelled) SSE frame, got %+v", frames)
	}

	lease, err := store.RenewLease(context.Background(), task.ID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch, 10*time.Second)
	if err != nil || !lease.CancelRequested {
		t.Fatalf("expected CancelRequested=true on RenewLease after REST cancel, got lease=%+v err=%v", lease, err)
	}

	// Also verify POST /api/tasks/{id}/cancel on a second task.
	_, _, task2, err := store.SubmitUserMessage(context.Background(), sess.ID, "cancel by task ID")
	if err != nil {
		t.Fatalf("SubmitUserMessage(2): %v", err)
	}
	resp, err := http.Post(ts.URL+"/api/tasks/"+task2.ID+"/cancel", "application/json", nil)
	if err != nil || resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /api/tasks/{id}/cancel: resp=%v err=%v", resp, err)
	}
	resp.Body.Close()
	gotTask2, err := store.GetTask(context.Background(), task2.ID)
	if err != nil || gotTask2.Status != runtime.TaskStatusCancelled {
		t.Fatalf("expected task2 cancelled, got %+v err=%v", gotTask2, err)
	}
}

func TestStatusEndpointExposesSandboxPoolStats(t *testing.T) {
	srv := api.NewServer("127.0.0.1:0", func() []string { return []string{"telemetry", "runtime", "gateway", "api"} }, nil)
	ts := httptest.NewServer(srv.Mux())
	defer ts.Close()

	// Without provider -> sandboxPool field omitted.
	resp, err := http.Get(ts.URL + "/api/v1/status")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/status (no pool): resp=%v err=%v", resp, err)
	}
	var body1 map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&body1)
	resp.Body.Close()
	if _, exists := body1["sandboxPool"]; exists {
		t.Fatalf("expected sandboxPool omitted when unset, got %+v", body1)
	}

	// With provider -> sandboxPool snapshot rendered cleanly.
	srv.SetSandboxPoolStatsProvider(func() any {
		return map[string]any{
			"idle":             2,
			"inUse":            1,
			"hitRate":          0.9,
			"avgWarmLatencyMs": 512.5,
		}
	})
	resp, err = http.Get(ts.URL + "/api/v1/status")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/status (with pool): resp=%v err=%v", resp, err)
	}
	var body2 struct {
		SandboxPool map[string]any `json:"sandboxPool"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&body2)
	resp.Body.Close()
	if body2.SandboxPool["idle"] != float64(2) || body2.SandboxPool["hitRate"] != float64(0.9) || body2.SandboxPool["avgWarmLatencyMs"] != float64(512.5) {
		t.Fatalf("unexpected sandboxPool payload: %+v", body2.SandboxPool)
	}
}
