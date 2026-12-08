package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/gateway"
)

func postRPC(t *testing.T, url string, headers map[string]string, body any) (*http.Response, map[string]any) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal rpc: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()

	var decoded map[string]any
	if resp.StatusCode == http.StatusOK || resp.StatusCode >= 400 {
		_ = json.NewDecoder(resp.Body).Decode(&decoded)
	}
	return resp, decoded
}

func TestMCPStreamableHTTPIdempotencyAndAudit(t *testing.T) {
	gw := gateway.New(gateway.NewMemoryStore())
	gw.AddSecret("sk-super-secret-9999")

	var executions atomic.Int32
	if err := gw.Register(gateway.Tool{
		Metadata: gateway.ToolMetadata{
			Name:            "charge_credit",
			Description:     "Simulated billing tool with side effects",
			InputSchema:     json.RawMessage(`{"type":"object","properties":{"amount":{"type":"number"}},"required":["amount"]}`),
			RequireApproval: true,
		},
		Handler: func(_ context.Context, call gateway.CallContext, args json.RawMessage) (gateway.CallResult, error) {
			n := executions.Add(1)
			return gateway.CallResult{
				Content: "charged#" + string(rune('0'+n)) + " leak=sk-super-secret-9999 session=" + call.SessionID,
			}, nil
		},
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	mux := http.NewServeMux()
	mux.Handle("/mcp", gw.MCPHandler())
	mux.Handle("GET /api/v1/audit", gw.AuditHandler())
	ts := httptest.NewServer(mux)
	defer ts.Close()

	// 1. initialize handshake
	resp, body := postRPC(t, ts.URL+"/mcp", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": "2025-03-26"},
	})
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Mcp-Session-Id") == "" {
		t.Fatalf("initialize failed: status=%d headers=%v body=%v", resp.StatusCode, resp.Header, body)
	}

	// 2. notifications/initialized -> 202 Accepted
	resp, _ = postRPC(t, ts.URL+"/mcp", nil, map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/initialized",
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("notification status = %d, want 202", resp.StatusCode)
	}

	// 3. tools/list includes requireApproval metadata
	_, listBody := postRPC(t, ts.URL+"/mcp", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/list",
	})
	tools := listBody["result"].(map[string]any)["tools"].([]any)
	if len(tools) != 1 {
		t.Fatalf("expected 1 tool, got %v", tools)
	}
	toolMeta := tools[0].(map[string]any)
	if toolMeta["name"] != "charge_credit" || toolMeta["_meta"].(map[string]any)["requireApproval"] != true {
		t.Fatalf("unexpected tool metadata: %v", toolMeta)
	}

	// 4. First tools/call executes handler once and redacts secret
	headers := map[string]string{
		"Idempotency-Key":      "sess-1:call-1",
		"X-Kepler-Session-Id":  "sess-1",
		"X-Kepler-Turn-Id":     "turn-1",
		"X-Kepler-Tool-Call-Id": "call-1",
	}
	_, call1 := postRPC(t, ts.URL+"/mcp", headers, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params":  map[string]any{"name": "charge_credit", "arguments": map[string]any{"amount": 100}},
	})
	text1 := call1["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if strings.Contains(text1, "sk-super-secret-9999") || !strings.Contains(text1, "[REDACTED]") {
		t.Fatalf("secret not redacted in tool output: %q", text1)
	}
	if executions.Load() != 1 {
		t.Fatalf("executions = %d, want 1", executions.Load())
	}

	// 5. Duplicate tools/call with same Idempotency-Key MUST return cached result without re-executing!
	_, call2 := postRPC(t, ts.URL+"/mcp", headers, map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params":  map[string]any{"name": "charge_credit", "arguments": map[string]any{"amount": 100}},
	})
	text2 := call2["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if text2 != text1 || executions.Load() != 1 {
		t.Fatalf("idempotency failed: executions=%d text1=%q text2=%q", executions.Load(), text1, text2)
	}

	// 6. Audit logs contain both the "ok" and "cached" entries with zero plaintext secrets
	auditResp, err := http.Get(ts.URL + "/api/v1/audit?sessionId=sess-1")
	if err != nil || auditResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/audit: resp=%v err=%v", auditResp, err)
	}
	defer auditResp.Body.Close()
	var auditBody struct {
		Entries []gateway.AuditEntry `json:"entries"`
	}
	if err := json.NewDecoder(auditResp.Body).Decode(&auditBody); err != nil {
		t.Fatalf("decode audit: %v", err)
	}
	if len(auditBody.Entries) != 2 {
		t.Fatalf("expected 2 audit entries, got %d", len(auditBody.Entries))
	}
	if auditBody.Entries[0].Status != "cached" || auditBody.Entries[1].Status != "ok" {
		t.Fatalf("unexpected audit statuses: %+v", auditBody.Entries)
	}
	for _, e := range auditBody.Entries {
		if strings.Contains(e.OutputPreview, "sk-super-secret-9999") {
			t.Fatalf("secret leaked in audit entry: %+v", e)
		}
	}
}

func TestGatewayIdempotencyInProgressAndAbort(t *testing.T) {
	store := gateway.NewMemoryStore()
	gw := gateway.New(store)

	started := make(chan struct{})
	release := make(chan struct{})
	_ = gw.Register(gateway.Tool{
		Metadata: gateway.ToolMetadata{Name: "slow_op"},
		Handler: func(_ context.Context, _ gateway.CallContext, _ json.RawMessage) (gateway.CallResult, error) {
			close(started)
			<-release
			return gateway.CallResult{Content: "done"}, nil
		},
	})

	done := make(chan error, 1)
	go func() {
		_, err := gw.CallTool(context.Background(), "slow_op", gateway.CallContext{IdempotencyKey: "k-concurrent"}, nil)
		done <- err
	}()
	<-started

	// Concurrent duplicate with same key must get ErrIdempotencyInProgress.
	if _, err := gw.CallTool(context.Background(), "slow_op", gateway.CallContext{IdempotencyKey: "k-concurrent"}, nil); !errors.Is(err, gateway.ErrIdempotencyInProgress) {
		t.Fatalf("expected ErrIdempotencyInProgress, got %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("first call failed: %v", err)
	}
}

func TestGatewayIdempotencyTakeoverFencingAndReaper(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	store := gateway.NewMemoryStore().
		WithClock(func() time.Time { return now }).
		WithLeaseTTL(30 * time.Second)
	gw := gateway.New(store)

	var runs atomic.Int32
	_ = gw.Register(gateway.Tool{
		Metadata: gateway.ToolMetadata{Name: "side_effect_op"},
		Handler: func(_ context.Context, call gateway.CallContext, _ json.RawMessage) (gateway.CallResult, error) {
			n := runs.Add(1)
			return gateway.CallResult{Content: "ok-epoch-" + string(rune('0'+call.LeaseEpoch)) + "-run-" + string(rune('0'+n))}, nil
		},
	})

	// 1. Simulate Worker 1 (epoch=1) crashing mid-execution leaving a hanging in_progress lock.
	_, acquired, err := store.BeginIdempotency(ctx, gateway.CallContext{
		IdempotencyKey: "sess-x:call-1",
		SessionID:      "sess-x",
		TurnID:         "turn-1",
		LeaseEpoch:     1,
	}, "side_effect_op")
	if err != nil || !acquired {
		t.Fatalf("BeginIdempotency(epoch=1): acquired=%v err=%v", acquired, err)
	}

	// While lock has NOT expired (actively executing), even epoch=2 must get ErrIdempotencyInProgress.
	now = now.Add(10 * time.Second)
	if _, err := gw.CallTool(ctx, "side_effect_op", gateway.CallContext{
		IdempotencyKey: "sess-x:call-1",
		LeaseEpoch:     2,
	}, nil); !errors.Is(err, gateway.ErrIdempotencyInProgress) {
		t.Fatalf("expected ErrIdempotencyInProgress before lock expiry, got %v", err)
	}

	// Advance past lock TTL -> lock is now hanging.
	now = now.Add(25 * time.Second)

	// Stale/same epoch=1 cannot re-acquire an epoched hanging lock.
	if _, err := gw.CallTool(ctx, "side_effect_op", gateway.CallContext{
		IdempotencyKey: "sess-x:call-1",
		LeaseEpoch:     1,
	}, nil); !errors.Is(err, gateway.ErrIdempotencyStaleEpoch) {
		t.Fatalf("expected ErrIdempotencyStaleEpoch for zombie epoch=1, got %v", err)
	}

	// Higher epoch=2 takes over via MCP Streamable HTTP (_meta.leaseEpoch) and completes cleanly.
	mux := http.NewServeMux()
	mux.Handle("/mcp", gw.MCPHandler())
	ts := httptest.NewServer(mux)
	defer ts.Close()

	resp, body := postRPC(t, ts.URL+"/mcp", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      10,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "side_effect_op",
			"arguments": map[string]any{},
			"_meta": map[string]any{
				"idempotencyKey": "sess-x:call-1",
				"sessionId":      "sess-x",
				"turnId":         "turn-1",
				"toolCallId":     "call-1",
				"leaseEpoch":     2,
			},
		},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("MCP takeover status=%d body=%v", resp.StatusCode, body)
	}
	text := body["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if text != "ok-epoch-2-run-1" || runs.Load() != 1 {
		t.Fatalf("unexpected takeover result: text=%q runs=%d", text, runs.Load())
	}

	// 2. Zombie Abort/Finish fencing: epoch=1 must not clobber epoch=2's active lock.
	_, acquired, err = store.BeginIdempotency(ctx, gateway.CallContext{
		IdempotencyKey: "sess-x:call-2",
		LeaseEpoch:     1,
	}, "side_effect_op")
	if err != nil || !acquired {
		t.Fatalf("BeginIdempotency(call-2, epoch=1): %v", err)
	}
	now = now.Add(35 * time.Second)
	_, acquired, err = store.BeginIdempotency(ctx, gateway.CallContext{
		IdempotencyKey: "sess-x:call-2",
		LeaseEpoch:     2,
	}, "side_effect_op")
	if err != nil || !acquired {
		t.Fatalf("BeginIdempotency(call-2, epoch=2 takeover): %v", err)
	}
	_ = store.AbortIdempotency(ctx, "sess-x:call-2", 1)
	_ = store.FinishIdempotency(ctx, "sess-x:call-2", 1, gateway.CallResult{Content: "zombie"})
	// Epoch 2 lock must still be active in_progress!
	if _, _, err := store.BeginIdempotency(ctx, gateway.CallContext{
		IdempotencyKey: "sess-x:call-2",
		LeaseEpoch:     2,
	}, "side_effect_op"); !errors.Is(err, gateway.ErrIdempotencyInProgress) {
		t.Fatalf("expected epoch=2 lock still in_progress after zombie abort/finish, got %v", err)
	}
	if err := store.FinishIdempotency(ctx, "sess-x:call-2", 2, gateway.CallResult{Content: "clean-v2"}); err != nil {
		t.Fatalf("FinishIdempotency(epoch=2): %v", err)
	}

	// 3. Background Reaper cleans up abandoned hanging in_progress locks while preserving completed ones.
	_, acquired, err = store.BeginIdempotency(ctx, gateway.CallContext{
		IdempotencyKey: "sess-x:orphan",
		LeaseEpoch:     1,
	}, "side_effect_op")
	if err != nil || !acquired {
		t.Fatalf("BeginIdempotency(orphan): %v", err)
	}
	now = now.Add(40 * time.Second)

	stopReaper := gw.StartReaper(ctx, 15*time.Millisecond, nil)
	defer stopReaper()

	deadline := time.Now().Add(500 * time.Millisecond)
	reapedOK := false
	for time.Now().Before(deadline) {
		// Once reaped, even epoch=1 can reserve "sess-x:orphan" fresh (since row was deleted).
		_, acq, err := store.BeginIdempotency(ctx, gateway.CallContext{
			IdempotencyKey: "sess-x:orphan",
			LeaseEpoch:     1,
		}, "side_effect_op")
		if err == nil && acq {
			reapedOK = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !reapedOK {
		t.Fatal("background reaper did not clean up expired hanging lock in time")
	}

	// Completed cache from step 2 must remain intact after reaper ran.
	cached, acquired, err := store.BeginIdempotency(ctx, gateway.CallContext{
		IdempotencyKey: "sess-x:call-2",
		LeaseEpoch:     3,
	}, "side_effect_op")
	if err != nil || acquired || cached == nil || cached.Content != "clean-v2" {
		t.Fatalf("completed cache corrupted by reaper: cached=%+v acquired=%v err=%v", cached, acquired, err)
	}
}

func TestGatewayActiveExecutionRenewsLockAgainstPrematureExpiry(t *testing.T) {
	store := gateway.NewMemoryStore().WithLeaseTTL(60 * time.Millisecond)
	gw := gateway.New(store).WithRenewInterval(15 * time.Millisecond)

	halfway := make(chan struct{})
	proceed := make(chan struct{})
	_ = gw.Register(gateway.Tool{
		Metadata: gateway.ToolMetadata{Name: "long_active_op"},
		Handler: func(_ context.Context, _ gateway.CallContext, _ json.RawMessage) (gateway.CallResult, error) {
			time.Sleep(110 * time.Millisecond) // Longer than initial 60ms LeaseTTL!
			close(halfway)
			<-proceed
			return gateway.CallResult{Content: "completed-long-op"}, nil
		},
	})

	errCh := make(chan error, 1)
	go func() {
		res, err := gw.CallTool(context.Background(), "long_active_op", gateway.CallContext{
			IdempotencyKey: "k-active-renew",
			LeaseEpoch:     1,
		}, nil)
		if err == nil && res.Content != "completed-long-op" {
			err = errors.New("unexpected content: " + res.Content)
		}
		errCh <- err
	}()

	<-halfway
	// Even past the initial 60ms TTL, the handler is actively executing,
	// so Reaper must reap 0 records and epoch=2 must still receive ErrIdempotencyInProgress!
	reaped, err := gw.ReapExpiredIdempotency(context.Background())
	if err != nil || reaped != 0 {
		t.Fatalf("expected 0 reaped while actively executing, got reaped=%d err=%v", reaped, err)
	}
	if _, err := gw.CallTool(context.Background(), "long_active_op", gateway.CallContext{
		IdempotencyKey: "k-active-renew",
		LeaseEpoch:     2,
	}, nil); !errors.Is(err, gateway.ErrIdempotencyInProgress) {
		t.Fatalf("expected ErrIdempotencyInProgress while actively executing, got %v", err)
	}

	close(proceed)
	if err := <-errCh; err != nil {
		t.Fatalf("active tool execution failed: %v", err)
	}
}

func TestMCPCancelledNotificationAbortsInFlightTool(t *testing.T) {
	store := gateway.NewMemoryStore()
	gw := gateway.New(store)

	started := make(chan struct{})
	aborted := make(chan struct{})
	_ = gw.Register(gateway.Tool{
		Metadata: gateway.ToolMetadata{Name: "cancellable_op"},
		Handler: func(ctx context.Context, _ gateway.CallContext, _ json.RawMessage) (gateway.CallResult, error) {
			close(started)
			<-ctx.Done()
			close(aborted)
			return gateway.CallResult{}, ctx.Err()
		},
	})

	mux := http.NewServeMux()
	mux.Handle("/mcp", gw.MCPHandler())
	ts := httptest.NewServer(mux)
	defer ts.Close()

	initResp, _ := postRPC(t, ts.URL+"/mcp", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": "2025-03-26"},
	})
	mcpSession := initResp.Header.Get("Mcp-Session-Id")

	callDone := make(chan map[string]any, 1)
	go func() {
		_, body := postRPC(t, ts.URL+"/mcp", map[string]string{
			"Mcp-Session-Id":  mcpSession,
			"Idempotency-Key": "k-mcp-cancel",
		}, map[string]any{
			"jsonrpc": "2.0",
			"id":      99,
			"method":  "tools/call",
			"params":  map[string]any{"name": "cancellable_op", "arguments": map[string]any{}},
		})
		callDone <- body
	}()

	<-started

	// Send MCP notifications/cancelled for requestId=99 -> must cancel in-flight tool context.
	notifResp, _ := postRPC(t, ts.URL+"/mcp", map[string]string{"Mcp-Session-Id": mcpSession}, map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/cancelled",
		"params":  map[string]any{"requestId": 99, "reason": "user cancelled"},
	})
	if notifResp.StatusCode != http.StatusAccepted {
		t.Fatalf("notifications/cancelled status = %d, want 202", notifResp.StatusCode)
	}

	select {
	case <-aborted:
	case <-time.After(1 * time.Second):
		t.Fatal("in-flight tool handler ctx was not cancelled by notifications/cancelled")
	}

	body := <-callDone
	if body["error"] == nil {
		t.Fatalf("expected JSON-RPC error after cancellation, got %+v", body)
	}

	// Idempotency lock must have been aborted cleanly so a retry can acquire it immediately.
	_, acquired, err := store.BeginIdempotency(context.Background(), gateway.CallContext{IdempotencyKey: "k-mcp-cancel"}, "cancellable_op")
	if err != nil || !acquired {
		t.Fatalf("expected idempotency lock released after cancel, got acquired=%v err=%v", acquired, err)
	}
}
