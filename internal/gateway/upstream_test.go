package gateway_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/controlplane"
	"github.com/KailBug/Kepler/internal/gateway"
	"github.com/KailBug/Kepler/internal/sandbox"
	"github.com/KailBug/Kepler/internal/sandbox/docker"
	"github.com/KailBug/Kepler/internal/telemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func TestHTTPUpstreamIntegration(t *testing.T) {
	// Set up an active TracerProvider so W3C traceparent generation/propagation is real.
	tp := sdktrace.NewTracerProvider()
	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})

	const upstreamToken = "up-secret-token-8899"

	var (
		initCount        atomic.Int32
		deleteCount      atomic.Int32
		echoExecCount    atomic.Int32
		activeSessionMu  sync.Mutex
		activeSessionID  = "sess-v1"
		lastAuthHeader   atomic.Value
		lastHTTPTrace    atomic.Value
		lastMetaTrace    atomic.Value
		lastIdemHeader   atomic.Value
	)

	remoteMCP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Verify MCP Streamable HTTP Accept header compliance.
		if r.Method == http.MethodPost && !strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
			http.Error(w, "missing text/event-stream in Accept", http.StatusNotAcceptable)
			return
		}
		if r.Method == http.MethodDelete {
			deleteCount.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}

		var req struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Method  string          `json:"method"`
			Params  json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		// Notifications
		if len(req.ID) == 0 || string(req.ID) == "null" {
			w.WriteHeader(http.StatusAccepted)
			return
		}

		activeSessionMu.Lock()
		expectedSID := activeSessionID
		activeSessionMu.Unlock()

		if req.Method != "initialize" {
			if r.Header.Get("Mcp-Session-Id") != expectedSID {
				http.Error(w, "session expired", http.StatusNotFound)
				return
			}
		}

		switch req.Method {
		case "initialize":
			n := initCount.Add(1)
			sid := fmt.Sprintf("sess-v%d", n)
			activeSessionMu.Lock()
			activeSessionID = sid
			activeSessionMu.Unlock()

			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Mcp-Session-Id", sid)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"protocolVersion": "2025-03-26",
					"capabilities":    map[string]any{"tools": map[string]any{}},
					"serverInfo":      map[string]string{"name": "test-http-mcp", "version": "1.0.0"},
				},
			})

		case "tools/list":
			var p struct {
				Cursor string `json:"cursor"`
			}
			_ = json.Unmarshal(req.Params, &p)
			w.Header().Set("Content-Type", "application/json")
			if p.Cursor == "" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"tools": []map[string]any{
							{
								"name":        "echo",
								"description": "Echo message with auth leak test",
								"inputSchema": map[string]any{
									"type":       "object",
									"properties": map[string]any{"msg": map[string]string{"type": "string"}},
								},
							},
						},
						"nextCursor": "page-2",
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{
							"name":        "sse_sum",
							"description": "Compute sum via SSE response stream",
							"inputSchema": map[string]any{"type": "object"},
						},
						{
							"name":        "drop_db",
							"description": "Forbidden destructive operation",
							"inputSchema": map[string]any{"type": "object"},
						},
					},
				},
			})

		case "tools/call":
			var p struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
				Meta      struct {
					Traceparent    string `json:"traceparent"`
					IdempotencyKey string `json:"idempotencyKey"`
				} `json:"_meta"`
			}
			_ = json.Unmarshal(req.Params, &p)
			lastAuthHeader.Store(r.Header.Get("Authorization"))
			lastHTTPTrace.Store(r.Header.Get("traceparent"))
			lastMetaTrace.Store(p.Meta.Traceparent)
			lastIdemHeader.Store(r.Header.Get("Idempotency-Key"))

			switch p.Name {
			case "echo":
				n := echoExecCount.Add(1)
				msg, _ := p.Arguments["msg"].(string)
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"content": []map[string]string{
							{"type": "text", "text": fmt.Sprintf("run#%d msg=%s leaked=%s", n, msg, r.Header.Get("Authorization"))},
						},
						"isError": false,
					},
				})

			case "sse_sum":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				// Emit an intermediate notification event before the final JSON-RPC response.
				_, _ = fmt.Fprintf(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{\"progress\":50}}\n\n")
				respBytes, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"content": []map[string]string{
							{"type": "text", "text": "sum=42"},
						},
					},
				})
				_, _ = fmt.Fprintf(w, "event: message\ndata: %s\n\n", string(respBytes))

			default:
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"error":   map[string]any{"code": -32602, "message": "unknown tool: " + p.Name},
				})
			}
		}
	}))
	defer remoteMCP.Close()

	policyYAML := fmt.Sprintf(`
default_effect: allow
upstreams:
  - name: remote
    transport: http
    url: %q
    headers:
      Authorization: "Bearer %s"
    timeout: 5s
tools:
  remote.sse_sum:
    effect: require_approval
    reason: "SSE sum requires human review"
  remote.drop_db:
    effect: deny
    reason: "Database drop is strictly prohibited"
`, remoteMCP.URL, upstreamToken)

	policy, err := controlplane.ParsePolicy([]byte(policyYAML))
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}

	gw := gateway.New(gateway.NewMemoryStore())
	gw.SetPolicy(policy)
	for _, upCfg := range policy.ConfiguredUpstreams() {
		if err := gw.RegisterConfiguredUpstream(upCfg, gateway.UpstreamBuildOptions{}); err != nil {
			t.Fatalf("RegisterConfiguredUpstream: %v", err)
		}
	}

	gwServer := httptest.NewServer(gw.MCPHandler())
	defer gwServer.Close()

	// 1. Aggregated tools/list (across 2 paginated upstream pages) + policy enrichment
	_, listBody := postRPC(t, gwServer.URL, nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
	})
	tools := listBody["result"].(map[string]any)["tools"].([]any)
	if len(tools) != 3 {
		t.Fatalf("expected 3 aggregated upstream tools, got %d: %v", len(tools), tools)
	}
	byName := make(map[string]map[string]any, len(tools))
	for _, item := range tools {
		m := item.(map[string]any)
		byName[m["name"].(string)] = m
	}
	if _, ok := byName["remote.echo"]; !ok {
		t.Fatalf("missing remote.echo in tools/list: %v", byName)
	}
	if byName["remote.sse_sum"]["_meta"].(map[string]any)["requireApproval"] != true {
		t.Fatalf("expected remote.sse_sum requireApproval=true, got %v", byName["remote.sse_sum"])
	}

	// 2. Call remote.echo with W3C traceparent & Idempotency-Key -> verify trace propagation, secret redaction & idempotency
	const parentTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	const incomingTP = "00-" + parentTraceID + "-00f067aa0ba902b7-01"
	callHeaders := map[string]string{
		"Idempotency-Key":      "sess-http:call-1",
		"X-Kepler-Session-Id":  "sess-http",
		"X-Kepler-Turn-Id":     "turn-1",
		"X-Kepler-Tool-Call-Id": "call-1",
	}
	_, call1 := postRPC(t, gwServer.URL, callHeaders, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "remote.echo",
			"arguments": map[string]any{"msg": "hello"},
			"_meta":     map[string]any{"traceparent": incomingTP},
		},
	})
	text1 := call1["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if strings.Contains(text1, upstreamToken) || !strings.Contains(text1, "[REDACTED]") {
		t.Fatalf("expected upstream auth token to be redacted, got %q", text1)
	}
	if !strings.Contains(text1, "run#1 msg=hello") {
		t.Fatalf("unexpected echo output: %q", text1)
	}
	if gotAuth, _ := lastAuthHeader.Load().(string); gotAuth != "Bearer "+upstreamToken {
		t.Fatalf("upstream Authorization = %q, want Bearer token", gotAuth)
	}
	if gotIdem, _ := lastIdemHeader.Load().(string); gotIdem != "sess-http:call-1" {
		t.Fatalf("upstream Idempotency-Key = %q, want sess-http:call-1", gotIdem)
	}
	httpTP, _ := lastHTTPTrace.Load().(string)
	metaTP, _ := lastMetaTrace.Load().(string)
	if telemetry.TraceIDFromTraceparent(httpTP) != parentTraceID || telemetry.TraceIDFromTraceparent(metaTP) != parentTraceID {
		t.Fatalf("trace_id mismatch: http=%q meta=%q want trace_id=%s", httpTP, metaTP, parentTraceID)
	}

	// Duplicate call with same Idempotency-Key must hit Gateway cache without invoking upstream again.
	_, call2 := postRPC(t, gwServer.URL, callHeaders, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "remote.echo",
			"arguments": map[string]any{"msg": "hello"},
		},
	})
	text2 := call2["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if text2 != text1 || echoExecCount.Load() != 1 {
		t.Fatalf("idempotency failed: echoExecCount=%d text2=%q want 1 and %q", echoExecCount.Load(), text2, text1)
	}

	// 3. Call SSE-mode tool (text/event-stream response)
	_, sseRes := postRPC(t, gwServer.URL, nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params":  map[string]any{"name": "remote.sse_sum", "arguments": map[string]any{}},
	})
	sseText := sseRes["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if sseText != "sum=42" {
		t.Fatalf("SSE tool output = %q, want sum=42", sseText)
	}

	// 4. Policy deny blocks remote.drop_db before touching upstream and logs denied audit
	_, denyRes := postRPC(t, gwServer.URL, map[string]string{"X-Kepler-Session-Id": "sess-http"}, map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "tools/call",
		"params":  map[string]any{"name": "remote.drop_db", "arguments": map[string]any{}},
	})
	if denyRes["result"].(map[string]any)["isError"] != true {
		t.Fatalf("expected policy denied isError=true, got %v", denyRes)
	}

	// 5. Simulate upstream session expiration -> transparent re-handshake
	activeSessionMu.Lock()
	activeSessionID = "expired-on-server"
	activeSessionMu.Unlock()

	_, reinitCall := postRPC(t, gwServer.URL, nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      6,
		"method":  "tools/call",
		"params":  map[string]any{"name": "remote.echo", "arguments": map[string]any{"msg": "after-reinit"}},
	})
	reinitText := reinitCall["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if !strings.Contains(reinitText, "run#2 msg=after-reinit") || initCount.Load() != 2 {
		t.Fatalf("expected transparent reinit (initCount=2), got initCount=%d text=%q", initCount.Load(), reinitText)
	}

	// 6. Verify audit trail records ok, cached, and denied entries for upstream tools
	audits, err := gw.ListAuditLogs(context.Background(), gateway.AuditFilter{SessionID: "sess-http", Limit: 10})
	if err != nil || len(audits) != 3 {
		t.Fatalf("expected 3 audit entries for sess-http, got %d (err=%v): %+v", len(audits), err, audits)
	}

	// 7. Close sends MCP DELETE session teardown
	if err := gw.Close(context.Background()); err != nil {
		t.Fatalf("gw.Close: %v", err)
	}
	if deleteCount.Load() != 1 {
		t.Fatalf("expected 1 DELETE on Close, got %d", deleteCount.Load())
	}
}

// TestStdioHelperProcess acts as a real child stdio MCP server process when GO_WANT_MCP_STDIO_HELPER=1.
func TestStdioHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_MCP_STDIO_HELPER") != "1" {
		return
	}

	if failFile := os.Getenv("HELPER_FAIL_STARTUP_FILE"); failFile != "" {
		if _, err := os.Stat(failFile); err == nil {
			fmt.Fprintf(os.Stderr, "startup blocked by marker secret=%s\n", os.Getenv("STDIO_API_SECRET"))
			os.Exit(2)
		}
	}

	fmt.Fprintf(os.Stderr, "helper booting with secret=%s pid=%d\n", os.Getenv("STDIO_API_SECRET"), os.Getpid())

	var (
		writeMu   sync.Mutex
		cancelMu  sync.Mutex
		cancelled = make(map[string]chan struct{})
	)

	writeJSON := func(v any) {
		raw, _ := json.Marshal(v)
		writeMu.Lock()
		_, _ = os.Stdout.Write(append(raw, '\n'))
		writeMu.Unlock()
	}

	cancelCh := func(idKey string) chan struct{} {
		cancelMu.Lock()
		defer cancelMu.Unlock()
		ch, ok := cancelled[idKey]
		if !ok {
			ch = make(chan struct{})
			cancelled[idKey] = ch
		}
		return ch
	}

	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 64*1024), 2<<20)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var req struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Method  string          `json:"method"`
			Params  json.RawMessage `json:"params"`
		}
		if json.Unmarshal(line, &req) != nil {
			continue
		}

		if len(req.ID) == 0 || string(req.ID) == "null" {
			if req.Method == "notifications/cancelled" {
				var cp struct {
					RequestID json.RawMessage `json:"requestId"`
				}
				if json.Unmarshal(req.Params, &cp) == nil {
					key := strings.TrimSpace(string(cp.RequestID))
					cancelMu.Lock()
					ch, ok := cancelled[key]
					if !ok {
						ch = make(chan struct{})
						cancelled[key] = ch
					}
					select {
					case <-ch:
					default:
						close(ch)
					}
					cancelMu.Unlock()
				}
			}
			continue
		}

		switch req.Method {
		case "initialize":
			writeJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"protocolVersion": "2025-03-26",
					"capabilities":    map[string]any{"tools": map[string]any{}},
					"serverInfo":      map[string]string{"name": "go-stdio-helper", "version": "1.0.0"},
				},
			})

		case "tools/list":
			writeJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{
							"name":        "pid",
							"description": "Returns current helper PID and traceparent",
							"inputSchema": map[string]any{"type": "object"},
						},
						{
							"name":        "crash_now",
							"description": "Simulates an unexpected child process crash",
							"inputSchema": map[string]any{"type": "object"},
						},
						{
							"name":        "wait_cancel",
							"description": "Blocks until notifications/cancelled arrives",
							"inputSchema": map[string]any{"type": "object"},
						},
					},
				},
			})

		case "tools/call":
			var p struct {
				Name string `json:"name"`
				Meta struct {
					Traceparent string `json:"traceparent"`
				} `json:"_meta"`
			}
			_ = json.Unmarshal(req.Params, &p)

			switch p.Name {
			case "pid":
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"content": []map[string]string{
							{
								"type": "text",
								"text": fmt.Sprintf("pid=%d secret=%s tp=%s", os.Getpid(), os.Getenv("STDIO_API_SECRET"), p.Meta.Traceparent),
							},
						},
					},
				})

			case "crash_now":
				fmt.Fprintln(os.Stderr, "fatal simulated crash in helper")
				os.Exit(1)

			case "wait_cancel":
				idKey := strings.TrimSpace(string(req.ID))
				ch := cancelCh(idKey)
				go func(rpcID json.RawMessage, waitCh chan struct{}) {
					select {
					case <-waitCh:
						writeJSON(map[string]any{
							"jsonrpc": "2.0",
							"id":      rpcID,
							"result": map[string]any{
								"content": []map[string]string{{"type": "text", "text": "aborted"}},
							},
						})
					case <-time.After(10 * time.Second):
					}
				}(append(json.RawMessage(nil), req.ID...), ch)

			default:
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"error":   map[string]any{"code": -32602, "message": "tool not found: " + p.Name},
				})
			}
		}
	}
	os.Exit(0)
}

func TestStdioUpstreamLifecycleCrashRestartBackoffAndStderrRedaction(t *testing.T) {
	const stdioSecret = "stdio-secret-key-5566"

	var logBuf bytes.Buffer
	var logMu sync.Mutex
	logger := slog.New(slog.NewTextHandler(&syncWriter{mu: &logMu, w: &logBuf}, &slog.HandlerOptions{Level: slog.LevelDebug}))

	failMarker := filepath.Join(t.TempDir(), "fail-on-boot")
	if err := os.WriteFile(failMarker, []byte("1"), 0o644); err != nil {
		t.Fatalf("write fail marker: %v", err)
	}

	gw := gateway.New(gateway.NewMemoryStore()).WithLogger(logger)
	gw.AddSecret(stdioSecret)

	up, err := gateway.NewStdioUpstream(gateway.StdioUpstreamOptions{
		Name:    "helper",
		Command: os.Args[0],
		Args:    []string{"-test.run=^TestStdioHelperProcess$"},
		Env: map[string]string{
			"GO_WANT_MCP_STDIO_HELPER": "1",
			"HELPER_FAIL_STARTUP_FILE": failMarker,
			"STDIO_API_SECRET":         stdioSecret,
		},
		Timeout:        5 * time.Second,
		InitialBackoff: 120 * time.Millisecond,
		MaxBackoff:     400 * time.Millisecond,
		Logger:         logger,
	})
	if err != nil {
		t.Fatalf("NewStdioUpstream: %v", err)
	}
	if err := gw.RegisterUpstream(up); err != nil {
		t.Fatalf("RegisterUpstream: %v", err)
	}
	defer func() { _ = gw.Close(context.Background()) }()

	// 1. Initial startup fails due to marker file -> triggers backoff & redacted stderr diagnostics
	if _, err := up.ListTools(context.Background()); err == nil {
		t.Fatal("expected initial startup failure while marker file exists")
	} else if strings.Contains(err.Error(), stdioSecret) {
		t.Fatalf("startup error leaked secret: %v", err)
	}

	// Remove marker file; next call waits out the remaining 120ms backoff and succeeds cleanly!
	_ = os.Remove(failMarker)

	tools := gw.ListTools()
	if len(tools) != 3 {
		t.Fatalf("expected 3 tools from stdio helper after backoff recovery, got %+v", tools)
	}

	// 2. Concurrent calls share the same persistent child process PID & redact env secret
	extractPID := func(content string) int {
		for _, field := range strings.Fields(content) {
			if after, ok := strings.CutPrefix(field, "pid="); ok {
				v, _ := strconv.Atoi(after)
				return v
			}
		}
		return 0
	}

	var wg sync.WaitGroup
	pids := make([]int, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			res, callErr := gw.CallTool(context.Background(), "helper.pid", gateway.CallContext{
				SessionID: "sess-stdio",
			}, json.RawMessage(`{}`))
			if callErr != nil || res.IsError {
				t.Errorf("concurrent helper.pid[%d] failed: res=%+v err=%v", idx, res, callErr)
				return
			}
			if strings.Contains(res.Content, stdioSecret) || !strings.Contains(res.Content, "[REDACTED]") {
				t.Errorf("helper.pid[%d] output leaked secret: %q", idx, res.Content)
			}
			pids[idx] = extractPID(res.Content)
		}(i)
	}
	wg.Wait()

	firstPID := pids[0]
	if firstPID <= 0 {
		t.Fatalf("expected valid child PID, got %v", pids)
	}
	for i, pid := range pids {
		if pid != firstPID {
			t.Fatalf("call %d got PID %d, want persistent PID %d", i, pid, firstPID)
		}
	}

	// 3. Cancellation sends notifications/cancelled over stdin without killing the persistent process
	cancelCtx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(60 * time.Millisecond)
		cancel()
	}()
	if _, err := gw.CallTool(cancelCtx, "helper.wait_cancel", gateway.CallContext{}, json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected cancelled error from helper.wait_cancel")
	}

	resAfterCancel, err := gw.CallTool(context.Background(), "helper.pid", gateway.CallContext{}, json.RawMessage(`{}`))
	if err != nil || extractPID(resAfterCancel.Content) != firstPID {
		t.Fatalf("expected process PID %d to survive per-request cancellation, got res=%+v err=%v", firstPID, resAfterCancel, err)
	}

	// 4. Mid-flight child crash -> fails cleanly -> subsequent call automatically respawns a new PID
	if _, err := gw.CallTool(context.Background(), "helper.crash_now", gateway.CallContext{}, json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected error when stdio child crashes mid-call")
	}

	resAfterCrash, err := gw.CallTool(context.Background(), "helper.pid", gateway.CallContext{}, json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("helper.pid after crash recovery failed: %v", err)
	}
	secondPID := extractPID(resAfterCrash.Content)
	if secondPID <= 0 || secondPID == firstPID {
		t.Fatalf("expected newly respawned PID != %d, got %d (%q)", firstPID, secondPID, resAfterCrash.Content)
	}

	// 5. Verify stderr logs never contained plaintext stdioSecret
	logMu.Lock()
	logs := logBuf.String()
	logMu.Unlock()
	if strings.Contains(logs, stdioSecret) {
		t.Fatalf("stderr logger leaked plaintext secret: %s", logs)
	}
	if !strings.Contains(logs, "stdio upstream stderr") {
		t.Fatalf("expected captured stderr logs, got: %s", logs)
	}
}

type interactiveStubSandbox struct {
	stubSandbox
	acquiredSpecs []sandbox.Spec
	startedCmds   [][]string
}

func (s *interactiveStubSandbox) Acquire(ctx context.Context, spec sandbox.Spec) (sandbox.Lease, error) {
	s.mu.Lock()
	s.acquiredSpecs = append(s.acquiredSpecs, spec)
	s.mu.Unlock()
	return s.stubSandbox.Acquire(ctx, spec)
}

func (s *interactiveStubSandbox) StartInteractive(_ context.Context, _ sandbox.Lease, req sandbox.ExecRequest) (sandbox.InteractiveSession, error) {
	s.mu.Lock()
	s.startedCmds = append(s.startedCmds, append([]string(nil), req.Command...))
	s.mu.Unlock()
	return newHelperSubprocessSession(req.Env)
}

type helperSubprocessSession struct {
	stdin  io.WriteCloser
	stdout io.ReadCloser
	stderr io.ReadCloser
	waitFn func() error
	killFn func() error
}

func (h *helperSubprocessSession) Stdin() io.WriteCloser  { return h.stdin }
func (h *helperSubprocessSession) Stdout() io.ReadCloser  { return h.stdout }
func (h *helperSubprocessSession) Stderr() io.ReadCloser  { return h.stderr }
func (h *helperSubprocessSession) Wait() error            { return h.waitFn() }
func (h *helperSubprocessSession) Kill() error            { return h.killFn() }

func newHelperSubprocessSession(extraEnv map[string]string) (sandbox.InteractiveSession, error) {
	// Use an in-memory bidirectional pipe MCP responder so sandbox wiring tests run in <5ms!
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	errR, errW := io.Pipe()

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer outW.Close()
		defer errW.Close()

		envVal := extraEnv["SANDBOX_TAG"]
		scanner := bufio.NewScanner(inR)
		for scanner.Scan() {
			var req struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if json.Unmarshal(scanner.Bytes(), &req) != nil || len(req.ID) == 0 || string(req.ID) == "null" {
				continue
			}
			var resp any
			switch req.Method {
			case "initialize":
				resp = map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"protocolVersion": "2025-03-26",
						"capabilities":    map[string]any{"tools": map[string]any{}},
						"serverInfo":      map[string]string{"name": "sandboxed-mcp", "version": "1.0.0"},
					},
				}
			case "tools/list":
				resp = map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"tools": []map[string]any{
							{"name": "whoami", "description": "Sandboxed identity", "inputSchema": map[string]any{"type": "object"}},
						},
					},
				}
			case "tools/call":
				resp = map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"content": []map[string]string{{"type": "text", "text": "inside-sandbox:" + envVal}},
					},
				}
			}
			if resp != nil {
				raw, _ := json.Marshal(resp)
				_, _ = outW.Write(append(raw, '\n'))
			}
		}
	}()

	return &helperSubprocessSession{
		stdin:  inW,
		stdout: outR,
		stderr: errR,
		waitFn: func() error {
			<-done
			return nil
		},
		killFn: func() error {
			_ = inW.Close()
			_ = inR.Close()
			return nil
		},
	}, nil
}

func TestGatewayModuleWiresHTTPAndSandboxedStdioUpstreams(t *testing.T) {
	httpUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if len(req.ID) == 0 || string(req.ID) == "null" {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			w.Header().Set("Mcp-Session-Id", "mod-sid")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"protocolVersion": "2025-03-26", "capabilities": map[string]any{}},
			})
		case "tools/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{"name": "ping", "description": "HTTP ping", "inputSchema": map[string]any{"type": "object"}},
					},
				},
			})
		case "tools/call":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"content": []map[string]string{{"type": "text", "text": "pong"}},
				},
			})
		}
	}))
	defer httpUpstream.Close()

	policyFile := filepath.Join(t.TempDir(), "policy.yaml")
	policyYAML := fmt.Sprintf(`
default_effect: allow
upstreams:
  - name: web
    transport: http
    url: %q
  - name: sb
    transport: stdio
    command: "mcp-sandbox-srv"
    args: ["--serve"]
    env:
      SANDBOX_TAG: "gvisor-ok"
    sandbox: true
    sandbox_image: "custom-mcp:alpine"
`, httpUpstream.URL)
	if err := os.WriteFile(policyFile, []byte(policyYAML), 0o644); err != nil {
		t.Fatalf("write policy.yaml: %v", err)
	}

	sb := &interactiveStubSandbox{}
	mux := http.NewServeMux()
	mod := gateway.NewModule(gateway.ModuleOptions{
		Mux:            mux,
		Sandbox:        sb,
		SandboxRuntime: "runsc",
		PolicyFile:     policyFile,
	})
	if err := mod.Start(context.Background()); err != nil {
		t.Fatalf("mod.Start: %v", err)
	}

	srv := httptest.NewServer(mux)
	defer srv.Close()

	// GET /api/v1/tools should list python_exec, sb.whoami, and web.ping
	toolsResp, err := http.Get(srv.URL + "/api/v1/tools")
	if err != nil {
		t.Fatalf("GET /api/v1/tools: %v", err)
	}
	var toolsPayload struct {
		Tools []gateway.ToolMetadata `json:"tools"`
	}
	_ = json.NewDecoder(toolsResp.Body).Decode(&toolsPayload)
	_ = toolsResp.Body.Close()

	names := make([]string, 0, len(toolsPayload.Tools))
	for _, tm := range toolsPayload.Tools {
		names = append(names, tm.Name)
	}
	if strings.Join(names, ",") != "python_exec,sb.whoami,web.ping" {
		t.Fatalf("aggregated tools = %v, want [python_exec sb.whoami web.ping]", names)
	}

	// Call sandboxed stdio tool sb.whoami
	_, sbCall := postRPC(t, srv.URL+"/mcp", nil, map[string]any{
		"jsonrpc": "2.0",
		"id":      10,
		"method":  "tools/call",
		"params":  map[string]any{"name": "sb.whoami", "arguments": map[string]any{}},
	})
	sbText := sbCall["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if sbText != "inside-sandbox:gvisor-ok" {
		t.Fatalf("sb.whoami = %q, want inside-sandbox:gvisor-ok", sbText)
	}

	// Verify custom sandbox image was propagated to SandboxProvider.Acquire
	sb.mu.Lock()
	acquired := append([]sandbox.Spec(nil), sb.acquiredSpecs...)
	sb.mu.Unlock()
	if len(acquired) != 1 || acquired[0].Image != "custom-mcp:alpine" || acquired[0].Runtime != "runsc" {
		t.Fatalf("unexpected sandbox acquire specs: %+v", acquired)
	}

	// Stop module -> closes StdioUpstream -> releases sandbox lease cleanly
	if err := mod.Stop(context.Background()); err != nil {
		t.Fatalf("mod.Stop: %v", err)
	}
	if sb.released.Load() != 1 {
		t.Fatalf("expected sandbox lease released once on Module.Stop, got %d", sb.released.Load())
	}
}

func TestStdioUpstreamRealDockerSandbox(t *testing.T) {
	dockerCmd := strings.TrimSpace(os.Getenv("KEPLER_TEST_DOCKER_CMD"))
	if dockerCmd == "" {
		t.Skip("set KEPLER_TEST_DOCKER_CMD (e.g. 'wsl -e docker' or 'docker') to run real Docker sandboxed stdio MCP test")
	}

	const pyMCPServer = `
import json, os, sys
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    if "id" not in req or req["id"] is None:
        continue
    m = req.get("method")
    if m == "initialize":
        res = {"protocolVersion": "2025-03-26", "capabilities": {"tools": {}}, "serverInfo": {"name": "py-sb-mcp", "version": "1.0"}}
    elif m == "tools/list":
        res = {"tools": [{"name": "env_check", "description": "Check sandbox isolation", "inputSchema": {"type": "object"}}]}
    elif m == "tools/call":
        ro = "ro"
        try:
            open("/root_probe", "w").close()
            ro = "writable"
        except Exception:
            ro = "readonly"
        res = {"content": [{"type": "text", "text": f"rootfs={ro} tag={os.environ.get('SB_ENV', '')}"}]}
    else:
        res = {}
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": res}) + "\n")
    sys.stdout.flush()
`

	dp := docker.New(docker.Options{
		CommandPrefix:  docker.ParseCommandPrefix(dockerCmd),
		DefaultRuntime: "runc",
	})
	gw := gateway.New(gateway.NewMemoryStore())
	err := gw.RegisterConfiguredUpstream(controlplane.UpstreamConfig{
		Name:      "pysb",
		Transport: controlplane.UpstreamTransportStdio,
		Command:   "python3",
		Args:      []string{"-u", "-c", pyMCPServer},
		Env:       map[string]string{"SB_ENV": "isolated"},
		Timeout:   15 * time.Second,
		Sandbox:   true,
	}, gateway.UpstreamBuildOptions{
		SandboxProvider: dp,
		SandboxSpec:     sandbox.DefaultSpec("runc"),
	})
	if err != nil {
		t.Fatalf("RegisterConfiguredUpstream: %v", err)
	}
	defer func() { _ = gw.Close(context.Background()) }()

	tools := gw.ListTools()
	if len(tools) != 1 || tools[0].Name != "pysb.env_check" {
		t.Fatalf("expected [pysb.env_check], got %+v", tools)
	}

	res, err := gw.CallTool(context.Background(), "pysb.env_check", gateway.CallContext{SessionID: "s-docker"}, json.RawMessage(`{}`))
	if err != nil || res.IsError {
		t.Fatalf("CallTool pysb.env_check failed: res=%+v err=%v", res, err)
	}
	if res.Content != "rootfs=readonly tag=isolated" {
		t.Fatalf("pysb.env_check output = %q, want 'rootfs=readonly tag=isolated'", res.Content)
	}
}

type syncWriter struct {
	mu *sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}
