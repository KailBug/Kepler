package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	keplerv1 "github.com/KailBug/Kepler/gen/go/kepler/v1"
	"github.com/KailBug/Kepler/gen/go/kepler/v1/keplerv1connect"
	"github.com/KailBug/Kepler/internal/config"
)

func TestKeplerdAssemblesRuntimeGatewayAndAPI(t *testing.T) {
	const secret = "kepler-e2e-secret-4321"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"auth":"` + r.Header.Get("Authorization") + `"}`))
	}))
	defer upstream.Close()

	targets, _ := json.Marshal([]map[string]any{{
		"name":            "demo_svc",
		"baseUrl":         upstream.URL,
		"secret":          secret,
		"allowedMethods":  []string{"GET"},
		"requireApproval": true,
	}})

	policyPath := filepath.Join(t.TempDir(), "policy.yaml")
	policyYAML := `
default_effect: allow
tools:
  python_exec:
    effect: deny
    reason: "denied by test policy only"
  http_proxy:
    effect: require_approval
    reason: "external credential proxy requires approval"
`
	if err := os.WriteFile(policyPath, []byte(policyYAML), 0o644); err != nil {
		t.Fatalf("write policy.yaml: %v", err)
	}

	webDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(webDir, "index.html"), []byte("<!doctype html><title>Kepler Control Plane</title>"), 0o644); err != nil {
		t.Fatalf("write index.html: %v", err)
	}

	cfg := config.Config{
		HTTPAddr:       "127.0.0.1:0",
		StoreBackend:   "memory",
		SandboxRuntime: "runc",
		SandboxImage:   "python:3.12-alpine",
		DockerCmd:      "docker",
		ProxyTargets:   string(targets),
		PolicyFile:     policyPath,
		WebDistDir:     webDir,
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg, srv, err := buildServer(cfg, logger)
	if err != nil {
		t.Fatalf("buildServer: %v", err)
	}
	if err := reg.StartAll(context.Background()); err != nil {
		t.Fatalf("StartAll: %v", err)
	}
	t.Cleanup(func() {
		if err := reg.StopAll(context.Background()); err != nil {
			t.Errorf("StopAll: %v", err)
		}
	})

	baseURL := "http://" + srv.Addr()

	// 1. /api/v1/status lists all 3 modules in startup order
	resp, err := http.Get(baseURL + "/api/v1/status")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/status: resp=%v err=%v", resp, err)
	}
	var statusBody struct {
		Modules []string `json:"modules"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&statusBody)
	resp.Body.Close()
	if !slices.Equal(statusBody.Modules, []string{"telemetry", "runtime", "gateway", "api"}) {
		t.Fatalf("modules = %v, want [telemetry runtime gateway api]", statusBody.Modules)
	}

	// 2. POST /mcp tools/list exposes both python_exec and http_proxy
	listReq := `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`
	resp, err = http.Post(baseURL+"/mcp", "application/json", strings.NewReader(listReq))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /mcp tools/list: resp=%v err=%v", resp, err)
	}
	var listBody struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&listBody)
	resp.Body.Close()
	var names []string
	for _, tool := range listBody.Result.Tools {
		names = append(names, tool.Name)
	}
	if !slices.Equal(names, []string{"http_proxy", "python_exec"}) {
		t.Fatalf("MCP tools = %v, want [http_proxy python_exec]", names)
	}

	// 3. POST /mcp tools/call on http_proxy injects secret, redacts output, and writes audit
	callPayload := map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "http_proxy",
			"arguments": map[string]any{"target": "demo_svc", "method": "GET", "path": "/ping"},
		},
	}
	rawCall, _ := json.Marshal(callPayload)
	req, _ := http.NewRequest(http.MethodPost, baseURL+"/mcp", bytes.NewReader(rawCall))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "keplerd-test:1")
	req.Header.Set("X-Kepler-Session-Id", "s-keplerd")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /mcp tools/call: resp=%v err=%v", resp, err)
	}
	rawResp, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if strings.Contains(string(rawResp), secret) || !strings.Contains(string(rawResp), "[REDACTED]") {
		t.Fatalf("expected redacted credential response, got %s", rawResp)
	}

	// 4. GET /api/v1/audit returns the recorded entry without leaking secret
	resp, err = http.Get(baseURL + "/api/v1/audit?sessionId=s-keplerd")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/audit: resp=%v err=%v", resp, err)
	}
	rawAudit, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(rawAudit), `"toolName":"http_proxy"`) || strings.Contains(string(rawAudit), secret) {
		t.Fatalf("unexpected audit response: %s", rawAudit)
	}

	// 5. GET /api/v1/tools exposes policy effects, and policy-denied tool is blocked + audited as denied
	resp, err = http.Get(baseURL + "/api/v1/tools")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/tools: resp=%v err=%v", resp, err)
	}
	rawTools, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(rawTools), `"policyEffect":"deny"`) || !strings.Contains(string(rawTools), `"policyEffect":"require_approval"`) {
		t.Fatalf("unexpected /api/v1/tools response: %s", rawTools)
	}

	denyReq := `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"python_exec","arguments":{"code":"print(1)"}}}`
	resp, err = http.Post(baseURL+"/mcp", "application/json", strings.NewReader(denyReq))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /mcp denied tool: resp=%v err=%v", resp, err)
	}
	rawDeny, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(rawDeny), `"isError":true`) || !strings.Contains(string(rawDeny), "denied by test policy only") {
		t.Fatalf("expected policy denial response, got %s", rawDeny)
	}

	// 6. Register a worker via Connect-RPC and verify GET /api/v1/workers shows it online
	workerClient := keplerv1connect.NewWorkerServiceClient(connect.NewClient(connecthttp.NewTransport(http.DefaultClient, baseURL)))
	if _, err := workerClient.RegisterWorker(context.Background(), &keplerv1.RegisterWorkerRequest{
		WorkerId:     "console-worker-1",
		Runtime:      "kepler-harness-ts",
		Version:      "0.1.0",
		Capabilities: []string{"default"},
	}); err != nil {
		t.Fatalf("RegisterWorker: %v", err)
	}
	resp, err = http.Get(baseURL + "/api/v1/workers")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/workers: resp=%v err=%v", resp, err)
	}
	rawWorkers, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(rawWorkers), `"id":"console-worker-1"`) || !strings.Contains(string(rawWorkers), `"status":"online"`) {
		t.Fatalf("unexpected /api/v1/workers response: %s", rawWorkers)
	}

	// 7. Create a session, send a message, and verify traceparent propagates into AcquireTask & session traceId
	createResp, err := http.Post(baseURL+"/api/sessions", "application/json", strings.NewReader(`{"agentId":"trace-agent"}`))
	if err != nil || createResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /api/sessions: resp=%v err=%v", createResp, err)
	}
	var created struct {
		Session struct {
			ID string `json:"id"`
		} `json:"session"`
	}
	_ = json.NewDecoder(createResp.Body).Decode(&created)
	createResp.Body.Close()

	msgResp, err := http.Post(baseURL+"/api/sessions/"+created.Session.ID+"/messages", "application/json", strings.NewReader(`{"text":"trace me"}`))
	if err != nil || msgResp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST messages: resp=%v err=%v", msgResp, err)
	}
	var msgBody struct {
		TurnID  string `json:"turnId"`
		TraceID string `json:"traceId"`
	}
	_ = json.NewDecoder(msgResp.Body).Decode(&msgBody)
	msgResp.Body.Close()
	if len(msgBody.TraceID) != 32 {
		t.Fatalf("expected 32-hex traceId from SendMessage, got %+v", msgBody)
	}

	acq, err := workerClient.AcquireTask(context.Background(), &keplerv1.AcquireTaskRequest{
		WorkerId:      "console-worker-1",
		WaitTimeoutMs: 500,
	})
	if err != nil || acq.GetTask() == nil || !strings.Contains(acq.GetTask().GetTraceparent(), msgBody.TraceID) {
		t.Fatalf("expected task traceparent containing %s, got task=%+v err=%v", msgBody.TraceID, acq.GetTask(), err)
	}

	// 8. Console SPA static hosting serves index.html at / and 404 for unknown /api/*
	uiResp, err := http.Get(baseURL + "/")
	if err != nil || uiResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /: resp=%v err=%v", uiResp, err)
	}
	rawUI, _ := io.ReadAll(uiResp.Body)
	uiResp.Body.Close()
	if !strings.Contains(string(rawUI), "Kepler Control Plane") {
		t.Fatalf("expected Console index.html at /, got %s", rawUI)
	}
	notFoundResp, err := http.Get(baseURL + "/api/does-not-exist")
	if err != nil || notFoundResp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /api/does-not-exist: resp=%v err=%v", notFoundResp, err)
	}
	notFoundResp.Body.Close()
}

func TestKeplerdNotifierConfigValidation(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	for _, tc := range []struct {
		name            string
		storeBackend    string
		notifierBackend string
		wantErrContains string
	}{
		{
			name:            "explicit local notifier starts cleanly",
			storeBackend:    "memory",
			notifierBackend: config.NotifierLocal,
		},
		{
			name:            "sqlite store with local notifier starts cleanly",
			storeBackend:    config.StoreSQLite,
			notifierBackend: config.NotifierLocal,
		},
		{
			name:            "pg notifier with sqlite store is rejected",
			storeBackend:    config.StoreSQLite,
			notifierBackend: config.NotifierPG,
			wantErrContains: "requires KEPLER_STORE=postgres",
		},
		{
			name:            "pg notifier with memory store is rejected",
			storeBackend:    "memory",
			notifierBackend: config.NotifierPG,
			wantErrContains: "requires KEPLER_STORE=postgres",
		},
		{
			name:            "redis notifier reports not implemented",
			storeBackend:    "memory",
			notifierBackend: config.NotifierRedis,
			wantErrContains: "not implemented",
		},
		{
			name:            "unknown notifier is rejected",
			storeBackend:    "memory",
			notifierBackend: "kafka",
			wantErrContains: "unsupported KEPLER_NOTIFIER",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.Config{
				HTTPAddr:        "127.0.0.1:0",
				StoreBackend:    tc.storeBackend,
				SQLitePath:      ":memory:",
				NotifierBackend: tc.notifierBackend,
				SandboxRuntime:  "runc",
				SandboxImage:    "python:3.12-alpine",
				DockerCmd:       "docker",
			}
			reg, _, err := buildServer(cfg, logger)
			if err != nil {
				t.Fatalf("buildServer: %v", err)
			}
			startErr := reg.StartAll(context.Background())
			if tc.wantErrContains == "" {
				if startErr != nil {
					t.Fatalf("StartAll unexpected error: %v", startErr)
				}
				t.Cleanup(func() { _ = reg.StopAll(context.Background()) })
				return
			}
			if startErr == nil || !strings.Contains(startErr.Error(), tc.wantErrContains) {
				t.Fatalf("StartAll err = %v, want containing %q", startErr, tc.wantErrContains)
			}
		})
	}
}

func TestKeplerdSQLitePersistenceAcrossRestart(t *testing.T) {
	var upstreamHits int
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits++
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true,"hit":1}`))
	}))
	defer upstream.Close()

	targets, _ := json.Marshal([]map[string]any{{
		"name":           "local_svc",
		"baseUrl":        upstream.URL,
		"secret":         "sqlite-local-secret-9999",
		"allowedMethods": []string{"POST"},
	}})

	dbPath := filepath.Join(t.TempDir(), "kepler-local.db")
	wsRoot := filepath.Join(t.TempDir(), "workspaces")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	startInstance := func() (*http.Client, string, func()) {
		cfg := config.Config{
			HTTPAddr:       "127.0.0.1:0",
			StoreBackend:   config.StoreSQLite,
			SQLitePath:     dbPath,
			SandboxRuntime: "runc",
			SandboxImage:   "python:3.12-alpine",
			WorkspaceDir:   wsRoot,
			DockerCmd:      "docker",
			ProxyTargets:   string(targets),
		}
		reg, srv, err := buildServer(cfg, logger)
		if err != nil {
			t.Fatalf("buildServer: %v", err)
		}
		if err := reg.StartAll(context.Background()); err != nil {
			t.Fatalf("StartAll: %v", err)
		}
		return http.DefaultClient, "http://" + srv.Addr(), func() {
			if err := reg.StopAll(context.Background()); err != nil {
				t.Fatalf("StopAll: %v", err)
			}
		}
	}

	// Boot #1: create session, submit message, invoke idempotent MCP http_proxy call, then shut down.
	client, baseURL1, stop1 := startInstance()
	createResp, err := client.Post(baseURL1+"/api/sessions", "application/json", strings.NewReader(`{"agentId":"claude-code"}`))
	if err != nil || createResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /api/sessions: resp=%v err=%v", createResp, err)
	}
	var created struct {
		Session struct {
			ID string `json:"id"`
		} `json:"session"`
	}
	_ = json.NewDecoder(createResp.Body).Decode(&created)
	createResp.Body.Close()

	msgResp, err := client.Post(baseURL1+"/api/sessions/"+created.Session.ID+"/messages", "application/json", strings.NewReader(`{"text":"hello sqlite"}`))
	if err != nil || msgResp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST messages: resp=%v err=%v", msgResp, err)
	}
	msgResp.Body.Close()

	callPayload := map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "http_proxy",
			"arguments": map[string]any{"target": "local_svc", "method": "POST", "path": "/charge"},
		},
	}
	rawCall, _ := json.Marshal(callPayload)
	req1, _ := http.NewRequest(http.MethodPost, baseURL1+"/mcp", bytes.NewReader(rawCall))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("Idempotency-Key", "local-sqlite-idem-1")
	req1.Header.Set("X-Kepler-Session-Id", created.Session.ID)
	resp1, err := client.Do(req1)
	if err != nil || resp1.StatusCode != http.StatusOK {
		t.Fatalf("POST /mcp (boot 1): resp=%v err=%v", resp1, err)
	}
	resp1.Body.Close()
	if upstreamHits != 1 {
		t.Fatalf("expected 1 upstream hit after boot 1, got %d", upstreamHits)
	}
	stop1()

	// Boot #2 against the same SQLite file: session, audit logs, and idempotency cache MUST all survive!
	_, baseURL2, stop2 := startInstance()
	defer stop2()

	sessResp, err := client.Get(baseURL2 + "/api/sessions/" + created.Session.ID)
	if err != nil || sessResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/sessions/{id} after restart: resp=%v err=%v", sessResp, err)
	}
	rawSess, _ := io.ReadAll(sessResp.Body)
	sessResp.Body.Close()
	if !strings.Contains(string(rawSess), "hello sqlite") {
		t.Fatalf("expected persisted session message after restart, got %s", rawSess)
	}

	// Replaying the same Idempotency-Key after restart must hit SQLite cache (upstreamHits stays 1!).
	req2, _ := http.NewRequest(http.MethodPost, baseURL2+"/mcp", bytes.NewReader(rawCall))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Idempotency-Key", "local-sqlite-idem-1")
	req2.Header.Set("X-Kepler-Session-Id", created.Session.ID)
	resp2, err := client.Do(req2)
	if err != nil || resp2.StatusCode != http.StatusOK {
		t.Fatalf("POST /mcp (boot 2 replay): resp=%v err=%v", resp2, err)
	}
	resp2.Body.Close()
	if upstreamHits != 1 {
		t.Fatalf("expected idempotent replay across SQLite restart without hitting upstream again, got %d hits", upstreamHits)
	}

	auditResp, err := client.Get(baseURL2 + "/api/v1/audit?sessionId=" + created.Session.ID)
	if err != nil || auditResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/audit after restart: resp=%v err=%v", auditResp, err)
	}
	rawAudit, _ := io.ReadAll(auditResp.Body)
	auditResp.Body.Close()
	if !strings.Contains(string(rawAudit), `"idempotencyKey":"local-sqlite-idem-1"`) {
		t.Fatalf("expected persisted audit record after restart, got %s", rawAudit)
	}
}
