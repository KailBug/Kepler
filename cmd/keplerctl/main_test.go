package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/KailBug/Kepler/internal/api"
	"github.com/KailBug/Kepler/internal/gateway"
	"github.com/KailBug/Kepler/internal/runtime"
	"github.com/KailBug/Kepler/internal/runtime/memory"
)

func TestKeplerctlStatusAndSessionsCommands(t *testing.T) {
	store := memory.New()
	_ = store.RegisterWorker(context.Background(), runtime.WorkerRegistration{
		WorkerID:     "wk-cli-1",
		Runtime:      "kepler-harness-ts",
		Version:      "0.2.0",
		Capabilities: []string{"default"},
	})

	srv := api.NewServer("127.0.0.1:0", func() []string { return []string{"runtime", "gateway", "api"} }, nil)
	srv.SetSandboxPoolStatsProvider(func() any {
		return map[string]any{"idle": 2, "inUse": 1, "warming": 0, "hitRate": 0.95}
	})
	api.MountSessionRoutes(srv.Mux(), api.SessionRoutesOptions{Store: store})
	gw := gateway.New(gateway.NewMemoryStore())
	srv.Mux().Handle("GET /api/v1/tools", gw.ToolsHandler())

	ts := httptest.NewServer(srv.Mux())
	defer ts.Close()

	// 1. status (human readable)
	var out, errBuf bytes.Buffer
	if err := run(context.Background(), []string{"status", "--url", ts.URL}, &out, &errBuf); err != nil {
		t.Fatalf("status failed: %v (%s)", err, errBuf.String())
	}
	if !strings.Contains(out.String(), "keplerd (running)") || !strings.Contains(out.String(), "1 online / 1 total") || !strings.Contains(out.String(), "hitRate=0.95") {
		t.Fatalf("unexpected status output:\n%s", out.String())
	}

	// 2. sessions create --json
	out.Reset()
	if err := run(context.Background(), []string{"sessions", "create", "--url", ts.URL, "--agent", "cli-agent", "--json"}, &out, &errBuf); err != nil {
		t.Fatalf("sessions create failed: %v", err)
	}
	var created SessionInfo
	if err := json.Unmarshal(out.Bytes(), &created); err != nil || created.ID == "" || created.AgentID != "cli-agent" {
		t.Fatalf("unexpected created session JSON: %s (err=%v)", out.String(), err)
	}

	// 3. sessions send
	out.Reset()
	if err := run(context.Background(), []string{"sessions", "send", "--url", ts.URL, created.ID, "hello", "kepler"}, &out, &errBuf); err != nil {
		t.Fatalf("sessions send failed: %v", err)
	}
	if !strings.Contains(out.String(), "Submitted turn") {
		t.Fatalf("unexpected send output: %s", out.String())
	}

	// 4. sessions list
	out.Reset()
	if err := run(context.Background(), []string{"sessions", "list", "--url", ts.URL}, &out, &errBuf); err != nil {
		t.Fatalf("sessions list failed: %v", err)
	}
	if !strings.Contains(out.String(), created.ID) || !strings.Contains(out.String(), "cli-agent") {
		t.Fatalf("unexpected list output:\n%s", out.String())
	}

	// 5. sessions get & cancel
	out.Reset()
	if err := run(context.Background(), []string{"sessions", "get", "--url", ts.URL, created.ID}, &out, &errBuf); err != nil {
		t.Fatalf("sessions get failed: %v", err)
	}
	if !strings.Contains(out.String(), "Events:  1") {
		t.Fatalf("unexpected get output:\n%s", out.String())
	}

	out.Reset()
	if err := run(context.Background(), []string{"sessions", "cancel", "--url", ts.URL, created.ID}, &out, &errBuf); err != nil {
		t.Fatalf("sessions cancel failed: %v", err)
	}
	if !strings.Contains(out.String(), "Cancelled session") {
		t.Fatalf("unexpected cancel output: %s", out.String())
	}

	// 6. Unknown subcommand fails cleanly
	if err := run(context.Background(), []string{"bogus"}, &out, &errBuf); err == nil {
		t.Fatal("expected error for unknown subcommand")
	}
	_ = http.StatusOK
}
