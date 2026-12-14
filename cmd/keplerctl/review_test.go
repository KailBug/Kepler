package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/KailBug/Kepler/internal/api"
	"github.com/KailBug/Kepler/internal/controlplane"
	"github.com/KailBug/Kepler/internal/gateway"
	"github.com/KailBug/Kepler/internal/runtime/memory"
)

func TestKeplerctlReviewCLIAndInteractiveTUI(t *testing.T) {
	ctx := context.Background()
	const secret = "sk-kepler-cli-review-secret-999"

	var postHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		postHits.Add(1)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"ok":true,"auth":"` + r.Header.Get("Authorization") + `"}`))
	}))
	defer upstream.Close()

	gw := gateway.New(gateway.NewMemoryStore())
	policy, err := controlplane.ParsePolicy([]byte(`
default_effect: allow
side_effects:
  mode: auto
  default_write_effect: stage
  read_only_passthrough: true
`))
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	gw.SetPolicy(policy)
	if err := gateway.RegisterCredentialProxyTool(gw, gateway.CredentialProxyOptions{
		Bindings: []gateway.CredentialBinding{{
			Name:           "github",
			BaseURL:        upstream.URL,
			Secret:         secret,
			AllowedMethods: []string{"GET", "POST", "DELETE"},
		}},
	}); err != nil {
		t.Fatalf("RegisterCredentialProxyTool: %v", err)
	}

	var mergeHits atomic.Int32
	_ = gw.Register(gateway.Tool{
		Metadata: gateway.ToolMetadata{
			Name:        "github.merge_pr",
			Description: "Merge pull request",
			Annotations: &gateway.ToolAnnotations{DestructiveHint: gateway.BoolPtr(true)},
		},
		Handler: func(ctx context.Context, call gateway.CallContext, args json.RawMessage) (gateway.CallResult, error) {
			mergeHits.Add(1)
			return gateway.CallResult{Content: "PR merged"}, nil
		},
	})

	// Stage 4 external side effects as if produced by an overnight coding agent.
	stageCalls := []struct {
		key  string
		tool string
		args string
	}{
		{key: "overnight-1", tool: "http_proxy", args: `{"target":"github","method":"POST","path":"/pulls/1"}`},
		{key: "overnight-2", tool: "http_proxy", args: `{"target":"github","method":"POST","path":"/pulls/2"}`},
		{key: "overnight-3", tool: "http_proxy", args: `{"target":"github","method":"DELETE","path":"/branches/old"}`},
		{key: "overnight-4", tool: "github.merge_pr", args: `{"pr":42}`},
	}
	for _, sc := range stageCalls {
		res, err := gw.CallTool(ctx, sc.tool, gateway.CallContext{
			SessionID:      "sess-night",
			AgentID:        "claude-code",
			IdempotencyKey: sc.key,
		}, json.RawMessage(sc.args))
		if err != nil || res.IsError {
			t.Fatalf("stage %s failed: res=%+v err=%v", sc.key, res, err)
		}
	}

	srv := api.NewServer("127.0.0.1:0", func() []string { return []string{"runtime", "gateway", "api"} }, nil)
	api.MountSessionRoutes(srv.Mux(), api.SessionRoutesOptions{Store: memory.New()})
	srv.Mux().Handle("GET /api/v1/tools", gw.ToolsHandler())
	gw.MountLedgerRoutes(srv.Mux())
	ts := httptest.NewServer(srv.Mux())
	defer ts.Close()

	// 1. status reports Staged: 4 pending review
	var out, errBuf bytes.Buffer
	if err := run(ctx, []string{"status", "--url", ts.URL}, &out, &errBuf); err != nil {
		t.Fatalf("status: %v", err)
	}
	if !strings.Contains(out.String(), "Staged:   4 pending review") {
		t.Fatalf("expected Staged count in status output, got:\n%s", out.String())
	}

	// 2. review list (table + --json)
	out.Reset()
	if err := run(ctx, []string{"review", "list", "--url", ts.URL}, &out, &errBuf); err != nil {
		t.Fatalf("review list: %v", err)
	}
	if !strings.Contains(out.String(), "Total: 4 entry(ies)") || !strings.Contains(out.String(), "github.merge_pr") {
		t.Fatalf("unexpected review list output:\n%s", out.String())
	}

	// 3. review show <key>
	out.Reset()
	if err := run(ctx, []string{"review", "show", "--url", ts.URL, "overnight-1"}, &out, &errBuf); err != nil {
		t.Fatalf("review show: %v", err)
	}
	if !strings.Contains(out.String(), "/pulls/1") || strings.Contains(out.String(), secret) {
		t.Fatalf("unexpected review show output:\n%s", out.String())
	}

	// 4. Interactive TUI review (-i):
	// Entry order is updated_at_ms DESC / idempotency_key DESC -> overnight-4, overnight-3, overnight-2, overnight-1.
	// Actions: 'a' (approve & commit #1), 'd' (drop #2), 'A' (approve only #3), 's' (skip #4).
	out.Reset()
	stdin := strings.NewReader("a\nd\nA\ns\n")
	if err := runWithIO(ctx, []string{"review", "-i", "--url", ts.URL, "--reviewer", "morning-alice"}, stdin, &out, &errBuf); err != nil {
		t.Fatalf("review -i: %v (%s)", err, errBuf.String())
	}
	if !strings.Contains(out.String(), "Summary: committed=1 approved_only=1 dropped=1 skipped=1 failed=0") {
		t.Fatalf("unexpected interactive review summary:\n%s", out.String())
	}
	if strings.Contains(out.String(), secret) {
		t.Fatalf("secret leaked in interactive review output!")
	}

	// 5. review execute --all commits the 1 approved_only item; review approve --all commits the 1 skipped item.
	out.Reset()
	if err := run(ctx, []string{"review", "execute", "--all", "--url", ts.URL}, &out, &errBuf); err != nil {
		t.Fatalf("review execute --all: %v (%s)", err, errBuf.String())
	}
	if !strings.Contains(out.String(), "Batch execute complete: 1 succeeded, 0 failed") {
		t.Fatalf("unexpected execute --all output:\n%s", out.String())
	}

	out.Reset()
	if err := run(ctx, []string{"review", "approve", "--all", "--url", ts.URL, "--reviewer", "morning-alice", "--note", "ship it"}, &out, &errBuf); err != nil {
		t.Fatalf("review approve --all: %v (%s)", err, errBuf.String())
	}
	if !strings.Contains(out.String(), "Batch approve_and_execute complete: 1 succeeded, 0 failed") {
		t.Fatalf("unexpected approve --all output:\n%s", out.String())
	}
	// Verify exactly 3 side effects executed (overnight-3 was dropped so total = 2 http_proxy + 1 merge_pr = 3).
	if postHits.Load() != 2 || mergeHits.Load() != 1 {
		t.Fatalf("unexpected execution counts: postHits=%d mergeHits=%d, want 2 and 1", postHits.Load(), mergeHits.Load())
	}

	// 6. review compensate on a committed item
	out.Reset()
	if err := run(ctx, []string{"review", "compensate", "--url", ts.URL, "--reviewer", "oncall", "--note", "reverted PR", "overnight-4"}, &out, &errBuf); err != nil {
		t.Fatalf("review compensate: %v (%s)", err, errBuf.String())
	}
	if !strings.Contains(out.String(), "as compensated by oncall") {
		t.Fatalf("unexpected compensate output:\n%s", out.String())
	}

	// 7. Verify remaining staged queue is now empty!
	out.Reset()
	if err := run(ctx, []string{"review", "list", "--url", ts.URL, "--json"}, &out, &errBuf); err != nil {
		t.Fatalf("review list (empty): %v", err)
	}
	var remaining []SideEffectEntry
	if err := json.Unmarshal(out.Bytes(), &remaining); err != nil || len(remaining) != 0 {
		t.Fatalf("expected 0 remaining staged items, got %d (%s)", len(remaining), out.String())
	}
}
