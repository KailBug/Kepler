package gateway_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/KailBug/Kepler/internal/controlplane"
	"github.com/KailBug/Kepler/internal/gateway"
)

func TestGatewayRBACIdentityAuthAntiSpoofingAndAudit(t *testing.T) {
	const (
		sreToken    = "kp_tok_ops_sre_9911"
		workerToken = "kp_tok_acme_worker_9922"
		guestToken  = "kp_tok_public_guest_9933"
	)

	policyYAML := `
default_effect: allow
require_auth: true

principals:
  - token: "` + sreToken + `"
    tenant: "ops"
    agent_id: "sre-agent"
  - token: "` + workerToken + `"
    tenant: "acme"
  - token: "` + guestToken + `"
    tenant: "public"
    agent_id: "guest-agent"

rbac:
  - tenant: "public"
    agent_id: "*"
    tool: "*"
    effect: deny
    reason: "public tenant is not permitted to invoke tools"
  - tenant: "ops"
    agent_id: "sre-agent"
    tool: "deploy_service"
    effect: allow
    reason: "sre-agent is pre-authorized for deployments"
  - tenant: "acme"
    agent_id: "readonly-*"
    tool: "deploy_service"
    effect: deny
    reason: "readonly agents in acme cannot deploy services"

tools:
  deploy_service:
    effect: require_approval
    reason: "deployments require manual approval by default"
`
	policy, err := controlplane.ParsePolicy([]byte(policyYAML))
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}

	gw := gateway.New(gateway.NewMemoryStore())
	gw.SetPolicy(policy)
	gw.SetSessionAgentResolver(func(_ context.Context, sessionID string) string {
		if sessionID == "sess-acme-ro" {
			return "readonly-bot"
		}
		if sessionID == "sess-acme-dev" {
			return "dev-bot"
		}
		return ""
	})

	var deployCount atomic.Int32
	if err := gw.Register(gateway.Tool{
		Metadata: gateway.ToolMetadata{
			Name:        "deploy_service",
			Description: "Deploy a production service",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"service":{"type":"string"}}}`),
		},
		Handler: func(_ context.Context, call gateway.CallContext, _ json.RawMessage) (gateway.CallResult, error) {
			n := deployCount.Add(1)
			return gateway.CallResult{
				Content: "deployed#" + string(rune('0'+n)) + " by=" + call.TenantID + "/" + call.AgentID + " tok=" + sreToken,
			}, nil
		},
	}); err != nil {
		t.Fatalf("Register deploy_service: %v", err)
	}

	mux := http.NewServeMux()
	mux.Handle("/mcp", gw.MCPHandler())
	mux.Handle("GET /api/v1/tools", gw.ToolsHandler())
	mux.Handle("GET /api/v1/audit", gw.AuditHandler())
	ts := httptest.NewServer(mux)
	defer ts.Close()

	// 1. Missing token when require_auth=true -> 401 Unauthorized + denied audit recorded
	unauthResp, _ := postRPC(t, ts.URL+"/mcp", map[string]string{
		"X-Kepler-Tenant":   "ops",
		"X-Kepler-Agent-Id": "sre-agent",
	}, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params":  map[string]any{"name": "deploy_service", "arguments": map[string]any{"service": "orders"}},
	})
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for missing token, got %d", unauthResp.StatusCode)
	}

	// 2. Invalid token -> 401 Unauthorized + denied audit recorded
	badTokResp, _ := postRPC(t, ts.URL+"/mcp", map[string]string{
		"Authorization": "Bearer invalid-forged-token",
	}, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params":  map[string]any{"name": "deploy_service", "arguments": map[string]any{"service": "orders"}},
	})
	if badTokResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for invalid token, got %d", badTokResp.StatusCode)
	}

	// 3. Anti-spoofing: guest token attempting to impersonate ops/sre-agent via headers & _meta MUST be pinned to public/guest-agent and denied!
	spoofResp, spoofBody := postRPC(t, ts.URL+"/mcp", map[string]string{
		"Authorization":       "Bearer " + guestToken,
		"X-Kepler-Tenant":     "ops",
		"X-Kepler-Agent-Id":   "sre-agent",
		"X-Kepler-Session-Id": "sess-spoof",
	}, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "deploy_service",
			"arguments": map[string]any{"service": "orders"},
			"_meta": map[string]any{
				"tenant":  "ops",
				"agentId": "sre-agent",
			},
		},
	})
	if spoofResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 JSON-RPC policy denial, got HTTP %d", spoofResp.StatusCode)
	}
	spoofRes := spoofBody["result"].(map[string]any)
	if spoofRes["isError"] != true || !strings.Contains(spoofRes["content"].([]any)[0].(map[string]any)["text"].(string), "policy denied") {
		t.Fatalf("expected policy denied for guest spoofing attempt, got %v", spoofBody)
	}
	if deployCount.Load() != 0 {
		t.Fatalf("handler must not execute on denied call, deployCount=%d", deployCount.Load())
	}

	// 4. Tenant-scoped worker token + SessionAgentResolver ("sess-acme-ro" -> "readonly-bot") -> denied by acme readonly-* rule!
	_, roBody := postRPC(t, ts.URL+"/mcp", map[string]string{
		"Authorization":       "Bearer " + workerToken,
		"X-Kepler-Session-Id": "sess-acme-ro",
	}, map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params":  map[string]any{"name": "deploy_service", "arguments": map[string]any{"service": "billing"}},
	})
	if roBody["result"].(map[string]any)["isError"] != true {
		t.Fatalf("expected readonly-bot in acme to be denied, got %v", roBody)
	}
	if deployCount.Load() != 0 {
		t.Fatalf("deployCount=%d after readonly denial, want 0", deployCount.Load())
	}

	// 5. Authorized SRE token -> tools/list shows requireApproval=false (RBAC allow override), tools/call succeeds & scrubs token leak!
	_, sreList := postRPC(t, ts.URL+"/mcp", map[string]string{
		"Authorization": "Bearer " + sreToken,
	}, map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "tools/list",
	})
	sreTool := sreList["result"].(map[string]any)["tools"].([]any)[0].(map[string]any)
	if sreTool["_meta"] != nil {
		t.Fatalf("expected sre-agent deploy_service not to require approval, got %v", sreTool)
	}

	// Meanwhile acme/dev-bot querying GET /api/v1/tools?tenantId=acme&agentId=dev-bot sees require_approval!
	devToolsResp, err := http.Get(ts.URL + "/api/v1/tools?tenantId=acme&agentId=dev-bot")
	if err != nil {
		t.Fatalf("GET /api/v1/tools: %v", err)
	}
	var devTools struct {
		Tools []gateway.ToolMetadata `json:"tools"`
	}
	_ = json.NewDecoder(devToolsResp.Body).Decode(&devTools)
	_ = devToolsResp.Body.Close()
	if len(devTools.Tools) != 1 || devTools.Tools[0].PolicyEffect != controlplane.EffectRequireApproval || !devTools.Tools[0].RequireApproval {
		t.Fatalf("expected acme/dev-bot to see require_approval, got %+v", devTools.Tools)
	}

	_, sreCall := postRPC(t, ts.URL+"/mcp", map[string]string{
		"Authorization":       "Bearer " + sreToken,
		"X-Kepler-Session-Id": "sess-ops-1",
	}, map[string]any{
		"jsonrpc": "2.0",
		"id":      6,
		"method":  "tools/call",
		"params":  map[string]any{"name": "deploy_service", "arguments": map[string]any{"service": "orders"}},
	})
	sreOut := sreCall["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if deployCount.Load() != 1 || !strings.Contains(sreOut, "by=ops/sre-agent") {
		t.Fatalf("unexpected sre execution output: count=%d out=%q", deployCount.Load(), sreOut)
	}
	if strings.Contains(sreOut, sreToken) || !strings.Contains(sreOut, "[REDACTED]") {
		t.Fatalf("configured principal token was not scrubbed from output: %q", sreOut)
	}

	// 6. Verify audit filtering via GET /api/v1/audit?tenantId=&agentId=
	checkAudit := func(query string, wantLen int, wantStatus, wantTenant, wantAgent string) {
		t.Helper()
		resp, err := http.Get(ts.URL + "/api/v1/audit?" + query)
		if err != nil {
			t.Fatalf("GET audit?%s: %v", query, err)
		}
		defer resp.Body.Close()
		var body struct {
			Entries []gateway.AuditEntry `json:"entries"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatalf("decode audit: %v", err)
		}
		if len(body.Entries) != wantLen {
			t.Fatalf("audit?%s len=%d, want %d: %+v", query, len(body.Entries), wantLen, body.Entries)
		}
		if wantLen > 0 {
			got := body.Entries[0]
			if got.Status != wantStatus || got.TenantID != wantTenant || got.AgentID != wantAgent {
				t.Fatalf("audit?%s[0] = %+v, want status=%s tenant=%s agent=%s", query, got, wantStatus, wantTenant, wantAgent)
			}
		}
	}

	checkAudit("tenantId=public&agentId=guest-agent", 1, "denied", "public", "guest-agent")
	checkAudit("tenantId=acme&agentId=readonly-bot", 1, "denied", "acme", "readonly-bot")
	checkAudit("tenantId=ops&agentId=sre-agent", 2, "ok", "ops", "sre-agent") // newest=authorized ok, older=unauthenticated spoofed fallback
}
