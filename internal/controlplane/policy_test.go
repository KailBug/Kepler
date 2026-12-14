package controlplane

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseAndEvaluatePolicy(t *testing.T) {
	yamlText := `
default_effect: allow
tools:
  python_exec:
    effect: allow
  http_proxy:
    effect: require_approval
    reason: "external credential proxy requires manual approval"
  shell_exec:
    effect: deny
    reason: "direct host shell execution is forbidden in production"
`
	dir := t.TempDir()
	path := filepath.Join(dir, "policy.yaml")
	if err := os.WriteFile(path, []byte(yamlText), 0o644); err != nil {
		t.Fatalf("write policy file: %v", err)
	}

	p, err := LoadPolicyFile(path)
	if err != nil {
		t.Fatalf("LoadPolicyFile: %v", err)
	}

	if d := p.EvaluateTool("python_exec"); d.Effect != EffectAllow {
		t.Fatalf("python_exec = %+v, want allow", d)
	}
	if d := p.EvaluateTool("http_proxy"); d.Effect != EffectRequireApproval || d.Reason == "" {
		t.Fatalf("http_proxy = %+v, want require_approval with reason", d)
	}
	if d := p.EvaluateTool("shell_exec"); d.Effect != EffectDeny || d.Reason == "" {
		t.Fatalf("shell_exec = %+v, want deny with reason", d)
	}
	if d := p.EvaluateTool("unknown_tool"); d.Effect != EffectAllow {
		t.Fatalf("unknown_tool = %+v, want default allow", d)
	}

	if _, err := ParsePolicy([]byte(`tools: { bad: { effect: explode } }`)); err == nil {
		t.Fatal("expected error for invalid effect")
	}
}

func TestParseUpstreamsAndNamespacedEvaluation(t *testing.T) {
	yamlText := `
default_effect: allow

upstreams:
  - name: github
    transport: http
    url: "https://mcp.internal.example/github/mcp"
    headers:
      Authorization: "Bearer ghp_secret_token"
    timeout: 20s

  - name: fs
    transport: stdio
    command: "npx"
    args: ["-y", "@modelcontextprotocol/server-filesystem", "/workspace"]
    env:
      FS_MODE: "readonly"
    sandbox: true
    sandbox_image: "node:22-alpine"

  - name: legacy_demo
    transport: http
    url: "http://127.0.0.1:9100/mcp"
    disabled: true

tools:
  github.*:
    effect: require_approval
    reason: "GitHub mutations require human review by default"
  github.search_issues:
    effect: allow
  github.delete_repository:
    effect: deny
    reason: "Repository deletion is prohibited"
  fs.write_file:
    effect: require_approval
    reason: "Writing files via fs MCP server requires approval"
`
	p, err := ParsePolicy([]byte(yamlText))
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}

	upstreams := p.ConfiguredUpstreams()
	if len(upstreams) != 3 {
		t.Fatalf("len(upstreams) = %d, want 3", len(upstreams))
	}

	gh := upstreams[0]
	if gh.Name != "github" || gh.Transport != UpstreamTransportHTTP || gh.Timeout != 20*time.Second {
		t.Fatalf("unexpected github upstream: %+v", gh)
	}
	if gh.Headers["Authorization"] != "Bearer ghp_secret_token" {
		t.Fatalf("unexpected github headers: %+v", gh.Headers)
	}

	fsUp := upstreams[1]
	if fsUp.Name != "fs" || fsUp.Transport != UpstreamTransportStdio || fsUp.Command != "npx" {
		t.Fatalf("unexpected fs upstream: %+v", fsUp)
	}
	if fsUp.Timeout != DefaultUpstreamTimeout {
		t.Fatalf("fs default timeout = %v, want %v", fsUp.Timeout, DefaultUpstreamTimeout)
	}
	if !fsUp.Sandbox || fsUp.SandboxImage != "node:22-alpine" {
		t.Fatalf("expected sandbox=true with image, got %+v", fsUp)
	}

	if !upstreams[2].Disabled {
		t.Fatalf("expected legacy_demo disabled=true")
	}

	// Defensive copy check
	upstreams[0].Headers["Authorization"] = "mutated"
	if p.ConfiguredUpstreams()[0].Headers["Authorization"] != "Bearer ghp_secret_token" {
		t.Fatal("ConfiguredUpstreams did not return a defensive copy")
	}

	// Precedence: exact "upstream.tool" > "upstream.*" > default_effect
	if d := p.EvaluateTool("github.search_issues"); d.Effect != EffectAllow {
		t.Fatalf("github.search_issues = %+v, want allow (exact override)", d)
	}
	if d := p.EvaluateTool("github.create_issue"); d.Effect != EffectRequireApproval || !strings.Contains(d.Reason, "GitHub") {
		t.Fatalf("github.create_issue = %+v, want require_approval (wildcard)", d)
	}
	if d := p.EvaluateTool("github.delete_repository"); d.Effect != EffectDeny {
		t.Fatalf("github.delete_repository = %+v, want deny (exact override)", d)
	}
	if d := p.EvaluateTool("fs.read_file"); d.Effect != EffectAllow {
		t.Fatalf("fs.read_file = %+v, want allow (default_effect)", d)
	}
	if d := p.EvaluateTool("fs.write_file"); d.Effect != EffectRequireApproval {
		t.Fatalf("fs.write_file = %+v, want require_approval", d)
	}
}

func TestNamespaceToolHelpers(t *testing.T) {
	if got := NamespaceTool("github", "list_prs"); got != "github.list_prs" {
		t.Fatalf("NamespaceTool = %q, want github.list_prs", got)
	}
	u, tool, ok := SplitNamespacedTool("github.list_prs")
	if !ok || u != "github" || tool != "list_prs" {
		t.Fatalf("SplitNamespacedTool(github.list_prs) = (%q, %q, %v)", u, tool, ok)
	}
	// Remote tool names with sub-dots stay intact on the tool side
	u, tool, ok = SplitNamespacedTool("k8s.pods.list")
	if !ok || u != "k8s" || tool != "pods.list" {
		t.Fatalf("SplitNamespacedTool(k8s.pods.list) = (%q, %q, %v)", u, tool, ok)
	}
	for _, invalid := range []string{"python_exec", ".leading", "trailing.", "bad name.tool", ""} {
		if _, _, ok := SplitNamespacedTool(invalid); ok {
			t.Fatalf("expected SplitNamespacedTool(%q) to return ok=false", invalid)
		}
	}
}

func TestUpstreamValidationErrors(t *testing.T) {
	cases := []struct {
		name string
		yaml string
		want string
	}{
		{
			name: "missing name",
			yaml: `upstreams: [{ transport: http, url: "http://127.0.0.1:8080/mcp" }]`,
			want: "upstream name is required",
		},
		{
			name: "invalid name with dot",
			yaml: `upstreams: [{ name: "git.hub", transport: http, url: "http://127.0.0.1:8080/mcp" }]`,
			want: "invalid upstream name",
		},
		{
			name: "duplicate name",
			yaml: `
upstreams:
  - { name: "dup", transport: http, url: "http://127.0.0.1:8081/mcp" }
  - { name: "dup", transport: stdio, command: "echo" }
`,
			want: "duplicate upstream name",
		},
		{
			name: "unsupported transport",
			yaml: `upstreams: [{ name: "x", transport: grpc, url: "http://127.0.0.1:8080" }]`,
			want: "unsupported transport",
		},
		{
			name: "http missing url",
			yaml: `upstreams: [{ name: "x", transport: http }]`,
			want: "url is required",
		},
		{
			name: "http invalid scheme",
			yaml: `upstreams: [{ name: "x", transport: http, url: "ftp://example.com/mcp" }]`,
			want: "invalid url",
		},
		{
			name: "http with command",
			yaml: `upstreams: [{ name: "x", transport: http, url: "http://127.0.0.1:8080/mcp", command: "node" }]`,
			want: "command/args cannot be set",
		},
		{
			name: "http with sandbox",
			yaml: `upstreams: [{ name: "x", transport: http, url: "http://127.0.0.1:8080/mcp", sandbox: true }]`,
			want: "sandbox options are only supported for stdio",
		},
		{
			name: "stdio missing command",
			yaml: `upstreams: [{ name: "x", transport: stdio }]`,
			want: "command is required",
		},
		{
			name: "stdio with url",
			yaml: `upstreams: [{ name: "x", transport: stdio, command: "node", url: "http://127.0.0.1:8080" }]`,
			want: "url/headers cannot be set",
		},
		{
			name: "stdio sandbox_image without sandbox",
			yaml: `upstreams: [{ name: "x", transport: stdio, command: "python3", sandbox_image: "python:3.12-alpine" }]`,
			want: "sandbox_image requires sandbox: true",
		},
		{
			name: "negative timeout",
			yaml: `upstreams: [{ name: "x", transport: stdio, command: "python3", timeout: -5s }]`,
			want: "timeout must be non-negative",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParsePolicy([]byte(tc.yaml))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ParsePolicy error = %v, want substring %q", err, tc.want)
			}
		})
	}

	// Ensure deploy/policy.example.yaml parses cleanly.
	examplePath := filepath.Join("..", "..", "deploy", "policy.example.yaml")
	if _, err := LoadPolicyFile(examplePath); err != nil {
		t.Fatalf("LoadPolicyFile(%s): %v", examplePath, err)
	}
}

func TestRBACAndPrincipalAuthentication(t *testing.T) {
	yamlText := `
default_effect: allow
require_auth: true

principals:
  - token: "tok-ops-sre-1111"
    tenant: "ops"
    agent_id: "sre-agent"
  - token: "tok-acme-ro-2222"
    tenant: "acme"
    agent_id: "readonly-analyst"
  - token: "tok-public-3333"
    tenant: "public"
    agent_id: "guest"

rbac:
  - tenant: "public"
    agent_id: "*"
    tool: "*"
    effect: deny
    reason: "public tenant locked down"
  - tenant: "ops"
    agent_id: "sre-agent"
    tool: "http_proxy"
    effect: allow
    reason: "sre pre-approved"
  - tenant: "acme"
    agent_id: "readonly-*"
    tool: "fs.*"
    effect: deny
    reason: "readonly agents cannot access fs tools"

tools:
  http_proxy:
    effect: require_approval
    reason: "default http_proxy requires approval"
  python_exec:
    effect: allow
`
	p, err := ParsePolicy([]byte(yamlText))
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	if !p.RequireAuthentication() || !p.HasCredentials() {
		t.Fatal("expected RequireAuthentication=true and HasCredentials=true")
	}
	if len(p.ConfiguredSecretTokens()) != 3 {
		t.Fatalf("ConfiguredSecretTokens = %v, want 3 tokens", p.ConfiguredSecretTokens())
	}

	// Token authentication
	sre, ok := p.AuthenticateToken("tok-ops-sre-1111")
	if !ok || sre.TenantID != "ops" || sre.AgentID != "sre-agent" {
		t.Fatalf("AuthenticateToken(sre) = (%+v, %v)", sre, ok)
	}
	if _, ok := p.AuthenticateToken("wrong-token"); ok {
		t.Fatal("expected wrong-token to fail authentication")
	}
	if _, ok := p.AuthenticateToken(""); ok {
		t.Fatal("expected empty token to fail authentication")
	}

	// RBAC evaluation precedence
	if d := p.Evaluate(sre, "http_proxy"); d.Effect != EffectAllow {
		t.Fatalf("sre http_proxy = %+v, want allow (RBAC override)", d)
	}
	if d := p.Evaluate(Principal{TenantID: "acme", AgentID: "normal-dev"}, "http_proxy"); d.Effect != EffectRequireApproval {
		t.Fatalf("acme normal-dev http_proxy = %+v, want require_approval (fallback to tools)", d)
	}
	if d := p.Evaluate(Principal{TenantID: "acme", AgentID: "readonly-analyst"}, "fs.write_file"); d.Effect != EffectDeny {
		t.Fatalf("acme readonly-analyst fs.write_file = %+v, want deny", d)
	}
	if d := p.Evaluate(Principal{TenantID: "acme", AgentID: "readonly-analyst"}, "python_exec"); d.Effect != EffectAllow {
		t.Fatalf("acme readonly-analyst python_exec = %+v, want allow", d)
	}
	if d := p.Evaluate(Principal{TenantID: "public", AgentID: "guest"}, "python_exec"); d.Effect != EffectDeny {
		t.Fatalf("public guest python_exec = %+v, want deny", d)
	}

	// Validation error cases for principals & rbac
	badCases := []struct {
		name string
		yaml string
		want string
	}{
		{
			name: "require_auth without principals",
			yaml: `require_auth: true`,
			want: "requires at least one entry in principals",
		},
		{
			name: "principal missing token",
			yaml: `principals: [{ tenant: "acme", agent_id: "bot" }]`,
			want: "token is required",
		},
		{
			name: "principal missing both tenant and agent_id",
			yaml: `principals: [{ token: "tok-1" }]`,
			want: "at least one of tenant or agent_id is required",
		},
		{
			name: "duplicate principal token",
			yaml: `
principals:
  - { token: "dup", tenant: "a" }
  - { token: "dup", tenant: "b" }
`,
			want: "duplicate token",
		},
		{
			name: "rbac missing tool",
			yaml: `rbac: [{ tenant: "acme", effect: deny }]`,
			want: "tool pattern is required",
		},
		{
			name: "rbac invalid effect",
			yaml: `rbac: [{ tenant: "acme", tool: "*", effect: vanish }]`,
			want: "unsupported policy effect",
		},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParsePolicy([]byte(tc.yaml)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ParsePolicy(%s) err = %v, want substring %q", tc.name, err, tc.want)
			}
		})
	}
}

func TestSideEffectPolicyRulesAndDomainMatching(t *testing.T) {
	yamlText := `
default_effect: allow
side_effects:
  mode: auto
  default_write_effect: stage
  read_only_passthrough: true
  http_rules:
    - methods: ["get", "head"]
      domains: ["*"]
      effect: allow
    - methods: ["post", "delete"]
      domains: ["api.github.com", "*.stripe.com"]
      effect: stage
      risk_level: high
      reason: "Sensitive external write"
tools:
  github.create_release:
    effect: stage
    reason: "Releases require manual review"
`
	p, err := ParsePolicy([]byte(yamlText))
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	se := p.ConfiguredSideEffectPolicy()
	if se.EffectiveMode() != SideEffectModeAuto || se.EffectiveDefaultWriteEffect() != EffectStage || !se.EffectiveReadOnlyPassthrough() {
		t.Fatalf("unexpected side effect policy: %+v", se)
	}

	if dec, ok := p.EvaluateExplicit(Principal{}, "github.create_release"); !ok || dec.Effect != EffectStage {
		t.Fatalf("EvaluateExplicit(github.create_release) = (%+v, %v), want stage/true", dec, ok)
	}
	if _, ok := p.EvaluateExplicit(Principal{}, "unconfigured.tool"); ok {
		t.Fatal("EvaluateExplicit(unconfigured.tool) expected matched=false")
	}

	if dec, _, matched := se.EvaluateHTTP("GET", "api.github.com"); !matched || dec.Effect != EffectAllow {
		t.Fatalf("EvaluateHTTP(GET, api.github.com) = (%+v, %v)", dec, matched)
	}
	if dec, risk, matched := se.EvaluateHTTP("POST", "api.stripe.com"); !matched || dec.Effect != EffectStage || risk != RiskHigh {
		t.Fatalf("EvaluateHTTP(POST, api.stripe.com) = (%+v, %q, %v)", dec, risk, matched)
	}
	if _, _, matched := se.EvaluateHTTP("POST", "evilstripe.com"); matched {
		t.Fatal("*.stripe.com must NOT match evilstripe.com")
	}

	// Validation errors
	if _, err := ParsePolicy([]byte(`side_effects: { mode: turbo }`)); err == nil || !strings.Contains(err.Error(), "unsupported mode") {
		t.Fatalf("expected unsupported mode error, got %v", err)
	}
	if _, err := ParsePolicy([]byte(`side_effects: { http_rules: [{ effect: stage, risk_level: extreme }] }`)); err == nil || !strings.Contains(err.Error(), "unsupported risk_level") {
		t.Fatalf("expected unsupported risk_level error, got %v", err)
	}
}
