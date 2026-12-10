package controlplane

import (
	"crypto/subtle"
	"fmt"
	"maps"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	EffectAllow           = "allow"
	EffectRequireApproval = "require_approval"
	EffectDeny            = "deny"

	UpstreamTransportHTTP  = "http"
	UpstreamTransportStdio = "stdio"

	DefaultUpstreamTimeout = 15 * time.Second
)

// Principal identifies the caller (tenant and agent) invoking or listing MCP tools.
type Principal struct {
	TenantID string `json:"tenantId,omitempty"`
	AgentID  string `json:"agentId,omitempty"`
}

// ToolDecision is the outcome of evaluating a tool against the governance policy.
type ToolDecision struct {
	Effect string `json:"effect"`
	Reason string `json:"reason,omitempty"`
}

// PolicyEngine decouples MCP Gateway from concrete policy backends (static YAML, OPA, RBAC).
type PolicyEngine interface {
	EvaluateTool(toolName string) ToolDecision
}

// RBACPolicyEngine extends PolicyEngine with caller Principal-aware RBAC evaluation.
type RBACPolicyEngine interface {
	PolicyEngine
	Evaluate(principal Principal, toolName string) ToolDecision
}

// PrincipalAuthenticator is an optional interface implemented by PolicyEngines that bind
// static bearer/API tokens to verified (tenant, agentId) identities.
type PrincipalAuthenticator interface {
	// RequireAuthentication reports whether unauthenticated callers without a valid token must be rejected.
	RequireAuthentication() bool
	// HasCredentials reports whether any token-to-principal bindings are configured.
	HasCredentials() bool
	// AuthenticateToken resolves a bearer/API token into a verified Principal using constant-time comparison.
	AuthenticateToken(token string) (Principal, bool)
}

// SecretTokensProvider is an optional interface exposing configured auth tokens so Gateway
// can register them with its secret scrubber to prevent accidental leakage.
type SecretTokensProvider interface {
	ConfiguredSecretTokens() []string
}

// UpstreamPolicyProvider is an optional interface implemented by PolicyEngines
// that also declare external MCP upstream servers to be proxied by the Gateway.
type UpstreamPolicyProvider interface {
	ConfiguredUpstreams() []UpstreamConfig
}

// ToolRule declares governance behavior for a single MCP tool (or "<upstream>.*" wildcard).
type ToolRule struct {
	Effect string `yaml:"effect" json:"effect"`
	Reason string `yaml:"reason,omitempty" json:"reason,omitempty"`
}

// PrincipalCredential binds a caller bearer token / API key to an authoritative Principal.
type PrincipalCredential struct {
	Token    string `yaml:"token" json:"token"`
	TenantID string `yaml:"tenant,omitempty" json:"tenant,omitempty"`
	AgentID  string `yaml:"agent_id,omitempty" json:"agentId,omitempty"`
}

// RBACRule matches (tenant, agent_id, tool) patterns in declaration order.
// Supported patterns:
//   - tenant / agent_id: exact match, prefix wildcard ("readonly-*"), or "*" (omitted defaults to "*")
//   - tool: exact match ("http_proxy", "fs.write_file"), upstream wildcard ("fs.*"), prefix wildcard, or "*"
type RBACRule struct {
	TenantID string `yaml:"tenant,omitempty" json:"tenant,omitempty"`
	AgentID  string `yaml:"agent_id,omitempty" json:"agentId,omitempty"`
	Tool     string `yaml:"tool" json:"tool"`
	Effect   string `yaml:"effect" json:"effect"`
	Reason   string `yaml:"reason,omitempty" json:"reason,omitempty"`
}

// UpstreamConfig declares an external MCP server proxied and governed by Kepler Gateway.
// Tools exposed by the upstream are namespaced as "<name>.<tool>".
type UpstreamConfig struct {
	Name         string            `yaml:"name" json:"name"`
	Transport    string            `yaml:"transport" json:"transport"` // "http" | "stdio"
	URL          string            `yaml:"url,omitempty" json:"url,omitempty"`
	Headers      map[string]string `yaml:"headers,omitempty" json:"headers,omitempty"`
	Command      string            `yaml:"command,omitempty" json:"command,omitempty"`
	Args         []string          `yaml:"args,omitempty" json:"args,omitempty"`
	Env          map[string]string `yaml:"env,omitempty" json:"env,omitempty"`
	WorkDir      string            `yaml:"work_dir,omitempty" json:"workDir,omitempty"`
	Timeout      time.Duration     `yaml:"timeout,omitempty" json:"timeout,omitempty"`
	Sandbox      bool              `yaml:"sandbox,omitempty" json:"sandbox,omitempty"`
	SandboxImage string            `yaml:"sandbox_image,omitempty" json:"sandboxImage,omitempty"`
	Disabled     bool              `yaml:"disabled,omitempty" json:"disabled,omitempty"`
}

// Clone returns a deep copy of UpstreamConfig.
func (u UpstreamConfig) Clone() UpstreamConfig {
	cp := u
	if u.Headers != nil {
		cp.Headers = maps.Clone(u.Headers)
	}
	if u.Args != nil {
		cp.Args = slices.Clone(u.Args)
	}
	if u.Env != nil {
		cp.Env = maps.Clone(u.Env)
	}
	return cp
}

// StaticPolicy represents a declarative YAML/JSON policy file.
type StaticPolicy struct {
	DefaultEffect string                `yaml:"default_effect,omitempty" json:"defaultEffect,omitempty"`
	RequireAuth   bool                  `yaml:"require_auth,omitempty" json:"requireAuth,omitempty"`
	Principals    []PrincipalCredential `yaml:"principals,omitempty" json:"principals,omitempty"`
	RBAC          []RBACRule            `yaml:"rbac,omitempty" json:"rbac,omitempty"`
	Tools         map[string]ToolRule   `yaml:"tools,omitempty" json:"tools,omitempty"`
	Upstreams     []UpstreamConfig      `yaml:"upstreams,omitempty" json:"upstreams,omitempty"`
}

var (
	_ PolicyEngine           = (*StaticPolicy)(nil)
	_ RBACPolicyEngine       = (*StaticPolicy)(nil)
	_ PrincipalAuthenticator = (*StaticPolicy)(nil)
	_ SecretTokensProvider   = (*StaticPolicy)(nil)
	_ UpstreamPolicyProvider = (*StaticPolicy)(nil)
)

// NamespaceTool builds the canonical "<upstream>.<tool>" tool identifier exposed by Kepler Gateway.
func NamespaceTool(upstreamName, remoteToolName string) string {
	return strings.TrimSpace(upstreamName) + "." + strings.TrimSpace(remoteToolName)
}

// SplitNamespacedTool splits "<upstream>.<tool>" into its upstream name and remote tool name.
// Returns ok=false if fullName does not contain a non-empty upstream and remote tool segment.
func SplitNamespacedTool(fullName string) (upstreamName, remoteToolName string, ok bool) {
	u, t, found := strings.Cut(strings.TrimSpace(fullName), ".")
	if !found || u == "" || t == "" || !isValidUpstreamName(u) {
		return "", "", false
	}
	return u, t, true
}

// LoadPolicyFile loads and validates a YAML or JSON policy file from disk.
func LoadPolicyFile(path string) (*StaticPolicy, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read policy file %q: %w", path, err)
	}
	return ParsePolicy(raw)
}

// ParsePolicy parses YAML (which is a superset of JSON) into a validated StaticPolicy.
func ParsePolicy(raw []byte) (*StaticPolicy, error) {
	var p StaticPolicy
	if err := yaml.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("parse policy: %w", err)
	}
	if p.DefaultEffect == "" {
		p.DefaultEffect = EffectAllow
	}
	if err := validateEffect(p.DefaultEffect); err != nil {
		return nil, fmt.Errorf("default_effect: %w", err)
	}

	seenTokens := make(map[string]struct{}, len(p.Principals))
	for i := range p.Principals {
		cred := p.Principals[i]
		cred.Token = strings.TrimSpace(cred.Token)
		cred.TenantID = strings.TrimSpace(cred.TenantID)
		cred.AgentID = strings.TrimSpace(cred.AgentID)
		if cred.Token == "" {
			return nil, fmt.Errorf("principals[%d]: token is required", i)
		}
		if cred.TenantID == "" && cred.AgentID == "" {
			return nil, fmt.Errorf("principals[%d]: at least one of tenant or agent_id is required", i)
		}
		if _, dup := seenTokens[cred.Token]; dup {
			return nil, fmt.Errorf("principals[%d]: duplicate token", i)
		}
		seenTokens[cred.Token] = struct{}{}
		p.Principals[i] = cred
	}
	if p.RequireAuth && len(p.Principals) == 0 {
		return nil, fmt.Errorf("require_auth=true requires at least one entry in principals")
	}

	for i := range p.RBAC {
		rule := p.RBAC[i]
		rule.TenantID = strings.TrimSpace(rule.TenantID)
		if rule.TenantID == "" {
			rule.TenantID = "*"
		}
		rule.AgentID = strings.TrimSpace(rule.AgentID)
		if rule.AgentID == "" {
			rule.AgentID = "*"
		}
		rule.Tool = strings.TrimSpace(rule.Tool)
		if rule.Tool == "" {
			return nil, fmt.Errorf("rbac[%d]: tool pattern is required", i)
		}
		if rule.Effect == "" {
			rule.Effect = p.DefaultEffect
		}
		if err := validateEffect(rule.Effect); err != nil {
			return nil, fmt.Errorf("rbac[%d] (tool %q): %w", i, rule.Tool, err)
		}
		p.RBAC[i] = rule
	}

	for name, rule := range p.Tools {
		if strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("policy tool name cannot be empty")
		}
		if rule.Effect == "" {
			rule.Effect = p.DefaultEffect
		}
		if err := validateEffect(rule.Effect); err != nil {
			return nil, fmt.Errorf("tool %q: %w", name, err)
		}
		p.Tools[name] = rule
	}

	seenUpstreams := make(map[string]struct{}, len(p.Upstreams))
	for i := range p.Upstreams {
		norm, err := normalizeAndValidateUpstream(p.Upstreams[i])
		if err != nil {
			return nil, fmt.Errorf("upstreams[%d]: %w", i, err)
		}
		if _, dup := seenUpstreams[norm.Name]; dup {
			return nil, fmt.Errorf("upstreams[%d]: duplicate upstream name %q", i, norm.Name)
		}
		seenUpstreams[norm.Name] = struct{}{}
		p.Upstreams[i] = norm
	}

	return &p, nil
}

// RequireAuthentication reports whether unauthenticated requests must be rejected.
func (p *StaticPolicy) RequireAuthentication() bool {
	return p != nil && p.RequireAuth
}

// HasCredentials reports whether any token-to-principal bindings are configured.
func (p *StaticPolicy) HasCredentials() bool {
	return p != nil && len(p.Principals) > 0
}

// AuthenticateToken resolves a bearer/API token into a verified Principal using constant-time comparison.
func (p *StaticPolicy) AuthenticateToken(token string) (Principal, bool) {
	if p == nil {
		return Principal{}, false
	}
	tok := strings.TrimSpace(token)
	if tok == "" {
		return Principal{}, false
	}
	var matched Principal
	found := false
	for _, cred := range p.Principals {
		if subtle.ConstantTimeCompare([]byte(cred.Token), []byte(tok)) == 1 {
			matched = Principal{
				TenantID: cred.TenantID,
				AgentID:  cred.AgentID,
			}
			found = true
		}
	}
	return matched, found
}

// ConfiguredSecretTokens returns all configured authentication tokens for automatic log/output redaction.
func (p *StaticPolicy) ConfiguredSecretTokens() []string {
	if p == nil || len(p.Principals) == 0 {
		return nil
	}
	out := make([]string, 0, len(p.Principals))
	for _, c := range p.Principals {
		if c.Token != "" {
			out = append(out, c.Token)
		}
	}
	return out
}

// ConfiguredUpstreams returns a defensive copy of all declared UpstreamConfigs.
func (p *StaticPolicy) ConfiguredUpstreams() []UpstreamConfig {
	if p == nil || len(p.Upstreams) == 0 {
		return nil
	}
	out := make([]UpstreamConfig, len(p.Upstreams))
	for i, u := range p.Upstreams {
		out[i] = u.Clone()
	}
	return out
}

// EvaluateTool evaluates governance rules without caller identity context.
func (p *StaticPolicy) EvaluateTool(toolName string) ToolDecision {
	return p.Evaluate(Principal{}, toolName)
}

// Evaluate resolves governance decision for (principal, toolName) in precedence order:
//  1. First matching rule in RBAC (tenant × agent_id × tool)
//  2. Exact match in Tools (e.g. "github.delete_repo" or "python_exec")
//  3. Upstream wildcard match in Tools (e.g. "github.*")
//  4. DefaultEffect (fallback "allow")
func (p *StaticPolicy) Evaluate(principal Principal, toolName string) ToolDecision {
	if p == nil {
		return ToolDecision{Effect: EffectAllow}
	}
	tenant := strings.TrimSpace(principal.TenantID)
	agent := strings.TrimSpace(principal.AgentID)
	tool := strings.TrimSpace(toolName)

	for _, rule := range p.RBAC {
		if matchIdentityPattern(rule.TenantID, tenant) &&
			matchIdentityPattern(rule.AgentID, agent) &&
			matchToolPattern(rule.Tool, tool) {
			return ToolDecision{Effect: rule.Effect, Reason: rule.Reason}
		}
	}

	if rule, ok := p.Tools[tool]; ok {
		return ToolDecision{Effect: rule.Effect, Reason: rule.Reason}
	}
	if upstream, _, ok := SplitNamespacedTool(tool); ok {
		if rule, exists := p.Tools[upstream+".*"]; exists {
			return ToolDecision{Effect: rule.Effect, Reason: rule.Reason}
		}
	}
	if p.DefaultEffect != "" {
		return ToolDecision{Effect: p.DefaultEffect}
	}
	return ToolDecision{Effect: EffectAllow}
}

func matchIdentityPattern(pattern, value string) bool {
	if pattern == "" || pattern == "*" {
		return true
	}
	if prefix, ok := strings.CutSuffix(pattern, "*"); ok {
		return strings.HasPrefix(value, prefix)
	}
	return value == pattern
}

func matchToolPattern(pattern, toolName string) bool {
	if pattern == "*" {
		return true
	}
	if wantUpstream, ok := strings.CutSuffix(pattern, ".*"); ok && wantUpstream != "" {
		u, _, isNamespaced := SplitNamespacedTool(toolName)
		return isNamespaced && u == wantUpstream
	}
	if prefix, ok := strings.CutSuffix(pattern, "*"); ok {
		return strings.HasPrefix(toolName, prefix)
	}
	return toolName == pattern
}

func normalizeAndValidateUpstream(u UpstreamConfig) (UpstreamConfig, error) {
	u.Name = strings.TrimSpace(u.Name)
	if u.Name == "" {
		return UpstreamConfig{}, fmt.Errorf("upstream name is required")
	}
	if !isValidUpstreamName(u.Name) {
		return UpstreamConfig{}, fmt.Errorf("invalid upstream name %q (allowed characters: a-z, A-Z, 0-9, '_', '-')", u.Name)
	}

	u.Transport = strings.ToLower(strings.TrimSpace(u.Transport))
	if u.Timeout < 0 {
		return UpstreamConfig{}, fmt.Errorf("upstream %q: timeout must be non-negative", u.Name)
	}
	if u.Timeout == 0 {
		u.Timeout = DefaultUpstreamTimeout
	}

	switch u.Transport {
	case UpstreamTransportHTTP:
		u.URL = strings.TrimSpace(u.URL)
		if u.URL == "" {
			return UpstreamConfig{}, fmt.Errorf("upstream %q (http): url is required", u.Name)
		}
		parsed, err := url.Parse(u.URL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return UpstreamConfig{}, fmt.Errorf("upstream %q (http): invalid url %q (expected http:// or https://)", u.Name, u.URL)
		}
		if strings.TrimSpace(u.Command) != "" || len(u.Args) > 0 {
			return UpstreamConfig{}, fmt.Errorf("upstream %q (http): command/args cannot be set for http transport", u.Name)
		}
		if len(u.Env) > 0 || strings.TrimSpace(u.WorkDir) != "" {
			return UpstreamConfig{}, fmt.Errorf("upstream %q (http): env/work_dir cannot be set for http transport", u.Name)
		}
		if u.Sandbox || strings.TrimSpace(u.SandboxImage) != "" {
			return UpstreamConfig{}, fmt.Errorf("upstream %q (http): sandbox options are only supported for stdio transport", u.Name)
		}
		for k := range u.Headers {
			if strings.TrimSpace(k) == "" {
				return UpstreamConfig{}, fmt.Errorf("upstream %q (http): header name cannot be empty", u.Name)
			}
		}

	case UpstreamTransportStdio:
		u.Command = strings.TrimSpace(u.Command)
		if u.Command == "" {
			return UpstreamConfig{}, fmt.Errorf("upstream %q (stdio): command is required", u.Name)
		}
		if strings.TrimSpace(u.URL) != "" || len(u.Headers) > 0 {
			return UpstreamConfig{}, fmt.Errorf("upstream %q (stdio): url/headers cannot be set for stdio transport", u.Name)
		}
		u.WorkDir = strings.TrimSpace(u.WorkDir)
		u.SandboxImage = strings.TrimSpace(u.SandboxImage)
		if !u.Sandbox && u.SandboxImage != "" {
			return UpstreamConfig{}, fmt.Errorf("upstream %q (stdio): sandbox_image requires sandbox: true", u.Name)
		}
		for k := range u.Env {
			if strings.TrimSpace(k) == "" || strings.Contains(k, "=") {
				return UpstreamConfig{}, fmt.Errorf("upstream %q (stdio): invalid env key %q", u.Name, k)
			}
		}

	default:
		return UpstreamConfig{}, fmt.Errorf("upstream %q: unsupported transport %q (expected %q or %q)", u.Name, u.Transport, UpstreamTransportHTTP, UpstreamTransportStdio)
	}

	return u.Clone(), nil
}

func isValidUpstreamName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !isAlphaNum && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

func validateEffect(effect string) error {
	switch effect {
	case EffectAllow, EffectRequireApproval, EffectDeny:
		return nil
	default:
		return fmt.Errorf("unsupported policy effect %q (expected allow, require_approval, or deny)", effect)
	}
}
