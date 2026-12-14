package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/KailBug/Kepler/internal/controlplane"
	"github.com/KailBug/Kepler/internal/telemetry"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

const maxAuditPreviewBytes = 1024

// Gateway coordinates tool registration, upstream MCP aggregation, policy enforcement,
// secret redaction, idempotency, and audit logging.
type Gateway struct {
	store         Store
	renewInterval time.Duration
	logger        *slog.Logger

	mu                   sync.RWMutex
	tools                map[string]Tool
	upstreams            map[string]Upstream
	upstreamOrder        []string
	upstreamCache        map[string][]ToolMetadata
	proxyTargetDomains   map[string]string
	secrets              []string
	policy               controlplane.PolicyEngine
	sessionAgentResolver func(ctx context.Context, sessionID string) string
}

func New(store Store) *Gateway {
	if store == nil {
		store = NewMemoryStore()
	}
	ttl := DefaultIdempotencyLeaseTTL
	if provider, ok := store.(interface{ LeaseTTL() time.Duration }); ok && provider.LeaseTTL() > 0 {
		ttl = provider.LeaseTTL()
	}
	renewInterval := ttl / 3
	if renewInterval < 10*time.Millisecond {
		renewInterval = 10 * time.Millisecond
	}
	return &Gateway{
		store:              store,
		renewInterval:      renewInterval,
		logger:             slog.Default(),
		tools:              make(map[string]Tool),
		upstreams:          make(map[string]Upstream),
		upstreamCache:      make(map[string][]ToolMetadata),
		proxyTargetDomains: make(map[string]string),
	}
}

// WithLogger sets the structured logger used by the Gateway and upstream proxies.
func (g *Gateway) WithLogger(logger *slog.Logger) *Gateway {
	if logger != nil {
		g.mu.Lock()
		g.logger = logger
		g.mu.Unlock()
	}
	return g
}

// WithRenewInterval overrides the active tool execution lock renewal interval (useful in tests).
func (g *Gateway) WithRenewInterval(d time.Duration) *Gateway {
	if d > 0 {
		g.renewInterval = d
	}
	return g
}

// Close shuts down all registered upstream MCP proxies cleanly.
func (g *Gateway) Close(ctx context.Context) error {
	g.mu.RLock()
	list := make([]Upstream, 0, len(g.upstreamOrder))
	for _, name := range g.upstreamOrder {
		if u, ok := g.upstreams[name]; ok {
			list = append(list, u)
		}
	}
	g.mu.RUnlock()

	var errs []error
	for _, u := range list {
		if err := u.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close upstream %q: %w", u.Name(), err))
		}
	}
	return errors.Join(errs...)
}

// ReapExpiredIdempotency deletes hanging in_progress idempotency locks whose lease has expired.
func (g *Gateway) ReapExpiredIdempotency(ctx context.Context) (int64, error) {
	return g.store.ReapExpiredIdempotency(ctx)
}

// StartReaper launches a background goroutine that periodically reaps expired in_progress locks.
// Calling the returned stop function halts the reaper and waits for exit.
func (g *Gateway) StartReaper(parent context.Context, interval time.Duration, logger *slog.Logger) func() {
	if interval <= 0 {
		interval = DefaultIdempotencyReapInterval
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				reaped, err := g.store.ReapExpiredIdempotency(ctx)
				if err != nil && ctx.Err() == nil && logger != nil {
					logger.Warn("idempotency reaper failed", "error", err)
				} else if reaped > 0 && logger != nil {
					logger.Info("reaped hanging idempotency locks", "count", reaped)
				}
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
}

func (g *Gateway) startLockRenewal(ctx context.Context, key string, leaseEpoch int64) func() {
	renewCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	interval := g.renewInterval
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-renewCtx.Done():
				return
			case <-ticker.C:
				if ctx.Err() != nil {
					return
				}
				ok, err := g.store.RenewIdempotency(renewCtx, key, leaseEpoch)
				if err != nil || !ok {
					return
				}
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
}

// SetPolicy attaches a declarative PolicyEngine used during tools/list and tools/call.
// Any configured authentication tokens exposed by the policy are automatically added to the secret scrubber.
func (g *Gateway) SetPolicy(engine controlplane.PolicyEngine) {
	var tokens []string
	if tp, ok := engine.(controlplane.SecretTokensProvider); ok && tp != nil {
		tokens = tp.ConfiguredSecretTokens()
	}
	g.mu.Lock()
	g.policy = engine
	for _, tok := range tokens {
		if len(tok) >= 4 {
			g.secrets = append(g.secrets, tok)
		}
	}
	g.mu.Unlock()
}

// SetSessionAgentResolver attaches an optional resolver looking up the authoritative agent_id
// for a session_id when callers omit agentId in headers/_meta.
func (g *Gateway) SetSessionAgentResolver(fn func(ctx context.Context, sessionID string) string) {
	g.mu.Lock()
	g.sessionAgentResolver = fn
	g.mu.Unlock()
}

func (g *Gateway) resolveSessionAgent(ctx context.Context, sessionID string) string {
	if sessionID == "" {
		return ""
	}
	g.mu.RLock()
	fn := g.sessionAgentResolver
	g.mu.RUnlock()
	if fn == nil {
		return ""
	}
	return strings.TrimSpace(fn(ctx, sessionID))
}

func (g *Gateway) evaluatePolicy(principal controlplane.Principal, toolName string) controlplane.ToolDecision {
	g.mu.RLock()
	p := g.policy
	g.mu.RUnlock()
	return evaluatePolicyEngine(p, principal, toolName)
}

func evaluatePolicyEngine(p controlplane.PolicyEngine, principal controlplane.Principal, toolName string) controlplane.ToolDecision {
	if p == nil {
		return controlplane.ToolDecision{Effect: controlplane.EffectAllow}
	}
	if rbac, ok := p.(controlplane.RBACPolicyEngine); ok {
		return rbac.Evaluate(principal, toolName)
	}
	return p.EvaluateTool(toolName)
}

// AuthenticateHTTPRequest resolves and verifies the caller's Principal from HTTP headers
// ("Authorization: Bearer <token>" or "X-Kepler-Token") and unauthenticated fallback identity hints.
//
// When a token matches a configured PrincipalCredential:
//   - Credential TenantID/AgentID authoritatively override fallback hints (preventing header/_meta spoofing).
//   - If a tenant-scoped credential omits AgentID, fallbackAgent (or session agent resolution) is preserved.
//
// When an invalid token is presented against configured credentials, or when require_auth=true and no token
// is supplied, ErrUnauthorized is returned along with the unverified fallback Principal for audit attribution.
func (g *Gateway) AuthenticateHTTPRequest(headers http.Header, fallbackTenant, fallbackAgent string) (controlplane.Principal, error) {
	fallback := controlplane.Principal{
		TenantID: strings.TrimSpace(fallbackTenant),
		AgentID:  strings.TrimSpace(fallbackAgent),
	}

	g.mu.RLock()
	p := g.policy
	g.mu.RUnlock()

	auth, hasAuth := p.(controlplane.PrincipalAuthenticator)
	token := extractRequestToken(headers)

	if token != "" {
		if hasAuth && auth.HasCredentials() {
			verified, ok := auth.AuthenticateToken(token)
			if !ok {
				return fallback, fmt.Errorf("%w: invalid authentication token", ErrUnauthorized)
			}
			// Token-bound fields cannot be spoofed; tenant-wide worker tokens (empty AgentID) allow per-task agentId.
			if verified.AgentID == "" {
				verified.AgentID = fallback.AgentID
			}
			return verified, nil
		}
		if hasAuth && auth.RequireAuthentication() {
			return fallback, fmt.Errorf("%w: invalid authentication token", ErrUnauthorized)
		}
		return fallback, nil
	}

	if hasAuth && auth.RequireAuthentication() {
		return fallback, fmt.Errorf("%w: missing authentication token", ErrUnauthorized)
	}
	return fallback, nil
}

func extractRequestToken(headers http.Header) string {
	if headers == nil {
		return ""
	}
	if rawAuth := strings.TrimSpace(headers.Get("Authorization")); rawAuth != "" {
		if len(rawAuth) > 7 && strings.EqualFold(rawAuth[:7], "Bearer ") {
			return strings.TrimSpace(rawAuth[7:])
		}
	}
	return strings.TrimSpace(headers.Get("X-Kepler-Token"))
}

// RecordDeniedAudit persists a "denied" audit record for rejected calls (e.g. authentication failures
// before CallTool is entered), scrubbing any registered secrets from arguments and error text.
func (g *Gateway) RecordDeniedAudit(ctx context.Context, toolName string, call CallContext, args json.RawMessage, reason string) {
	if call.AgentID == "" && call.SessionID != "" {
		call.AgentID = g.resolveSessionAgent(ctx, call.SessionID)
	}
	secrets := g.snapshotSecrets()
	if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}
	redactedArgs := json.RawMessage(Redact(string(args), secrets))
	if !json.Valid(redactedArgs) {
		redactedArgs = json.RawMessage(`{}`)
	}
	cleanReason := Redact(reason, secrets)
	_ = g.store.RecordAudit(context.WithoutCancel(ctx), AuditEntry{
		ID:             uuid.NewString(),
		TenantID:       call.TenantID,
		AgentID:        call.AgentID,
		SessionID:      call.SessionID,
		TurnID:         call.TurnID,
		ToolCallID:     call.ToolCallID,
		IdempotencyKey: call.IdempotencyKey,
		ToolName:       toolName,
		Arguments:      redactedArgs,
		Status:         "denied",
		Error:          truncatePreview(cleanReason),
		DurationMs:     0,
		CreatedAtMs:    time.Now().UnixMilli(),
	})
}

// RegisterProxyTargetDomain records the authoritative hostname bound to an http_proxy target
// so the Side-Effect Classifier can match HTTP domain rules without trusting caller-supplied URLs.
func (g *Gateway) RegisterProxyTargetDomain(targetName, host string) {
	name := strings.TrimSpace(targetName)
	domain := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	if name == "" || domain == "" {
		return
	}
	g.mu.Lock()
	g.proxyTargetDomains[name] = domain
	g.mu.Unlock()
}

func (g *Gateway) snapshotProxyTargetDomains() map[string]string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if len(g.proxyTargetDomains) == 0 {
		return nil
	}
	cp := make(map[string]string, len(g.proxyTargetDomains))
	for k, v := range g.proxyTargetDomains {
		cp[k] = v
	}
	return cp
}

// AddSecret registers a secret value that will be scrubbed from all tool outputs and audit logs.
func (g *Gateway) AddSecret(secret string) {
	if len(secret) < 4 {
		return
	}
	g.mu.Lock()
	g.secrets = append(g.secrets, secret)
	g.mu.Unlock()
}

func (g *Gateway) snapshotSecrets() []string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return append([]string(nil), g.secrets...)
}

// Register adds a local tool to the gateway. Duplicate names are rejected.
func (g *Gateway) Register(tool Tool) error {
	if tool.Metadata.Name == "" {
		return fmt.Errorf("tool name is required")
	}
	if tool.Handler == nil {
		return fmt.Errorf("tool %q handler is required", tool.Metadata.Name)
	}
	if len(tool.Metadata.InputSchema) == 0 {
		tool.Metadata.InputSchema = json.RawMessage(`{"type":"object","properties":{}}`)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, exists := g.tools[tool.Metadata.Name]; exists {
		return fmt.Errorf("%w: %s", ErrToolAlreadyRegistered, tool.Metadata.Name)
	}
	g.tools[tool.Metadata.Name] = tool
	return nil
}

// RegisterUpstream attaches an external MCP upstream server whose tools will be exposed
// under "<upstream.Name()>.<tool>". Duplicate upstream names are rejected.
func (g *Gateway) RegisterUpstream(u Upstream) error {
	if u == nil {
		return errors.New("upstream is required")
	}
	name := strings.TrimSpace(u.Name())
	if _, _, ok := controlplane.SplitNamespacedTool(name + ".probe"); !ok {
		return fmt.Errorf("invalid upstream name %q", name)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, exists := g.upstreams[name]; exists {
		return fmt.Errorf("upstream %q already registered", name)
	}
	g.upstreams[name] = u
	g.upstreamOrder = append(g.upstreamOrder, name)
	return nil
}

// ListTools returns registered local and upstream tool metadata sorted alphabetically by name,
// enriched with the active governance policy decision.
func (g *Gateway) ListTools() []ToolMetadata {
	return g.ListToolsContext(context.Background())
}

// ListToolsContext returns registered local and upstream tool metadata using ctx for upstream queries.
func (g *Gateway) ListToolsContext(ctx context.Context) []ToolMetadata {
	return g.ListToolsFor(ctx, controlplane.Principal{})
}

// ListToolsFor returns registered local and upstream tool metadata enriched with the RBAC policy
// decision applicable to principal. If an upstream transiently fails, the gateway logs a warning
// and falls back to its last cached tool list so healthy local and sibling upstream tools remain available.
func (g *Gateway) ListToolsFor(ctx context.Context, principal controlplane.Principal) []ToolMetadata {
	g.mu.RLock()
	policy := g.policy
	logger := g.logger
	localTools := make([]ToolMetadata, 0, len(g.tools))
	for _, t := range g.tools {
		localTools = append(localTools, t.Metadata)
	}
	upstreams := make([]Upstream, 0, len(g.upstreamOrder))
	for _, name := range g.upstreamOrder {
		if u, ok := g.upstreams[name]; ok {
			upstreams = append(upstreams, u)
		}
	}
	g.mu.RUnlock()

	out := make([]ToolMetadata, 0, len(localTools))
	for _, meta := range localTools {
		out = append(out, applyPolicyToMetadata(meta, policy, principal))
	}

	for _, u := range upstreams {
		remoteList, err := u.ListTools(ctx)
		if err != nil {
			if logger != nil {
				logger.Warn("failed to list tools from upstream mcp server", "upstream", u.Name(), "error", err)
			}
			g.mu.RLock()
			cached := append([]ToolMetadata(nil), g.upstreamCache[u.Name()]...)
			g.mu.RUnlock()
			remoteList = cached
		} else {
			cachedCopy := make([]ToolMetadata, len(remoteList))
			copy(cachedCopy, remoteList)
			g.mu.Lock()
			g.upstreamCache[u.Name()] = cachedCopy
			g.mu.Unlock()
		}

		for _, remoteMeta := range remoteList {
			namespaced := remoteMeta
			namespaced.Name = controlplane.NamespaceTool(u.Name(), remoteMeta.Name)
			out = append(out, applyPolicyToMetadata(namespaced, policy, principal))
		}
	}

	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func applyPolicyToMetadata(meta ToolMetadata, policy controlplane.PolicyEngine, principal controlplane.Principal) ToolMetadata {
	if policy != nil {
		dec := evaluatePolicyEngine(policy, principal, meta.Name)
		meta.PolicyEffect = dec.Effect
		if dec.Reason != "" {
			meta.PolicyReason = dec.Reason
		}
		if dec.Effect == controlplane.EffectRequireApproval {
			meta.RequireApproval = true
		} else if dec.Effect == controlplane.EffectDeny {
			meta.RequireApproval = false
		}
	} else if meta.RequireApproval {
		meta.PolicyEffect = controlplane.EffectRequireApproval
	} else {
		meta.PolicyEffect = controlplane.EffectAllow
	}
	return meta
}

// ListAuditLogs queries persisted audit records.
func (g *Gateway) ListAuditLogs(ctx context.Context, filter AuditFilter) ([]AuditEntry, error) {
	return g.store.ListAuditLogs(ctx, filter)
}

func (g *Gateway) ledgerStore() (LedgerStore, error) {
	ls, ok := g.store.(LedgerStore)
	if !ok || ls == nil {
		return nil, errors.New("configured gateway store does not support side-effect ledger operations")
	}
	return ls, nil
}

// ListSideEffects queries Side-Effect Ledger entries filtered by status, session, tenant, agent, or tool.
func (g *Gateway) ListSideEffects(ctx context.Context, filter LedgerFilter) ([]SideEffectEntry, error) {
	ls, err := g.ledgerStore()
	if err != nil {
		return nil, err
	}
	return ls.ListSideEffects(ctx, filter)
}

// GetSideEffect retrieves a single Side-Effect Ledger entry by ledger ID or idempotency key.
func (g *Gateway) GetSideEffect(ctx context.Context, idOrKey string) (SideEffectEntry, error) {
	ls, err := g.ledgerStore()
	if err != nil {
		return SideEffectEntry{}, err
	}
	return ls.GetSideEffect(ctx, idOrKey)
}

// ApproveSideEffect transitions a staged side effect to approved (staged -> approved).
func (g *Gateway) ApproveSideEffect(ctx context.Context, idOrKey, reviewer, note string) (SideEffectEntry, error) {
	ls, err := g.ledgerStore()
	if err != nil {
		return SideEffectEntry{}, err
	}
	return ls.ApproveSideEffect(ctx, idOrKey, reviewer, note)
}

// DropSideEffect discards a staged or approved side effect (staged|approved -> dropped) and logs audit.
func (g *Gateway) DropSideEffect(ctx context.Context, idOrKey, reviewer, note string) (SideEffectEntry, error) {
	ls, err := g.ledgerStore()
	if err != nil {
		return SideEffectEntry{}, err
	}
	entry, err := ls.DropSideEffect(ctx, idOrKey, reviewer, note)
	if err != nil {
		return SideEffectEntry{}, err
	}
	_ = g.store.RecordAudit(context.WithoutCancel(ctx), AuditEntry{
		ID:             uuid.NewString(),
		TenantID:       entry.TenantID,
		AgentID:        entry.AgentID,
		SessionID:      entry.SessionID,
		TurnID:         entry.TurnID,
		ToolCallID:     entry.ToolCallID,
		IdempotencyKey: entry.IdempotencyKey,
		ToolName:       entry.ToolName,
		Arguments:      entry.Arguments,
		Status:         string(LedgerStatusDropped),
		Error:          truncatePreview(firstNonEmpty(note, "dropped by reviewer")),
		CreatedAtMs:    time.Now().UnixMilli(),
	})
	return entry, nil
}

// CompensateSideEffect marks a committed side effect as compensated (committed -> compensated) and logs audit.
func (g *Gateway) CompensateSideEffect(ctx context.Context, idOrKey, reviewer, note string) (SideEffectEntry, error) {
	ls, err := g.ledgerStore()
	if err != nil {
		return SideEffectEntry{}, err
	}
	entry, err := ls.CompensateSideEffect(ctx, idOrKey, reviewer, note)
	if err != nil {
		return SideEffectEntry{}, err
	}
	_ = g.store.RecordAudit(context.WithoutCancel(ctx), AuditEntry{
		ID:             uuid.NewString(),
		TenantID:       entry.TenantID,
		AgentID:        entry.AgentID,
		SessionID:      entry.SessionID,
		TurnID:         entry.TurnID,
		ToolCallID:     entry.ToolCallID,
		IdempotencyKey: entry.IdempotencyKey,
		ToolName:       entry.ToolName,
		Arguments:      entry.Arguments,
		Status:         string(LedgerStatusCompensated),
		OutputPreview:  truncatePreview(firstNonEmpty(note, "compensated")),
		CreatedAtMs:    time.Now().UnixMilli(),
	})
	return entry, nil
}

// ExecuteSideEffect executes an approved Side-Effect Ledger entry through the Gateway's
// Exactly-Once engine (approved -> executing -> committed), scrubbing secrets and logging audit.
// If the entry is already committed or compensated, its cached result is returned without re-execution.
func (g *Gateway) ExecuteSideEffect(ctx context.Context, idOrKey string, leaseEpoch int64) (SideEffectEntry, CallResult, error) {
	return g.executeApprovedLedgerEntry(ctx, idOrKey, leaseEpoch, nil)
}

func (g *Gateway) executeApprovedLedgerEntry(ctx context.Context, idOrKey string, leaseEpoch int64, rawArgsOverride json.RawMessage) (SideEffectEntry, CallResult, error) {
	ls, err := g.ledgerStore()
	if err != nil {
		return SideEffectEntry{}, CallResult{}, err
	}
	start := time.Now()
	secrets := g.snapshotSecrets()

	entry, acquired, err := ls.BeginApprovedExecution(ctx, idOrKey, leaseEpoch)
	if err != nil {
		return entry, CallResult{}, err
	}
	if !acquired {
		var cached CallResult
		if entry.Result != nil {
			cached = *entry.Result
		}
		cached.Content = Redact(cached.Content, secrets)
		return entry, cached, nil
	}

	handler, ok := g.resolveToolHandler(entry.ToolName)
	if !ok {
		_ = ls.AbortApprovedExecution(context.WithoutCancel(ctx), entry.IdempotencyKey, entry.LeaseEpoch)
		return entry, CallResult{}, fmt.Errorf("%w: %s", ErrToolNotFound, entry.ToolName)
	}

	stopRenew := g.startLockRenewal(ctx, entry.IdempotencyKey, entry.LeaseEpoch)
	defer stopRenew()

	execArgs := entry.Arguments
	if len(rawArgsOverride) > 0 {
		execArgs = rawArgsOverride
	}
	if len(execArgs) == 0 {
		execArgs = json.RawMessage(`{}`)
	}
	callCtx := CallContext{
		TenantID:       entry.TenantID,
		AgentID:        entry.AgentID,
		SessionID:      entry.SessionID,
		TurnID:         entry.TurnID,
		ToolCallID:     entry.ToolCallID,
		IdempotencyKey: entry.IdempotencyKey,
		LeaseEpoch:     entry.LeaseEpoch,
	}

	res, execErr := handler(ctx, callCtx, execArgs)
	stopRenew()
	if execErr == nil && res.IsError && ctx.Err() != nil {
		execErr = ctx.Err()
	}
	durationMs := time.Since(start).Milliseconds()

	if execErr != nil {
		_ = ls.AbortApprovedExecution(context.WithoutCancel(ctx), entry.IdempotencyKey, entry.LeaseEpoch)
		errMsg := Redact(execErr.Error(), secrets)
		_ = g.store.RecordAudit(context.WithoutCancel(ctx), AuditEntry{
			ID:             uuid.NewString(),
			TenantID:       entry.TenantID,
			AgentID:        entry.AgentID,
			SessionID:      entry.SessionID,
			TurnID:         entry.TurnID,
			ToolCallID:     entry.ToolCallID,
			IdempotencyKey: entry.IdempotencyKey,
			ToolName:       entry.ToolName,
			Arguments:      entry.Arguments,
			Status:         "error",
			Error:          truncatePreview(errMsg),
			DurationMs:     durationMs,
			CreatedAtMs:    time.Now().UnixMilli(),
		})
		return entry, CallResult{}, fmt.Errorf("%s", errMsg)
	}

	res.Content = Redact(res.Content, secrets)
	committed, err := ls.CommitSideEffect(context.WithoutCancel(ctx), entry.IdempotencyKey, entry.LeaseEpoch, res)
	if err != nil {
		return entry, CallResult{}, err
	}
	auditStatus := "ok"
	if res.IsError {
		auditStatus = "error"
	}
	_ = g.store.RecordAudit(context.WithoutCancel(ctx), AuditEntry{
		ID:             uuid.NewString(),
		TenantID:       committed.TenantID,
		AgentID:        committed.AgentID,
		SessionID:      committed.SessionID,
		TurnID:         committed.TurnID,
		ToolCallID:     committed.ToolCallID,
		IdempotencyKey: committed.IdempotencyKey,
		ToolName:       committed.ToolName,
		Arguments:      committed.Arguments,
		Status:         auditStatus,
		OutputPreview:  truncatePreview(res.Content),
		DurationMs:     durationMs,
		CreatedAtMs:    time.Now().UnixMilli(),
	})
	return committed, res, nil
}

func (g *Gateway) resolveToolMetadata(ctx context.Context, toolName string) ToolMetadata {
	g.mu.RLock()
	if tool, ok := g.tools[toolName]; ok {
		g.mu.RUnlock()
		return tool.Metadata
	}
	var (
		uName      string
		remoteTool string
		upstream   Upstream
		cached     []ToolMetadata
	)
	if u, r, ok := controlplane.SplitNamespacedTool(toolName); ok {
		uName = u
		remoteTool = r
		upstream = g.upstreams[u]
		cached = append([]ToolMetadata(nil), g.upstreamCache[u]...)
	}
	g.mu.RUnlock()

	for _, m := range cached {
		if m.Name == remoteTool {
			m.Name = toolName
			return m
		}
	}
	if upstream != nil && len(cached) == 0 {
		if remoteList, err := upstream.ListTools(ctx); err == nil {
			cachedCopy := make([]ToolMetadata, len(remoteList))
			copy(cachedCopy, remoteList)
			g.mu.Lock()
			g.upstreamCache[uName] = cachedCopy
			g.mu.Unlock()
			for _, m := range remoteList {
				if m.Name == remoteTool {
					m.Name = toolName
					return m
				}
			}
		}
	}
	return ToolMetadata{Name: toolName}
}

func (g *Gateway) resolveToolHandler(toolName string) (ToolHandler, bool) {
	g.mu.RLock()
	if tool, ok := g.tools[toolName]; ok {
		g.mu.RUnlock()
		return tool.Handler, true
	}
	var upstream Upstream
	var remoteTool string
	if uName, rTool, ok := controlplane.SplitNamespacedTool(toolName); ok {
		upstream = g.upstreams[uName]
		remoteTool = rTool
	}
	g.mu.RUnlock()

	if upstream == nil || remoteTool == "" {
		return nil, false
	}
	return func(ctx context.Context, call CallContext, args json.RawMessage) (CallResult, error) {
		return upstream.CallTool(ctx, remoteTool, call, args)
	}, true
}

// CallTool executes a registered local or upstream tool with RBAC policy enforcement,
// idempotency protection, secret redaction, W3C traceparent spans, and principal audit logging.
func (g *Gateway) CallTool(ctx context.Context, toolName string, call CallContext, args json.RawMessage) (CallResult, error) {
	call.TenantID = strings.TrimSpace(call.TenantID)
	call.AgentID = strings.TrimSpace(call.AgentID)
	if call.AgentID == "" && call.SessionID != "" {
		call.AgentID = g.resolveSessionAgent(ctx, call.SessionID)
	}

	ctx, span := telemetry.Tracer("kepler.gateway").Start(ctx, "kepler.gateway.tool_call")
	defer span.End()
	span.SetAttributes(
		attribute.String("gen_ai.tool.name", toolName),
		attribute.String("kepler.tenant_id", call.TenantID),
		attribute.String("kepler.agent_id", call.AgentID),
		attribute.String("kepler.session_id", call.SessionID),
		attribute.String("kepler.turn_id", call.TurnID),
		attribute.String("kepler.tool_call_id", call.ToolCallID),
		attribute.String("kepler.idempotency_key", call.IdempotencyKey),
		attribute.Int64("kepler.lease_epoch", call.LeaseEpoch),
	)

	start := time.Now()
	if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}

	handler, ok := g.resolveToolHandler(toolName)
	if !ok {
		err := fmt.Errorf("%w: %s", ErrToolNotFound, toolName)
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return CallResult{}, err
	}

	secrets := g.snapshotSecrets()
	redactedArgs := json.RawMessage(Redact(string(args), secrets))
	if !json.Valid(redactedArgs) {
		redactedArgs = json.RawMessage(`{}`)
	}

	// 0. Declarative RBAC & tool policy gate (deny blocks execution before side effects & records denied audit)
	principal := controlplane.Principal{TenantID: call.TenantID, AgentID: call.AgentID}
	if dec := g.evaluatePolicy(principal, toolName); dec.Effect == controlplane.EffectDeny {
		reason := dec.Reason
		if reason == "" {
			reason = "tool call denied by governance policy"
		}
		span.SetAttributes(attribute.String("kepler.tool.status", "denied"))
		span.SetStatus(codes.Error, reason)
		_ = g.store.RecordAudit(context.WithoutCancel(ctx), AuditEntry{
			ID:             uuid.NewString(),
			TenantID:       call.TenantID,
			AgentID:        call.AgentID,
			SessionID:      call.SessionID,
			TurnID:         call.TurnID,
			ToolCallID:     call.ToolCallID,
			IdempotencyKey: call.IdempotencyKey,
			ToolName:       toolName,
			Arguments:      redactedArgs,
			Status:         "denied",
			Error:          truncatePreview(reason),
			DurationMs:     time.Since(start).Milliseconds(),
			CreatedAtMs:    time.Now().UnixMilli(),
		})
		return CallResult{Content: "policy denied: " + reason, IsError: true}, nil
	}

	// 0.5. Read-Only Passthrough vs External Write Interception (Side-Effect Staging Ledger)
	g.mu.RLock()
	activePolicy := g.policy
	g.mu.RUnlock()
	toolMeta := g.resolveToolMetadata(ctx, toolName)
	classification := ClassifyToolCall(toolName, toolMeta, args, principal, activePolicy, g.snapshotProxyTargetDomains())
	span.SetAttributes(
		attribute.String("kepler.side_effect.classification", classification.Classification),
		attribute.String("kepler.side_effect.risk_level", classification.RiskLevel),
		attribute.Bool("kepler.side_effect.should_stage", classification.ShouldStage),
	)
	if classification.Deny {
		reason := firstNonEmpty(classification.Reason, "tool call denied by side-effect policy")
		span.SetAttributes(attribute.String("kepler.tool.status", "denied"))
		span.SetStatus(codes.Error, reason)
		_ = g.store.RecordAudit(context.WithoutCancel(ctx), AuditEntry{
			ID:             uuid.NewString(),
			TenantID:       call.TenantID,
			AgentID:        call.AgentID,
			SessionID:      call.SessionID,
			TurnID:         call.TurnID,
			ToolCallID:     call.ToolCallID,
			IdempotencyKey: call.IdempotencyKey,
			ToolName:       toolName,
			Arguments:      redactedArgs,
			Status:         "denied",
			Error:          truncatePreview(reason),
			DurationMs:     time.Since(start).Milliseconds(),
			CreatedAtMs:    time.Now().UnixMilli(),
		})
		return CallResult{Content: "policy denied: " + reason, IsError: true}, nil
	}
	if classification.ShouldStage {
		if ls, ok := g.store.(LedgerStore); ok && ls != nil {
			stageKey := strings.TrimSpace(call.IdempotencyKey)
			if stageKey == "" {
				if call.ToolCallID != "" {
					stageKey = "stage:" + call.SessionID + ":" + call.ToolCallID
				} else {
					stageKey = "stage:" + uuid.NewString()
				}
			}
			entry, created, err := ls.StageSideEffect(ctx, SideEffectEntry{
				IdempotencyKey: stageKey,
				TenantID:       call.TenantID,
				AgentID:        call.AgentID,
				SessionID:      call.SessionID,
				TurnID:         call.TurnID,
				ToolCallID:     call.ToolCallID,
				ToolName:       toolName,
				Arguments:      redactedArgs,
				Classification: classification.Classification,
				RiskLevel:      classification.RiskLevel,
				Target:         classification.Target,
				HTTPMethod:     classification.HTTPMethod,
				Reason:         classification.Reason,
			})
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
				return CallResult{}, err
			}
			switch entry.Status {
			case LedgerStatusStaged:
				span.SetAttributes(attribute.String("kepler.tool.status", "staged"))
				if created {
					_ = g.store.RecordAudit(context.WithoutCancel(ctx), AuditEntry{
						ID:             uuid.NewString(),
						TenantID:       call.TenantID,
						AgentID:        call.AgentID,
						SessionID:      call.SessionID,
						TurnID:         call.TurnID,
						ToolCallID:     call.ToolCallID,
						IdempotencyKey: entry.IdempotencyKey,
						ToolName:       toolName,
						Arguments:      redactedArgs,
						Status:         string(LedgerStatusStaged),
						OutputPreview:  truncatePreview(fmt.Sprintf("staged ledger_id=%s risk=%s", entry.ID, entry.RiskLevel)),
						DurationMs:     time.Since(start).Milliseconds(),
						CreatedAtMs:    time.Now().UnixMilli(),
					})
				}
				receipt := StagedReceipt{
					Staged:         true,
					LedgerID:       entry.ID,
					IdempotencyKey: entry.IdempotencyKey,
					Status:         entry.Status,
					ToolName:       entry.ToolName,
					Classification: entry.Classification,
					RiskLevel:      entry.RiskLevel,
					Target:         entry.Target,
					HTTPMethod:     entry.HTTPMethod,
					Reason:         entry.Reason,
					Message:        fmt.Sprintf("External side effect staged for review (ledgerId=%s, key=%s). Run kepler review or approve via /api/v1/ledger to execute.", entry.ID, entry.IdempotencyKey),
				}
				rawReceipt, _ := json.Marshal(receipt)
				return CallResult{Content: string(rawReceipt), IsError: false}, nil

			case LedgerStatusDropped:
				span.SetAttributes(attribute.String("kepler.tool.status", "dropped"))
				msg := "side effect dropped by reviewer"
				if entry.ReviewNote != "" {
					msg += ": " + entry.ReviewNote
				}
				return CallResult{Content: msg, IsError: true}, nil

			case LedgerStatusCommitted, LedgerStatusCompensated:
				var res CallResult
				if entry.Result != nil {
					res = *entry.Result
				}
				res.Content = Redact(res.Content, secrets)
				span.SetAttributes(attribute.String("kepler.tool.status", "cached"), attribute.Bool("kepler.idempotency.hit", true))
				return res, nil

			case LedgerStatusApproved, LedgerStatusExecuting:
				_, res, err := g.executeApprovedLedgerEntry(ctx, entry.IdempotencyKey, call.LeaseEpoch, args)
				return res, err
			}
		}
	}

	// 1. Idempotency check & reservation
	var stopRenew func()
	if call.IdempotencyKey != "" {
		cached, acquired, err := g.store.BeginIdempotency(ctx, call, toolName)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return CallResult{}, err
		}
		if !acquired && cached != nil {
			res := *cached
			res.Content = Redact(res.Content, secrets)
			span.SetAttributes(attribute.String("kepler.tool.status", "cached"), attribute.Bool("kepler.idempotency.hit", true))
			_ = g.store.RecordAudit(ctx, AuditEntry{
				ID:             uuid.NewString(),
				TenantID:       call.TenantID,
				AgentID:        call.AgentID,
				SessionID:      call.SessionID,
				TurnID:         call.TurnID,
				ToolCallID:     call.ToolCallID,
				IdempotencyKey: call.IdempotencyKey,
				ToolName:       toolName,
				Arguments:      redactedArgs,
				Status:         "cached",
				OutputPreview:  truncatePreview(res.Content),
				DurationMs:     time.Since(start).Milliseconds(),
				CreatedAtMs:    time.Now().UnixMilli(),
			})
			return res, nil
		}
		if acquired {
			stopRenew = g.startLockRenewal(ctx, call.IdempotencyKey, call.LeaseEpoch)
			defer stopRenew()
		}
	}

	// 2. Execute local or upstream tool handler
	res, execErr := handler(ctx, call, args)
	if stopRenew != nil {
		stopRenew()
	}
	// Never cache a cancellation-induced tool error as a completed idempotent result;
	// abort the reservation so the failover worker can cleanly execute the side effect once.
	if execErr == nil && res.IsError && ctx.Err() != nil {
		execErr = ctx.Err()
	}
	durationMs := time.Since(start).Milliseconds()

	if execErr != nil {
		if call.IdempotencyKey != "" {
			_ = g.store.AbortIdempotency(context.WithoutCancel(ctx), call.IdempotencyKey, call.LeaseEpoch)
		}
		errMsg := Redact(execErr.Error(), secrets)
		span.SetAttributes(attribute.String("kepler.tool.status", "error"))
		span.RecordError(execErr)
		span.SetStatus(codes.Error, errMsg)
		_ = g.store.RecordAudit(context.WithoutCancel(ctx), AuditEntry{
			ID:             uuid.NewString(),
			TenantID:       call.TenantID,
			AgentID:        call.AgentID,
			SessionID:      call.SessionID,
			TurnID:         call.TurnID,
			ToolCallID:     call.ToolCallID,
			IdempotencyKey: call.IdempotencyKey,
			ToolName:       toolName,
			Arguments:      redactedArgs,
			Status:         "error",
			Error:          truncatePreview(errMsg),
			DurationMs:     durationMs,
			CreatedAtMs:    time.Now().UnixMilli(),
		})
		if errors.Is(execErr, ErrToolNotFound) {
			return CallResult{}, fmt.Errorf("%w: %s", ErrToolNotFound, errMsg)
		}
		return CallResult{}, fmt.Errorf("%s", errMsg)
	}

	// 3. Scrub secrets from result, commit idempotency cache, and persist audit entry
	res.Content = Redact(res.Content, secrets)
	if call.IdempotencyKey != "" {
		_ = g.store.FinishIdempotency(context.WithoutCancel(ctx), call.IdempotencyKey, call.LeaseEpoch, res)
	}

	status := "ok"
	if res.IsError {
		status = "error"
		span.SetStatus(codes.Error, "tool returned isError=true")
	}
	span.SetAttributes(attribute.String("kepler.tool.status", status))
	_ = g.store.RecordAudit(context.WithoutCancel(ctx), AuditEntry{
		ID:             uuid.NewString(),
		TenantID:       call.TenantID,
		AgentID:        call.AgentID,
		SessionID:      call.SessionID,
		TurnID:         call.TurnID,
		ToolCallID:     call.ToolCallID,
		IdempotencyKey: call.IdempotencyKey,
		ToolName:       toolName,
		Arguments:      redactedArgs,
		Status:         status,
		OutputPreview:  truncatePreview(res.Content),
		DurationMs:     durationMs,
		CreatedAtMs:    time.Now().UnixMilli(),
	})
	return res, nil
}

func truncatePreview(s string) string {
	if len(s) <= maxAuditPreviewBytes {
		return s
	}
	return s[:maxAuditPreviewBytes] + "...[truncated]"
}
