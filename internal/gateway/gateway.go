package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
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

	mu            sync.RWMutex
	tools         map[string]Tool
	upstreams     map[string]Upstream
	upstreamOrder []string
	upstreamCache map[string][]ToolMetadata
	secrets       []string
	policy        controlplane.PolicyEngine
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
		store:         store,
		renewInterval: renewInterval,
		logger:        slog.Default(),
		tools:         make(map[string]Tool),
		upstreams:     make(map[string]Upstream),
		upstreamCache: make(map[string][]ToolMetadata),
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
func (g *Gateway) SetPolicy(engine controlplane.PolicyEngine) {
	g.mu.Lock()
	g.policy = engine
	g.mu.Unlock()
}

func (g *Gateway) evaluatePolicy(toolName string) controlplane.ToolDecision {
	g.mu.RLock()
	p := g.policy
	g.mu.RUnlock()
	if p == nil {
		return controlplane.ToolDecision{Effect: controlplane.EffectAllow}
	}
	return p.EvaluateTool(toolName)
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
// If an upstream transiently fails, the gateway logs a warning and falls back to its last cached tool list
// so healthy local and sibling upstream tools remain available.
func (g *Gateway) ListToolsContext(ctx context.Context) []ToolMetadata {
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
		out = append(out, applyPolicyToMetadata(meta, policy))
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
			out = append(out, applyPolicyToMetadata(namespaced, policy))
		}
	}

	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func applyPolicyToMetadata(meta ToolMetadata, policy controlplane.PolicyEngine) ToolMetadata {
	if policy != nil {
		dec := policy.EvaluateTool(meta.Name)
		meta.PolicyEffect = dec.Effect
		if dec.Reason != "" {
			meta.PolicyReason = dec.Reason
		}
		if dec.Effect == controlplane.EffectRequireApproval {
			meta.RequireApproval = true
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

// CallTool executes a registered local or upstream tool with policy enforcement,
// idempotency protection, secret redaction, W3C traceparent spans, and audit logging.
func (g *Gateway) CallTool(ctx context.Context, toolName string, call CallContext, args json.RawMessage) (CallResult, error) {
	ctx, span := telemetry.Tracer("kepler.gateway").Start(ctx, "kepler.gateway.tool_call")
	defer span.End()
	span.SetAttributes(
		attribute.String("gen_ai.tool.name", toolName),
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

	// 0. Declarative policy gate (deny blocks execution before side effects & records denied audit)
	if dec := g.evaluatePolicy(toolName); dec.Effect == controlplane.EffectDeny {
		reason := dec.Reason
		if reason == "" {
			reason = "tool call denied by governance policy"
		}
		span.SetAttributes(attribute.String("kepler.tool.status", "denied"))
		span.SetStatus(codes.Error, reason)
		_ = g.store.RecordAudit(context.WithoutCancel(ctx), AuditEntry{
			ID:             uuid.NewString(),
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
