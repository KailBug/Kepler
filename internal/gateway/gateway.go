package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/KailBug/Kepler/internal/controlplane"
	"github.com/KailBug/Kepler/internal/telemetry"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

const maxAuditPreviewBytes = 1024

// Gateway coordinates tool registration, policy enforcement, secret redaction, idempotency, and audit logging.
type Gateway struct {
	store   Store
	mu      sync.RWMutex
	tools   map[string]Tool
	secrets []string
	policy  controlplane.PolicyEngine
}

func New(store Store) *Gateway {
	if store == nil {
		store = NewMemoryStore()
	}
	return &Gateway{
		store: store,
		tools: make(map[string]Tool),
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

// Register adds a tool to the gateway. Duplicate names are rejected.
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

// ListTools returns registered tool metadata sorted alphabetically by name,
// enriched with the active governance policy decision.
func (g *Gateway) ListTools() []ToolMetadata {
	g.mu.RLock()
	policy := g.policy
	out := make([]ToolMetadata, 0, len(g.tools))
	for _, t := range g.tools {
		meta := t.Metadata
		if policy != nil {
			dec := policy.EvaluateTool(meta.Name)
			meta.PolicyEffect = dec.Effect
			meta.PolicyReason = dec.Reason
			if dec.Effect == controlplane.EffectRequireApproval {
				meta.RequireApproval = true
			}
		} else if meta.RequireApproval {
			meta.PolicyEffect = controlplane.EffectRequireApproval
		} else {
			meta.PolicyEffect = controlplane.EffectAllow
		}
		out = append(out, meta)
	}
	g.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// ListAuditLogs queries persisted audit records.
func (g *Gateway) ListAuditLogs(ctx context.Context, filter AuditFilter) ([]AuditEntry, error) {
	return g.store.ListAuditLogs(ctx, filter)
}

// CallTool executes a registered tool with idempotency protection, secret redaction, and audit logging.
func (g *Gateway) CallTool(ctx context.Context, toolName string, call CallContext, args json.RawMessage) (CallResult, error) {
	ctx, span := telemetry.Tracer("kepler.gateway").Start(ctx, "kepler.gateway.tool_call")
	defer span.End()
	span.SetAttributes(
		attribute.String("gen_ai.tool.name", toolName),
		attribute.String("kepler.session_id", call.SessionID),
		attribute.String("kepler.turn_id", call.TurnID),
		attribute.String("kepler.tool_call_id", call.ToolCallID),
		attribute.String("kepler.idempotency_key", call.IdempotencyKey),
	)

	start := time.Now()
	if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}

	g.mu.RLock()
	tool, ok := g.tools[toolName]
	g.mu.RUnlock()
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
		return CallResult{Content: "策略拦截：" + reason, IsError: true}, nil
	}

	// 1. Idempotency check & reservation
	if call.IdempotencyKey != "" {
		cached, acquired, err := g.store.BeginIdempotency(ctx, call.IdempotencyKey, toolName, call.SessionID, call.TurnID)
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
	}

	// 2. Execute tool handler
	res, execErr := tool.Handler(ctx, call, args)
	durationMs := time.Since(start).Milliseconds()

	if execErr != nil {
		if call.IdempotencyKey != "" {
			_ = g.store.AbortIdempotency(context.WithoutCancel(ctx), call.IdempotencyKey)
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
		return CallResult{}, fmt.Errorf("%s", errMsg)
	}

	// 3. Scrub secrets from result, commit idempotency cache, and persist audit entry
	res.Content = Redact(res.Content, secrets)
	if call.IdempotencyKey != "" {
		_ = g.store.FinishIdempotency(context.WithoutCancel(ctx), call.IdempotencyKey, res)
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
