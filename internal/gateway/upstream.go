package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/KailBug/Kepler/internal/controlplane"
	"github.com/KailBug/Kepler/internal/sandbox"
)

const (
	maxUpstreamWireBytes = 4 << 20 // 4 MiB per JSON-RPC frame
	maxToolsListPages    = 32
)

// Upstream represents an external MCP server (Streamable HTTP or managed stdio child process)
// whose tools are aggregated into Kepler Gateway under the "<name>.<tool>" namespace.
type Upstream interface {
	Name() string
	ListTools(ctx context.Context) ([]ToolMetadata, error)
	CallTool(ctx context.Context, remoteTool string, call CallContext, args json.RawMessage) (CallResult, error)
	Close(ctx context.Context) error
}

// UpstreamBuildOptions provides runtime dependencies needed when constructing
// HTTP and stdio upstream proxies from declarative controlplane.UpstreamConfig entries.
type UpstreamBuildOptions struct {
	HTTPClient      *http.Client
	SandboxProvider sandbox.Provider
	SandboxSpec     sandbox.Spec
	Logger          *slog.Logger
}

// RegisterConfiguredUpstream materializes and registers an Upstream from a declarative UpstreamConfig.
// Disabled upstreams are skipped cleanly, and any configured header/env secrets are registered
// with AddSecret so accidental upstream echoes are redacted from outputs and audit logs.
func (g *Gateway) RegisterConfiguredUpstream(cfg controlplane.UpstreamConfig, opts UpstreamBuildOptions) error {
	if cfg.Disabled {
		return nil
	}
	logger := opts.Logger
	if logger == nil {
		g.mu.RLock()
		logger = g.logger
		g.mu.RUnlock()
	}

	switch cfg.Transport {
	case controlplane.UpstreamTransportHTTP:
		for _, s := range extractHeaderSecrets(cfg.Headers) {
			g.AddSecret(s)
		}
		u, err := NewHTTPUpstream(HTTPUpstreamOptions{
			Name:       cfg.Name,
			URL:        cfg.URL,
			Headers:    cfg.Headers,
			Timeout:    cfg.Timeout,
			HTTPClient: opts.HTTPClient,
			Logger:     logger,
		})
		if err != nil {
			return err
		}
		return g.RegisterUpstream(u)

	case controlplane.UpstreamTransportStdio:
		for _, s := range extractEnvSecrets(cfg.Env) {
			g.AddSecret(s)
		}
		u, err := NewStdioUpstream(StdioUpstreamOptions{
			Name:            cfg.Name,
			Command:         cfg.Command,
			Args:            cfg.Args,
			Env:             cfg.Env,
			WorkDir:         cfg.WorkDir,
			Timeout:         cfg.Timeout,
			Sandbox:         cfg.Sandbox,
			SandboxImage:    cfg.SandboxImage,
			SandboxProvider: opts.SandboxProvider,
			SandboxSpec:     opts.SandboxSpec,
			Secrets:         g.snapshotSecrets(),
			Logger:          logger,
		})
		if err != nil {
			return err
		}
		return g.RegisterUpstream(u)

	default:
		return fmt.Errorf("upstream %q: unsupported transport %q", cfg.Name, cfg.Transport)
	}
}

type jsonRPCWireMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *jsonRPCError   `json:"error,omitempty"`
}

func mcpInitializeParams() map[string]any {
	return map[string]any{
		"protocolVersion": mcpProtocolVersion,
		"capabilities":    map[string]any{},
		"clientInfo": map[string]string{
			"name":    mcpServerName,
			"version": mcpServerVersion,
		},
	}
}

func buildMCPCallToolParams(remoteTool string, call CallContext, args json.RawMessage, traceparent string) map[string]any {
	normArgs := json.RawMessage(`{}`)
	trimmed := bytes.TrimSpace(args)
	if len(trimmed) > 0 && string(trimmed) != "null" && json.Valid(trimmed) {
		normArgs = trimmed
	}

	meta := make(map[string]any)
	if traceparent != "" {
		meta["traceparent"] = traceparent
	}
	if call.IdempotencyKey != "" {
		meta["idempotencyKey"] = call.IdempotencyKey
	}
	if call.TenantID != "" {
		meta["tenant"] = call.TenantID
	}
	if call.AgentID != "" {
		meta["agentId"] = call.AgentID
	}
	if call.SessionID != "" {
		meta["sessionId"] = call.SessionID
	}
	if call.TurnID != "" {
		meta["turnId"] = call.TurnID
	}
	if call.ToolCallID != "" {
		meta["toolCallId"] = call.ToolCallID
	}
	if call.LeaseEpoch > 0 {
		meta["leaseEpoch"] = call.LeaseEpoch
	}

	params := map[string]any{
		"name":      remoteTool,
		"arguments": normArgs,
	}
	if len(meta) > 0 {
		params["_meta"] = meta
	}
	return params
}

func parseMCPToolsListResult(raw json.RawMessage) ([]ToolMetadata, string, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, "", errors.New("empty tools/list result")
	}
	var payload struct {
		Tools []struct {
			Name        string           `json:"name"`
			Description string           `json:"description"`
			InputSchema json.RawMessage  `json:"inputSchema"`
			Annotations *ToolAnnotations `json:"annotations,omitempty"`
			Meta        struct {
				RequireApproval bool   `json:"requireApproval"`
				ApprovalReason  string `json:"approvalReason"`
			} `json:"_meta"`
		} `json:"tools"`
		NextCursor string `json:"nextCursor"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, "", fmt.Errorf("decode tools/list result: %w", err)
	}

	out := make([]ToolMetadata, 0, len(payload.Tools))
	for _, item := range payload.Tools {
		name := strings.TrimSpace(item.Name)
		if name == "" {
			continue
		}
		schema := bytes.TrimSpace(item.InputSchema)
		if len(schema) == 0 || string(schema) == "null" || !json.Valid(schema) {
			schema = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		destructive := item.Annotations != nil && item.Annotations.DestructiveHint != nil && *item.Annotations.DestructiveHint
		out = append(out, ToolMetadata{
			Name:            name,
			Description:     item.Description,
			InputSchema:     append(json.RawMessage(nil), schema...),
			Annotations:     item.Annotations,
			RequireApproval: item.Meta.RequireApproval || destructive,
			PolicyReason:    item.Meta.ApprovalReason,
		})
	}
	return out, strings.TrimSpace(payload.NextCursor), nil
}

func parseMCPCallToolResult(raw json.RawMessage) (CallResult, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return CallResult{}, errors.New("empty tools/call result")
	}
	var payload struct {
		Content    []json.RawMessage `json:"content"`
		ToolResult json.RawMessage   `json:"toolResult"`
		IsError    bool              `json:"isError"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return CallResult{}, fmt.Errorf("decode tools/call result: %w", err)
	}

	if len(payload.Content) > 0 {
		parts := make([]string, 0, len(payload.Content))
		for _, blockRaw := range payload.Content {
			var textBlock struct {
				Type string `json:"type"`
				Text string `json:"text"`
			}
			if err := json.Unmarshal(blockRaw, &textBlock); err == nil && textBlock.Type == "text" {
				parts = append(parts, textBlock.Text)
				continue
			}
			parts = append(parts, strings.TrimSpace(string(blockRaw)))
		}
		return CallResult{
			Content: strings.Join(parts, "\n"),
			IsError: payload.IsError,
		}, nil
	}

	if len(bytes.TrimSpace(payload.ToolResult)) > 0 {
		var s string
		if err := json.Unmarshal(payload.ToolResult, &s); err == nil {
			return CallResult{Content: s, IsError: payload.IsError}, nil
		}
		return CallResult{Content: strings.TrimSpace(string(payload.ToolResult)), IsError: payload.IsError}, nil
	}

	return CallResult{Content: "", IsError: payload.IsError}, nil
}

func mapUpstreamRPCError(upstreamName string, errObj *jsonRPCError) error {
	if errObj == nil {
		return nil
	}
	lower := strings.ToLower(errObj.Message)
	if errObj.Code == -32602 && strings.Contains(lower, "tool") &&
		(strings.Contains(lower, "not found") || strings.Contains(lower, "unknown")) {
		return fmt.Errorf("%w: upstream %q: %s", ErrToolNotFound, upstreamName, errObj.Message)
	}
	return fmt.Errorf("upstream %q rpc error (%d): %s", upstreamName, errObj.Code, errObj.Message)
}

func matchJSONRPCID(raw json.RawMessage, expected int64) bool {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return false
	}
	var num int64
	if err := json.Unmarshal(raw, &num); err == nil {
		return num == expected
	}
	return false
}

// extractHeaderSecrets collects credential tokens from configured HTTP headers so Gateway
// automatically scrubs accidental upstream credential echoes from tool outputs and audit logs.
func extractHeaderSecrets(headers map[string]string) []string {
	if len(headers) == 0 {
		return nil
	}
	ignored := map[string]struct{}{
		"accept":          {},
		"accept-encoding": {},
		"accept-language": {},
		"connection":      {},
		"content-type":    {},
		"user-agent":      {},
	}
	var secrets []string
	for k, v := range headers {
		if _, skip := ignored[strings.ToLower(strings.TrimSpace(k))]; skip {
			continue
		}
		val := strings.TrimSpace(v)
		if len(val) >= 4 {
			secrets = append(secrets, val)
		}
		for _, prefix := range []string{"Bearer ", "bearer ", "Basic ", "basic "} {
			if strings.HasPrefix(val, prefix) {
				tok := strings.TrimSpace(val[len(prefix):])
				if len(tok) >= 4 {
					secrets = append(secrets, tok)
				}
			}
		}
	}
	return secrets
}

// extractEnvSecrets collects values of sensitive-looking environment variable names
// (e.g. *_TOKEN, *_KEY, *_SECRET, *_PASSWORD, *_AUTH*) for automatic output redaction.
func extractEnvSecrets(env map[string]string) []string {
	if len(env) == 0 {
		return nil
	}
	markers := []string{"SECRET", "TOKEN", "KEY", "PASS", "AUTH", "CREDENTIAL"}
	var secrets []string
	for k, v := range env {
		upper := strings.ToUpper(strings.TrimSpace(k))
		val := strings.TrimSpace(v)
		if len(val) < 4 {
			continue
		}
		for _, m := range markers {
			if strings.Contains(upper, m) {
				secrets = append(secrets, val)
				break
			}
		}
	}
	return secrets
}
