package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/KailBug/Kepler/internal/controlplane"
	"github.com/KailBug/Kepler/internal/telemetry"
	"github.com/google/uuid"
)

const (
	mcpProtocolVersion = "2025-03-26"
	mcpServerName      = "kepler-mcp-gateway"
	mcpServerVersion   = "0.1.0"
)

type jsonRPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type jsonRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *jsonRPCError   `json:"error,omitempty"`
}

type jsonRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// MCPHandler returns an http.Handler implementing the MCP Streamable HTTP transport (JSON-RPC 2.0).
func (g *Gateway) MCPHandler() http.Handler {
	var inFlight sync.Map // "<mcpSessionId>:<rpcId>" -> context.CancelFunc
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodDelete:
			// Client closing MCP session.
			w.WriteHeader(http.StatusNoContent)
			return
		case http.MethodGet:
			// Standalone server-push SSE stream is optional in MCP Streamable HTTP;
			// 405 tells @modelcontextprotocol/sdk to stay on request/response POST.
			w.Header().Set("Allow", "POST, DELETE")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		case http.MethodPost:
		default:
			w.Header().Set("Allow", "POST, DELETE")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
		if err != nil {
			writeRPCError(w, http.StatusBadRequest, nil, -32700, "failed to read request body")
			return
		}

		var req jsonRPCRequest
		if err := json.Unmarshal(body, &req); err != nil {
			writeRPCError(w, http.StatusBadRequest, nil, -32700, "invalid JSON-RPC payload")
			return
		}
		if req.JSONRPC != "2.0" || req.Method == "" {
			writeRPCError(w, http.StatusBadRequest, req.ID, -32600, "invalid JSON-RPC 2.0 request")
			return
		}

		mcpSessionID := strings.TrimSpace(r.Header.Get("Mcp-Session-Id"))

		// JSON-RPC notifications have no "id" and expect 202 Accepted per MCP Streamable HTTP spec.
		if len(req.ID) == 0 || string(req.ID) == "null" {
			if req.Method == "notifications/cancelled" {
				var cancelParams struct {
					RequestID json.RawMessage `json:"requestId"`
				}
				if err := json.Unmarshal(req.Params, &cancelParams); err == nil && len(cancelParams.RequestID) > 0 {
					key := inFlightRPCKey(mcpSessionID, cancelParams.RequestID)
					if fn, ok := inFlight.Load(key); ok {
						fn.(context.CancelFunc)()
					}
				}
			}
			w.WriteHeader(http.StatusAccepted)
			return
		}

		switch req.Method {
		case "initialize":
			if _, authErr := g.AuthenticateHTTPRequest(r.Header, r.Header.Get("X-Kepler-Tenant"), r.Header.Get("X-Kepler-Agent-Id")); authErr != nil {
				writeRPCError(w, http.StatusUnauthorized, req.ID, -32003, authErr.Error())
				return
			}
			var params struct {
				ProtocolVersion string `json:"protocolVersion"`
			}
			_ = json.Unmarshal(req.Params, &params)
			protoVer := mcpProtocolVersion
			if params.ProtocolVersion != "" {
				protoVer = params.ProtocolVersion
			}
			w.Header().Set("Mcp-Session-Id", uuid.NewString())
			writeRPCResult(w, req.ID, map[string]any{
				"protocolVersion": protoVer,
				"capabilities": map[string]any{
					"tools": map[string]any{},
				},
				"serverInfo": map[string]string{
					"name":    mcpServerName,
					"version": mcpServerVersion,
				},
			})

		case "ping":
			writeRPCResult(w, req.ID, map[string]any{})

		case "tools/list":
			principal, authErr := g.AuthenticateHTTPRequest(
				r.Header,
				r.Header.Get("X-Kepler-Tenant"),
				r.Header.Get("X-Kepler-Agent-Id"),
			)
			if authErr != nil {
				writeRPCError(w, http.StatusUnauthorized, req.ID, -32003, authErr.Error())
				return
			}
			reqCtx := telemetry.ExtractHTTPHeaders(r.Context(), r.Header)
			tools := g.ListToolsFor(reqCtx, principal)
			wireTools := make([]map[string]any, len(tools))
			for i, t := range tools {
				item := map[string]any{
					"name":        t.Name,
					"description": t.Description,
					"inputSchema": t.InputSchema,
				}
				ann := map[string]any{}
				if t.Annotations != nil {
					if t.Annotations.ReadOnlyHint != nil {
						ann["readOnlyHint"] = *t.Annotations.ReadOnlyHint
					}
					if t.Annotations.DestructiveHint != nil {
						ann["destructiveHint"] = *t.Annotations.DestructiveHint
					}
					if t.Annotations.IdempotentHint != nil {
						ann["idempotentHint"] = *t.Annotations.IdempotentHint
					}
					if t.Annotations.OpenWorldHint != nil {
						ann["openWorldHint"] = *t.Annotations.OpenWorldHint
					}
				}
				if t.RequireApproval {
					ann["destructiveHint"] = true
					meta := map[string]any{"requireApproval": true}
					if t.PolicyReason != "" {
						meta["approvalReason"] = t.PolicyReason
					}
					item["_meta"] = meta
				} else if t.PolicyEffect == controlplane.EffectStage {
					meta := map[string]any{"staging": true}
					if t.PolicyReason != "" {
						meta["stagingReason"] = t.PolicyReason
					}
					item["_meta"] = meta
				}
				if len(ann) > 0 {
					item["annotations"] = ann
				}
				wireTools[i] = item
			}
			writeRPCResult(w, req.ID, map[string]any{"tools": wireTools})

		case "tools/call":
			var params struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
				Meta      struct {
					IdempotencyKey string `json:"idempotencyKey"`
					Tenant         string `json:"tenant"`
					TenantID       string `json:"tenantId"`
					AgentID        string `json:"agentId"`
					SessionID      string `json:"sessionId"`
					TurnID         string `json:"turnId"`
					ToolCallID     string `json:"toolCallId"`
					LeaseEpoch     int64  `json:"leaseEpoch"`
					Traceparent    string `json:"traceparent"`
				} `json:"_meta"`
			}
			if err := json.Unmarshal(req.Params, &params); err != nil || params.Name == "" {
				writeRPCError(w, http.StatusOK, req.ID, -32602, "tools/call requires a valid tool name")
				return
			}

			leaseEpoch := params.Meta.LeaseEpoch
			if rawEpoch := strings.TrimSpace(r.Header.Get("X-Kepler-Lease-Epoch")); rawEpoch != "" {
				if v, err := strconv.ParseInt(rawEpoch, 10, 64); err == nil && v > 0 {
					leaseEpoch = v
				}
			}

			rawTenant := firstNonEmpty(r.Header.Get("X-Kepler-Tenant"), params.Meta.Tenant, params.Meta.TenantID)
			rawAgent := firstNonEmpty(r.Header.Get("X-Kepler-Agent-Id"), params.Meta.AgentID)
			principal, authErr := g.AuthenticateHTTPRequest(r.Header, rawTenant, rawAgent)

			callCtx := CallContext{
				TenantID:       principal.TenantID,
				AgentID:        principal.AgentID,
				IdempotencyKey: firstNonEmpty(r.Header.Get("Idempotency-Key"), params.Meta.IdempotencyKey),
				SessionID:      firstNonEmpty(r.Header.Get("X-Kepler-Session-Id"), params.Meta.SessionID),
				TurnID:         firstNonEmpty(r.Header.Get("X-Kepler-Turn-Id"), params.Meta.TurnID),
				ToolCallID:     firstNonEmpty(r.Header.Get("X-Kepler-Tool-Call-Id"), params.Meta.ToolCallID),
				LeaseEpoch:     leaseEpoch,
			}
			if authErr != nil {
				g.RecordDeniedAudit(r.Context(), params.Name, callCtx, params.Arguments, authErr.Error())
				writeRPCError(w, http.StatusUnauthorized, req.ID, -32003, authErr.Error())
				return
			}

			// Propagate W3C trace context from JSON-RPC _meta.traceparent (preferred per-call) or HTTP header.
			reqCtx := telemetry.ExtractHTTPHeaders(r.Context(), r.Header)
			if params.Meta.Traceparent != "" {
				reqCtx = telemetry.ExtractTraceparent(reqCtx, params.Meta.Traceparent)
			}
			callReqCtx, cancelCall := context.WithCancel(reqCtx)
			rpcKey := inFlightRPCKey(mcpSessionID, req.ID)
			inFlight.Store(rpcKey, cancelCall)
			defer func() {
				inFlight.Delete(rpcKey)
				cancelCall()
			}()

			res, err := g.CallTool(callReqCtx, params.Name, callCtx, params.Arguments)
			if err != nil {
				switch {
				case errors.Is(err, ErrToolNotFound):
					writeRPCError(w, http.StatusOK, req.ID, -32602, err.Error())
				case errors.Is(err, ErrIdempotencyInProgress):
					writeRPCError(w, http.StatusConflict, req.ID, -32001, err.Error())
				case errors.Is(err, ErrIdempotencyStaleEpoch):
					writeRPCError(w, http.StatusConflict, req.ID, -32002, err.Error())
				case errors.Is(err, ErrSideEffectDropped):
					writeRPCError(w, http.StatusConflict, req.ID, -32004, err.Error())
				default:
					writeRPCError(w, http.StatusOK, req.ID, -32000, err.Error())
				}
				return
			}

			writeRPCResult(w, req.ID, map[string]any{
				"content": []map[string]string{
					{"type": "text", "text": res.Content},
				},
				"isError": res.IsError,
			})

		default:
			writeRPCError(w, http.StatusOK, req.ID, -32601, "method not found: "+req.Method)
		}
	})
}

// ToolsHandler returns an http.Handler serving GET /api/v1/tools?tenantId=&agentId= for Console visibility.
func (g *Gateway) ToolsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		principal := controlplane.Principal{
			TenantID: firstNonEmpty(q.Get("tenantId"), q.Get("tenant"), r.Header.Get("X-Kepler-Tenant")),
			AgentID:  firstNonEmpty(q.Get("agentId"), r.Header.Get("X-Kepler-Agent-Id")),
		}
		tools := g.ListToolsFor(r.Context(), principal)
		if tools == nil {
			tools = []ToolMetadata{}
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"tools": tools})
	})
}

// AuditHandler returns an http.Handler serving GET /api/v1/audit?sessionId=&toolName=&limit=.
func (g *Gateway) AuditHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		limit := 100
		if raw := r.URL.Query().Get("limit"); raw != "" {
			v, err := strconv.Atoi(raw)
			if err != nil || v <= 0 {
				w.Header().Set("Content-Type", "application/json; charset=utf-8")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"error": map[string]string{"code": "bad_request", "message": "limit must be a positive integer"},
				})
				return
			}
			limit = v
		}
		q := r.URL.Query()
		entries, err := g.ListAuditLogs(r.Context(), AuditFilter{
			TenantID:  firstNonEmpty(q.Get("tenantId"), q.Get("tenant")),
			AgentID:   q.Get("agentId"),
			SessionID: q.Get("sessionId"),
			ToolName:  q.Get("toolName"),
			Limit:     limit,
		})
		if err != nil {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error": map[string]string{"code": "internal", "message": err.Error()},
			})
			return
		}
		if entries == nil {
			entries = []AuditEntry{}
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"entries": entries})
	})
}

func inFlightRPCKey(mcpSessionID string, id json.RawMessage) string {
	return mcpSessionID + ":" + strings.TrimSpace(string(id))
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func writeRPCResult(w http.ResponseWriter, id json.RawMessage, result any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(jsonRPCResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result:  result,
	})
}

func writeRPCError(w http.ResponseWriter, httpStatus int, id json.RawMessage, code int, message string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(httpStatus)
	_ = json.NewEncoder(w).Encode(jsonRPCResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error:   &jsonRPCError{Code: code, Message: message},
	})
}
