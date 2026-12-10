package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/KailBug/Kepler/internal/controlplane"
	"github.com/KailBug/Kepler/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

var errUpstreamSessionExpired = errors.New("upstream mcp session expired")

// HTTPUpstreamOptions configures a Streamable HTTP upstream MCP client.
type HTTPUpstreamOptions struct {
	Name       string
	URL        string
	Headers    map[string]string
	Timeout    time.Duration
	HTTPClient *http.Client
	Logger     *slog.Logger
}

// HTTPUpstream proxies tools/list and tools/call to a remote MCP server over Streamable HTTP (2025-03-26).
type HTTPUpstream struct {
	name    string
	url     string
	headers map[string]string
	timeout time.Duration
	client  *http.Client
	logger  *slog.Logger

	nextID atomic.Int64
	closed atomic.Bool

	sessionMu   sync.Mutex
	initialized bool
	sessionID   string
}

var _ Upstream = (*HTTPUpstream)(nil)

// NewHTTPUpstream constructs a validated Streamable HTTP upstream MCP client.
func NewHTTPUpstream(opts HTTPUpstreamOptions) (*HTTPUpstream, error) {
	name := strings.TrimSpace(opts.Name)
	if _, _, ok := controlplane.SplitNamespacedTool(name + ".probe"); !ok {
		return nil, fmt.Errorf("invalid upstream name %q", opts.Name)
	}
	rawURL := strings.TrimSpace(opts.URL)
	parsed, err := url.Parse(rawURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("upstream %q: invalid url %q", name, opts.URL)
	}

	timeout := opts.Timeout
	if timeout < 0 {
		return nil, fmt.Errorf("upstream %q: timeout must be non-negative", name)
	}
	if timeout == 0 {
		timeout = controlplane.DefaultUpstreamTimeout
	}

	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	return &HTTPUpstream{
		name:    name,
		url:     rawURL,
		headers: maps.Clone(opts.Headers),
		timeout: timeout,
		client:  client,
		logger:  logger,
	}, nil
}

func (u *HTTPUpstream) Name() string { return u.name }

func (u *HTTPUpstream) ListTools(ctx context.Context) ([]ToolMetadata, error) {
	if u.closed.Load() {
		return nil, fmt.Errorf("upstream %q is closed", u.name)
	}

	var all []ToolMetadata
	var cursor string
	for page := 0; page < maxToolsListPages; page++ {
		params := map[string]any{}
		if cursor != "" {
			params["cursor"] = cursor
		}
		raw, err := u.callWithReinit(ctx, "tools/list", params, nil, false)
		if err != nil {
			return nil, err
		}
		tools, next, err := parseMCPToolsListResult(raw)
		if err != nil {
			return nil, fmt.Errorf("upstream %q: %w", u.name, err)
		}
		all = append(all, tools...)
		if next == "" {
			break
		}
		cursor = next
	}
	return all, nil
}

func (u *HTTPUpstream) CallTool(ctx context.Context, remoteTool string, call CallContext, args json.RawMessage) (CallResult, error) {
	if u.closed.Load() {
		return CallResult{}, fmt.Errorf("upstream %q is closed", u.name)
	}
	remoteTool = strings.TrimSpace(remoteTool)
	if remoteTool == "" {
		return CallResult{}, fmt.Errorf("%w: empty remote tool name", ErrToolNotFound)
	}

	ctx, span := telemetry.Tracer("kepler.gateway").Start(ctx, "kepler.gateway.upstream.http")
	defer span.End()
	span.SetAttributes(
		attribute.String("kepler.upstream.name", u.name),
		attribute.String("kepler.upstream.transport", controlplane.UpstreamTransportHTTP),
		attribute.String("gen_ai.tool.name", remoteTool),
	)

	traceparent := telemetry.InjectTraceparent(ctx)
	params := buildMCPCallToolParams(remoteTool, call, args, traceparent)

	var extraHeaders map[string]string
	if call.IdempotencyKey != "" {
		extraHeaders = map[string]string{"Idempotency-Key": call.IdempotencyKey}
	}

	raw, err := u.callWithReinit(ctx, "tools/call", params, extraHeaders, true)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return CallResult{}, err
	}
	res, err := parseMCPCallToolResult(raw)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return CallResult{}, fmt.Errorf("upstream %q: %w", u.name, err)
	}
	if res.IsError {
		span.SetStatus(codes.Error, "upstream tool returned isError=true")
	}
	return res, nil
}

func (u *HTTPUpstream) Close(ctx context.Context) error {
	if !u.closed.CompareAndSwap(false, true) {
		return nil
	}
	u.sessionMu.Lock()
	sid := u.sessionID
	u.initialized = false
	u.sessionID = ""
	u.sessionMu.Unlock()

	if sid == "" {
		return nil
	}

	closeCtx := ctx
	var cancel context.CancelFunc
	if u.timeout > 0 {
		closeCtx, cancel = context.WithTimeout(ctx, min(u.timeout, 3*time.Second))
		defer cancel()
	}
	req, err := http.NewRequestWithContext(closeCtx, http.MethodDelete, u.url, nil)
	if err != nil {
		return nil
	}
	u.applyHeaders(req, sid, closeCtx, nil)
	resp, err := u.client.Do(req)
	if err == nil && resp != nil {
		_ = resp.Body.Close()
	}
	return nil
}

func (u *HTTPUpstream) callWithReinit(
	ctx context.Context,
	method string,
	params any,
	extraHeaders map[string]string,
	notifyCancelOnAbort bool,
) (json.RawMessage, error) {
	for attempt := 0; attempt < 2; attempt++ {
		sid, err := u.ensureInitialized(ctx)
		if err != nil {
			return nil, err
		}
		raw, err := u.sendRPC(ctx, sid, method, params, extraHeaders, notifyCancelOnAbort)
		if errors.Is(err, errUpstreamSessionExpired) && attempt == 0 {
			u.invalidateSession(sid)
			continue
		}
		return raw, err
	}
	return nil, fmt.Errorf("upstream %q: session re-initialization failed", u.name)
}

func (u *HTTPUpstream) ensureInitialized(ctx context.Context) (string, error) {
	u.sessionMu.Lock()
	defer u.sessionMu.Unlock()

	if u.closed.Load() {
		return "", fmt.Errorf("upstream %q is closed", u.name)
	}
	if u.initialized {
		return u.sessionID, nil
	}

	initCtx := ctx
	var cancel context.CancelFunc
	if u.timeout > 0 {
		initCtx, cancel = context.WithTimeout(ctx, u.timeout)
		defer cancel()
	}

	reqID := u.nextID.Add(1)
	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      reqID,
		"method":  "initialize",
		"params":  mcpInitializeParams(),
	})
	if err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(initCtx, http.MethodPost, u.url, bytes.NewReader(payload))
	if err != nil {
		return "", fmt.Errorf("upstream %q initialize request: %w", u.name, err)
	}
	u.applyHeaders(req, "", initCtx, nil)

	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("upstream %q initialize failed: %w", u.name, err)
	}
	sid := strings.TrimSpace(resp.Header.Get("Mcp-Session-Id"))
	_, decodeErr := u.decodeHTTPResponse(resp, reqID, "")
	_ = resp.Body.Close()
	if decodeErr != nil {
		return "", fmt.Errorf("upstream %q initialize: %w", u.name, decodeErr)
	}

	// Send MCP notifications/initialized notification.
	notifPayload, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/initialized",
	})
	notifReq, err := http.NewRequestWithContext(initCtx, http.MethodPost, u.url, bytes.NewReader(notifPayload))
	if err == nil {
		u.applyHeaders(notifReq, sid, initCtx, nil)
		if notifResp, doErr := u.client.Do(notifReq); doErr == nil && notifResp != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(notifResp.Body, 4096))
			_ = notifResp.Body.Close()
		}
	}

	u.initialized = true
	u.sessionID = sid
	return sid, nil
}

func (u *HTTPUpstream) invalidateSession(expectedSID string) {
	u.sessionMu.Lock()
	defer u.sessionMu.Unlock()
	if u.sessionID == expectedSID {
		u.initialized = false
		u.sessionID = ""
	}
}

func (u *HTTPUpstream) sendRPC(
	callerCtx context.Context,
	sid string,
	method string,
	params any,
	extraHeaders map[string]string,
	notifyCancelOnAbort bool,
) (json.RawMessage, error) {
	reqCtx := callerCtx
	var cancel context.CancelFunc
	if u.timeout > 0 {
		reqCtx, cancel = context.WithTimeout(callerCtx, u.timeout)
		defer cancel()
	}

	reqID := u.nextID.Add(1)
	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      reqID,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		return nil, err
	}

	var stopCancelWatch chan struct{}
	if notifyCancelOnAbort {
		stopCancelWatch = make(chan struct{})
		go func() {
			select {
			case <-stopCancelWatch:
				return
			case <-callerCtx.Done():
				u.sendCancelNotification(sid, reqID)
			}
		}()
		defer close(stopCancelWatch)
	}

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, u.url, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("upstream %q build %s request: %w", u.name, method, err)
	}
	u.applyHeaders(req, sid, reqCtx, extraHeaders)

	resp, err := u.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("upstream %q %s failed: %w", u.name, method, err)
	}
	defer resp.Body.Close()

	return u.decodeHTTPResponse(resp, reqID, sid)
}

func (u *HTTPUpstream) sendCancelNotification(sid string, reqID int64) {
	notifCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/cancelled",
		"params": map[string]any{
			"requestId": reqID,
			"reason":    "cancelled by downstream caller",
		},
	})
	if err != nil {
		return
	}
	req, err := http.NewRequestWithContext(notifCtx, http.MethodPost, u.url, bytes.NewReader(payload))
	if err != nil {
		return
	}
	u.applyHeaders(req, sid, notifCtx, nil)
	if resp, err := u.client.Do(req); err == nil && resp != nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}
}

func (u *HTTPUpstream) applyHeaders(req *http.Request, sid string, ctx context.Context, extra map[string]string) {
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	for k, v := range u.headers {
		req.Header.Set(k, v)
	}
	for k, v := range extra {
		req.Header.Set(k, v)
	}
	if sid != "" {
		req.Header.Set("Mcp-Session-Id", sid)
	}
	if tp := telemetry.InjectTraceparent(ctx); tp != "" {
		req.Header.Set("traceparent", tp)
	}
}

func (u *HTTPUpstream) decodeHTTPResponse(resp *http.Response, expectedID int64, activeSID string) (json.RawMessage, error) {
	if resp.StatusCode == http.StatusNotFound && activeSID != "" {
		return nil, errUpstreamSessionExpired
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		var wire jsonRPCWireMessage
		if json.Unmarshal(body, &wire) == nil && wire.Error != nil {
			return nil, mapUpstreamRPCError(u.name, wire.Error)
		}
		return nil, fmt.Errorf("upstream %q returned HTTP %d: %s", u.name, resp.StatusCode, strings.TrimSpace(string(body)))
	}

	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if strings.HasPrefix(ct, "text/event-stream") {
		return u.readSSEResponse(resp.Body, expectedID)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamWireBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}
	if len(body) > maxUpstreamWireBytes {
		return nil, fmt.Errorf("upstream %q response exceeds %d bytes", u.name, maxUpstreamWireBytes)
	}

	var wire jsonRPCWireMessage
	if err := json.Unmarshal(body, &wire); err != nil {
		return nil, fmt.Errorf("invalid JSON-RPC response: %w", err)
	}
	if wire.Error != nil {
		return nil, mapUpstreamRPCError(u.name, wire.Error)
	}
	return wire.Result, nil
}

func (u *HTTPUpstream) readSSEResponse(r io.Reader, expectedID int64) (json.RawMessage, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), maxUpstreamWireBytes)

	var dataLines []string
	processEvent := func() (json.RawMessage, bool, error) {
		if len(dataLines) == 0 {
			return nil, false, nil
		}
		joined := strings.TrimSpace(strings.Join(dataLines, "\n"))
		dataLines = dataLines[:0]
		if joined == "" {
			return nil, false, nil
		}
		var wire jsonRPCWireMessage
		if err := json.Unmarshal([]byte(joined), &wire); err != nil {
			return nil, false, nil
		}
		if !matchJSONRPCID(wire.ID, expectedID) {
			return nil, false, nil
		}
		if wire.Error != nil {
			return nil, true, mapUpstreamRPCError(u.name, wire.Error)
		}
		return wire.Result, true, nil
	}

	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			res, matched, err := processEvent()
			if err != nil || matched {
				return res, err
			}
			continue
		}
		if after, ok := strings.CutPrefix(line, "data:"); ok {
			dataLines = append(dataLines, strings.TrimPrefix(after, " "))
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read SSE stream: %w", err)
	}
	if res, matched, err := processEvent(); err != nil || matched {
		return res, err
	}
	return nil, fmt.Errorf("upstream %q SSE stream ended without matching JSON-RPC response id=%d", u.name, expectedID)
}
