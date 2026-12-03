package mockllm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/KailBug/Kepler/internal/telemetry"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

const (
	DefaultAddr      = "127.0.0.1:18090"
	DefaultChunkSize = 8
	maxRequestBytes  = 4 << 20
)

// HTTPError allows a Responder or fault injector to return a specific HTTP status,
// optional headers (such as Retry-After), and OpenAI-formatted error payload.
type HTTPError struct {
	Status  int
	Type    string
	Code    string
	Message string
	Headers map[string]string
}

func (e *HTTPError) Error() string { return e.Message }

// Options configures a mockllm Server.
type Options struct {
	Addr              string
	APIKey            string
	Models            []string
	Responder         Responder
	DefaultChunkSize  int
	DefaultChunkDelay time.Duration
	Logger            *slog.Logger
	Now               func() time.Time
}

// Server serves OpenAI-compatible /v1/models and /v1/chat/completions endpoints.
type Server struct {
	addr        string
	apiKey      string
	models      []string
	modelSet    map[string]struct{}
	responder   Responder
	chunkSize   int
	chunkDelay  time.Duration
	logger      *slog.Logger
	now         func() time.Time
	createdUnix int64
	metrics     *Metrics
	mux         *http.ServeMux
	httpServer  *http.Server
	listener    net.Listener
}

func NewServer(opts Options) *Server {
	addr := opts.Addr
	if addr == "" {
		addr = DefaultAddr
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	chunkSize := opts.DefaultChunkSize
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}
	models := append([]string(nil), opts.Models...)
	if len(models) == 0 {
		models = append([]string(nil), DefaultModels...)
	}
	modelSet := make(map[string]struct{}, len(models))
	for _, m := range models {
		modelSet[m] = struct{}{}
	}
	responder := opts.Responder
	if responder == nil {
		responder = EchoResponder{
			ChunkSize:  chunkSize,
			ChunkDelay: opts.DefaultChunkDelay,
		}
	}
	if provider, ok := responder.(interface{ ModelIDs() []string }); ok {
		for _, id := range provider.ModelIDs() {
			if _, exists := modelSet[id]; !exists {
				modelSet[id] = struct{}{}
				models = append(models, id)
			}
		}
	}

	s := &Server{
		addr:        addr,
		apiKey:      strings.TrimSpace(opts.APIKey),
		models:      models,
		modelSet:    modelSet,
		responder:   responder,
		chunkSize:   chunkSize,
		chunkDelay:  opts.DefaultChunkDelay,
		logger:      logger,
		now:         nowFn,
		createdUnix: nowFn().Unix(),
		metrics:     NewMetrics(),
		mux:         http.NewServeMux(),
	}
	s.registerRoutes()
	return s
}

// Metrics returns the server's Prometheus-style counters.
func (s *Server) Metrics() *Metrics { return s.metrics }

// Handler returns the http.Handler for embedding in httptest.NewServer or custom servers.
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := telemetry.ExtractHTTPHeaders(r.Context(), r.Header)
		w.Header().Set("X-Request-Id", "req_"+strings.ReplaceAll(uuid.NewString(), "-", ""))
		s.mux.ServeHTTP(w, r.WithContext(ctx))
	})
}

// Addr returns the bound TCP address after Start (useful when started with ":0").
func (s *Server) Addr() string {
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.addr
}

// Start listens on Addr and serves HTTP requests in the background.
func (s *Server) Start(_ context.Context) error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.listener = ln
	s.httpServer = &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		if err := s.httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.logger.Error("kepler-mockllm server stopped unexpectedly", "error", err)
		}
	}()
	s.logger.Info("kepler-mockllm listening", "addr", ln.Addr().String(), "models", s.models)
	return nil
}

// Stop gracefully shuts down the HTTP server.
func (s *Server) Stop(ctx context.Context) error {
	if s.httpServer == nil {
		return nil
	}
	return s.httpServer.Shutdown(ctx)
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{
			"status":  "ok",
			"service": "kepler-mockllm",
		})
	})
	s.mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, s.metrics.RenderPrometheus())
	})

	s.mux.HandleFunc("GET /v1/models", s.handleListModels)
	s.mux.HandleFunc("GET /models", s.handleListModels)
	s.mux.HandleFunc("GET /v1/models/{id}", s.handleGetModel)
	s.mux.HandleFunc("GET /models/{id}", s.handleGetModel)
	s.mux.HandleFunc("GET /v1/scenarios", s.handleListScenarios)

	s.mux.HandleFunc("POST /v1/chat/completions", s.handleChatCompletions)
	s.mux.HandleFunc("POST /chat/completions", s.handleChatCompletions)
}

func (s *Server) handleListScenarios(w http.ResponseWriter, r *http.Request) {
	if !s.checkAuth(w, r) {
		return
	}
	summaries := []ScenarioSummary{}
	if provider, ok := s.responder.(interface{ Summaries() []ScenarioSummary }); ok {
		summaries = provider.Summaries()
	}
	writeJSON(w, http.StatusOK, map[string]any{"scenarios": summaries})
}

func (s *Server) checkAuth(w http.ResponseWriter, r *http.Request) bool {
	if s.apiKey == "" {
		return true
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	const prefix = "Bearer "
	if !strings.HasPrefix(auth, prefix) || strings.TrimSpace(auth[len(prefix):]) != s.apiKey {
		writeAPIError(w, http.StatusUnauthorized, "authentication_error", "invalid_api_key", "Incorrect API key provided")
		return false
	}
	return true
}

func (s *Server) handleListModels(w http.ResponseWriter, r *http.Request) {
	if !s.checkAuth(w, r) {
		return
	}
	data := make([]ModelObject, len(s.models))
	for i, id := range s.models {
		data[i] = ModelObject{
			ID:      id,
			Object:  "model",
			Created: s.createdUnix,
			OwnedBy: "kepler-mockllm",
		}
	}
	writeJSON(w, http.StatusOK, ModelListResponse{
		Object: "list",
		Data:   data,
	})
}

func (s *Server) handleGetModel(w http.ResponseWriter, r *http.Request) {
	if !s.checkAuth(w, r) {
		return
	}
	id := r.PathValue("id")
	if _, ok := s.modelSet[id]; !ok {
		writeAPIError(w, http.StatusNotFound, "invalid_request_error", "model_not_found", fmt.Sprintf("The model '%s' does not exist", id))
		return
	}
	writeJSON(w, http.StatusOK, ModelObject{
		ID:      id,
		Object:  "model",
		Created: s.createdUnix,
		OwnedBy: "kepler-mockllm",
	})
}

func (s *Server) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	if !s.checkAuth(w, r) {
		return
	}

	start := time.Now()
	ctx, span := telemetry.Tracer("kepler.mockllm").Start(r.Context(), "kepler.mockllm.chat_completions")
	defer span.End()

	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBytes))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to read request body")
		s.metrics.RecordRequest("", false, http.StatusBadRequest, time.Since(start).Milliseconds())
		writeAPIError(w, http.StatusBadRequest, "invalid_request_error", "", "failed to read request body")
		return
	}

	var req ChatCompletionRequest
	if err := json.Unmarshal(body, &req); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "invalid JSON request body")
		s.metrics.RecordRequest("", false, http.StatusBadRequest, time.Since(start).Milliseconds())
		writeAPIError(w, http.StatusBadRequest, "invalid_request_error", "", "invalid JSON request body: "+err.Error())
		return
	}
	if strings.TrimSpace(req.Model) == "" {
		span.SetStatus(codes.Error, "missing model")
		s.metrics.RecordRequest("", req.Stream, http.StatusBadRequest, time.Since(start).Milliseconds())
		writeAPIError(w, http.StatusBadRequest, "invalid_request_error", "", "you must provide a model parameter")
		return
	}
	if len(req.Messages) == 0 {
		span.SetStatus(codes.Error, "empty messages")
		s.metrics.RecordRequest(req.Model, req.Stream, http.StatusBadRequest, time.Since(start).Milliseconds())
		writeAPIError(w, http.StatusBadRequest, "invalid_request_error", "", "messages must be a non-empty array")
		return
	}

	span.SetAttributes(
		attribute.String("gen_ai.request.model", req.Model),
		attribute.Bool("kepler.mockllm.stream", req.Stream),
		attribute.Int("kepler.mockllm.messages_count", len(req.Messages)),
	)
	if scHdr := strings.TrimSpace(r.Header.Get(HeaderScenario)); scHdr != "" {
		span.SetAttributes(attribute.String("kepler.mockllm.scenario", scHdr))
	}

	plan, err := s.responder.Respond(ctx, req, r.Header)
	if err != nil {
		var httpErr *HTTPError
		if errors.As(err, &httpErr) {
			for k, v := range httpErr.Headers {
				w.Header().Set(k, v)
			}
			status := httpErr.Status
			if status == 0 {
				status = http.StatusInternalServerError
			}
			errType := httpErr.Type
			if errType == "" {
				errType = "server_error"
			}
			faultLabel := classifyHTTPFault(status, httpErr.Code)
			if faultLabel != "" {
				span.SetAttributes(attribute.String("kepler.mockllm.fault", faultLabel))
				s.metrics.RecordFault(faultLabel)
			}
			span.RecordError(err)
			span.SetStatus(codes.Error, httpErr.Message)
			s.metrics.RecordRequest(req.Model, req.Stream, status, time.Since(start).Milliseconds())
			writeAPIError(w, status, errType, httpErr.Code, httpErr.Message)
			return
		}
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		s.metrics.RecordRequest(req.Model, req.Stream, http.StatusInternalServerError, time.Since(start).Milliseconds())
		writeAPIError(w, http.StatusInternalServerError, "server_error", "", err.Error())
		return
	}

	plan = s.normalizePlan(req, plan)
	completionID := "chatcmpl-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	created := s.now().Unix()
	usage := estimateUsage(req, plan)

	span.SetAttributes(
		attribute.String("kepler.mockllm.finish_reason", plan.FinishReason),
		attribute.Int("gen_ai.usage.input_tokens", usage.PromptTokens),
		attribute.Int("gen_ai.usage.output_tokens", usage.CompletionTokens),
	)
	if plan.InjectedFault != "" {
		span.SetAttributes(attribute.String("kepler.mockllm.fault", plan.InjectedFault))
		s.metrics.RecordFault(plan.InjectedFault)
		if plan.DropAfterChunks > 0 || plan.MalformedJSON {
			span.SetStatus(codes.Error, "injected wire fault: "+plan.InjectedFault)
		}
	}

	if req.Stream {
		chunks := s.writeStreamCompletion(w, r.WithContext(ctx), req, plan, completionID, created, usage)
		s.metrics.AddStreamChunks(chunks)
		s.metrics.RecordRequest(req.Model, true, http.StatusOK, time.Since(start).Milliseconds())
		return
	}
	s.writeJSONCompletion(w, plan, completionID, created, usage)
	s.metrics.RecordRequest(req.Model, false, http.StatusOK, time.Since(start).Milliseconds())
}

func classifyHTTPFault(status int, code string) string {
	switch {
	case status == http.StatusTooManyRequests:
		return Fault429
	case code == "stream_disconnected":
		return FaultDropStream
	case status >= 500 && status <= 599:
		return Fault5xx
	default:
		return ""
	}
}

func (s *Server) normalizePlan(req ChatCompletionRequest, plan ResponsePlan) ResponsePlan {
	if plan.Model == "" {
		plan.Model = req.Model
	}
	if plan.ChunkSize <= 0 {
		plan.ChunkSize = s.chunkSize
	}
	if plan.ChunkDelay < 0 {
		plan.ChunkDelay = 0
	} else if plan.ChunkDelay == 0 && s.chunkDelay > 0 {
		plan.ChunkDelay = s.chunkDelay
	}
	for i := range plan.ToolCalls {
		if plan.ToolCalls[i].Type == "" {
			plan.ToolCalls[i].Type = "function"
		}
		if plan.ToolCalls[i].ID == "" {
			plan.ToolCalls[i].ID = fmt.Sprintf("call_%s_%d", strings.ReplaceAll(uuid.NewString(), "-", "")[:12], i)
		}
	}
	if plan.FinishReason == "" {
		if len(plan.ToolCalls) > 0 {
			plan.FinishReason = "tool_calls"
		} else {
			plan.FinishReason = "stop"
		}
	}
	return plan
}

func (s *Server) writeJSONCompletion(w http.ResponseWriter, plan ResponsePlan, id string, created int64, usage Usage) {
	if plan.MalformedJSON {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, `{"id":%q,"object":"chat.completion","choices":[{"index":0,"message":`, id)
		return
	}
	var contentPtr *string
	if plan.Content != "" || len(plan.ToolCalls) == 0 {
		c := plan.Content
		contentPtr = &c
	}
	writeJSON(w, http.StatusOK, ChatCompletionResponse{
		ID:      id,
		Object:  "chat.completion",
		Created: created,
		Model:   plan.Model,
		Choices: []Choice{{
			Index: 0,
			Message: ResponseMessage{
				Role:      "assistant",
				Content:   contentPtr,
				ToolCalls: plan.ToolCalls,
			},
			FinishReason: plan.FinishReason,
		}},
		Usage: &usage,
	})
}

func (s *Server) writeStreamCompletion(
	w http.ResponseWriter,
	r *http.Request,
	req ChatCompletionRequest,
	plan ResponsePlan,
	id string,
	created int64,
	usage Usage,
) int64 {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeAPIError(w, http.StatusInternalServerError, "server_error", "", "streaming unsupported")
		return 0
	}

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	ctx := r.Context()
	var sentChunks int64
	writeChunk := func(chunk ChatCompletionChunk) bool {
		raw, err := json.Marshal(chunk)
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", raw); err != nil {
			return false
		}
		flusher.Flush()
		sentChunks++
		if plan.DropAfterChunks > 0 && int(sentChunks) >= plan.DropAfterChunks {
			return false
		}
		return true
	}
	sleepDelay := func() bool {
		if plan.ChunkDelay <= 0 {
			return ctx.Err() == nil
		}
		timer := time.NewTimer(plan.ChunkDelay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			return true
		}
	}

	// 1. Opening role delta chunk
	empty := ""
	openDelta := ChunkDelta{Role: "assistant"}
	if len(plan.ToolCalls) == 0 {
		openDelta.Content = &empty
	}
	if !writeChunk(ChatCompletionChunk{
		ID:      id,
		Object:  "chat.completion.chunk",
		Created: created,
		Model:   plan.Model,
		Choices: []ChunkChoice{{Index: 0, Delta: openDelta}},
	}) {
		return sentChunks
	}

	if plan.MalformedJSON {
		_, _ = fmt.Fprintf(w, "data: {\"id\":%q,\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"corrupt\n\n", id)
		flusher.Flush()
		sentChunks++
		return sentChunks
	}

	// 2. Content text deltas
	for _, part := range splitRunes(plan.Content, plan.ChunkSize) {
		if !sleepDelay() {
			return sentChunks
		}
		p := part
		if !writeChunk(ChatCompletionChunk{
			ID:      id,
			Object:  "chat.completion.chunk",
			Created: created,
			Model:   plan.Model,
			Choices: []ChunkChoice{{Index: 0, Delta: ChunkDelta{Content: &p}}},
		}) {
			return sentChunks
		}
	}

	// 3. Tool call deltas (header with id/type/name, followed by chunked arguments)
	for idx, tc := range plan.ToolCalls {
		if !sleepDelay() {
			return sentChunks
		}
		if !writeChunk(ChatCompletionChunk{
			ID:      id,
			Object:  "chat.completion.chunk",
			Created: created,
			Model:   plan.Model,
			Choices: []ChunkChoice{{
				Index: 0,
				Delta: ChunkDelta{
					ToolCalls: []ChunkToolCall{{
						Index: idx,
						ID:    tc.ID,
						Type:  tc.Type,
						Function: ChunkFunctionCall{
							Name:      tc.Function.Name,
							Arguments: "",
						},
					}},
				},
			}},
		}) {
			return sentChunks
		}
		for _, argPart := range splitRunes(tc.Function.Arguments, plan.ChunkSize) {
			if !sleepDelay() {
				return sentChunks
			}
			if !writeChunk(ChatCompletionChunk{
				ID:      id,
				Object:  "chat.completion.chunk",
				Created: created,
				Model:   plan.Model,
				Choices: []ChunkChoice{{
					Index: 0,
					Delta: ChunkDelta{
						ToolCalls: []ChunkToolCall{{
							Index: idx,
							Function: ChunkFunctionCall{
								Arguments: argPart,
							},
						}},
					},
				}},
			}) {
				return sentChunks
			}
		}
	}

	// 4. Final finish_reason chunk
	finish := plan.FinishReason
	if !writeChunk(ChatCompletionChunk{
		ID:      id,
		Object:  "chat.completion.chunk",
		Created: created,
		Model:   plan.Model,
		Choices: []ChunkChoice{{Index: 0, Delta: ChunkDelta{}, FinishReason: &finish}},
	}) {
		return sentChunks
	}

	// 5. Optional trailing usage chunk when stream_options.include_usage is set
	if req.StreamOptions != nil && req.StreamOptions.IncludeUsage {
		u := usage
		if !writeChunk(ChatCompletionChunk{
			ID:      id,
			Object:  "chat.completion.chunk",
			Created: created,
			Model:   plan.Model,
			Choices: []ChunkChoice{},
			Usage:   &u,
		}) {
			return sentChunks
		}
	}

	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	flusher.Flush()
	return sentChunks
}

func splitRunes(text string, chunkSize int) []string {
	if text == "" {
		return nil
	}
	if chunkSize <= 0 {
		return []string{text}
	}
	runes := []rune(text)
	out := make([]string, 0, (len(runes)+chunkSize-1)/chunkSize)
	for i := 0; i < len(runes); i += chunkSize {
		end := i + chunkSize
		if end > len(runes) {
			end = len(runes)
		}
		out = append(out, string(runes[i:end]))
	}
	return out
}

func estimateUsage(req ChatCompletionRequest, plan ResponsePlan) Usage {
	promptChars := 0
	for _, m := range req.Messages {
		promptChars += utf8.RuneCountInString(m.ContentText())
	}
	completionChars := utf8.RuneCountInString(plan.Content)
	for _, tc := range plan.ToolCalls {
		completionChars += utf8.RuneCountInString(tc.Function.Name) + utf8.RuneCountInString(tc.Function.Arguments)
	}
	promptTokens := max(1, (promptChars+3)/4)
	completionTokens := max(1, (completionChars+3)/4)
	return Usage{
		PromptTokens:     promptTokens,
		CompletionTokens: completionTokens,
		TotalTokens:      promptTokens + completionTokens,
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeAPIError(w http.ResponseWriter, status int, errType, code, message string) {
	var codePtr *string
	if code != "" {
		c := code
		codePtr = &c
	}
	writeJSON(w, status, ErrorEnvelope{
		Error: APIError{
			Message: message,
			Type:    errType,
			Code:    codePtr,
		},
	})
}
