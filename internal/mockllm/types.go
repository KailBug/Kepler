package mockllm

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

// DefaultModel is used when a model list is not explicitly configured.
const DefaultModel = "mock-gpt-4o"

// DefaultModels lists the built-in OpenAI-compatible model IDs exposed by /v1/models.
var DefaultModels = []string{
	"mock-gpt-4o",
	"mock-deepseek",
	"mock-echo",
}

// ChatCompletionRequest mirrors the OpenAI /v1/chat/completions request schema.
type ChatCompletionRequest struct {
	Model               string          `json:"model"`
	Messages            []Message       `json:"messages"`
	Tools               []ToolSpec      `json:"tools,omitempty"`
	ToolChoice          any             `json:"tool_choice,omitempty"`
	Stream              bool            `json:"stream,omitempty"`
	StreamOptions       *StreamOptions  `json:"stream_options,omitempty"`
	Temperature         *float64        `json:"temperature,omitempty"`
	MaxTokens           *int            `json:"max_tokens,omitempty"`
	MaxCompletionTokens *int            `json:"max_completion_tokens,omitempty"`
	ResponseFormat      json.RawMessage `json:"response_format,omitempty"`
}

// StreamOptions mirrors OpenAI stream_options.
type StreamOptions struct {
	IncludeUsage bool `json:"include_usage,omitempty"`
}

// Message mirrors an OpenAI chat message; Content accepts string, null, or multipart content blocks.
type Message struct {
	Role       string          `json:"role"`
	Content    json.RawMessage `json:"content,omitempty"`
	Name       string          `json:"name,omitempty"`
	ToolCallID string          `json:"tool_call_id,omitempty"`
	ToolCalls  []ToolCall      `json:"tool_calls,omitempty"`
}

// ContentText extracts plain text from string or OpenAI multipart array message content.
func (m Message) ContentText() string {
	raw := strings.TrimSpace(string(m.Content))
	if raw == "" || raw == "null" {
		return ""
	}
	var s string
	if err := json.Unmarshal(m.Content, &s); err == nil {
		return s
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(m.Content, &parts); err == nil {
		var b strings.Builder
		for _, p := range parts {
			if p.Text != "" {
				b.WriteString(p.Text)
			}
		}
		return b.String()
	}
	return raw
}

// ToolSpec describes a tool definition passed in an OpenAI chat completion request.
type ToolSpec struct {
	Type     string           `json:"type"`
	Function ToolFunctionSpec `json:"function"`
}

// ToolFunctionSpec describes the function signature inside ToolSpec.
type ToolFunctionSpec struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
}

// ToolCall mirrors an OpenAI assistant tool_call entry.
type ToolCall struct {
	ID       string       `json:"id"`
	Type     string       `json:"type"`
	Function FunctionCall `json:"function"`
}

// FunctionCall carries the function name and JSON-encoded argument string.
type FunctionCall struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// ChatCompletionResponse mirrors the non-streaming OpenAI chat.completion payload.
type ChatCompletionResponse struct {
	ID      string   `json:"id"`
	Object  string   `json:"object"`
	Created int64    `json:"created"`
	Model   string   `json:"model"`
	Choices []Choice `json:"choices"`
	Usage   *Usage   `json:"usage,omitempty"`
}

// Choice mirrors one completion choice in ChatCompletionResponse.
type Choice struct {
	Index        int             `json:"index"`
	Message      ResponseMessage `json:"message"`
	FinishReason string          `json:"finish_reason"`
}

// ResponseMessage mirrors the assistant message in a non-streaming completion choice.
type ResponseMessage struct {
	Role      string     `json:"role"`
	Content   *string    `json:"content"`
	ToolCalls []ToolCall `json:"tool_calls,omitempty"`
}

// Usage reports token counts in OpenAI format.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// ChatCompletionChunk mirrors one SSE frame in OpenAI streaming chat.completion.chunk format.
type ChatCompletionChunk struct {
	ID      string        `json:"id"`
	Object  string        `json:"object"`
	Created int64         `json:"created"`
	Model   string        `json:"model"`
	Choices []ChunkChoice `json:"choices"`
	Usage   *Usage        `json:"usage,omitempty"`
}

// ChunkChoice mirrors one choice delta inside ChatCompletionChunk.
type ChunkChoice struct {
	Index        int        `json:"index"`
	Delta        ChunkDelta `json:"delta"`
	FinishReason *string    `json:"finish_reason"`
}

// ChunkDelta carries incremental assistant role, text, or tool_call fragments.
type ChunkDelta struct {
	Role      string          `json:"role,omitempty"`
	Content   *string         `json:"content,omitempty"`
	ToolCalls []ChunkToolCall `json:"tool_calls,omitempty"`
}

// ChunkToolCall mirrors one incremental tool call delta in streaming mode.
type ChunkToolCall struct {
	Index    int               `json:"index"`
	ID       string            `json:"id,omitempty"`
	Type     string            `json:"type,omitempty"`
	Function ChunkFunctionCall `json:"function"`
}

// ChunkFunctionCall carries partial function name or argument fragments in streaming mode.
type ChunkFunctionCall struct {
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
}

// ModelObject mirrors one item in OpenAI GET /v1/models.
type ModelObject struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created"`
	OwnedBy string `json:"owned_by"`
}

// ModelListResponse mirrors OpenAI GET /v1/models.
type ModelListResponse struct {
	Object string        `json:"object"`
	Data   []ModelObject `json:"data"`
}

// ErrorEnvelope mirrors the OpenAI API JSON error format.
type ErrorEnvelope struct {
	Error APIError `json:"error"`
}

// APIError is the structured error object inside ErrorEnvelope.
type APIError struct {
	Message string  `json:"message"`
	Type    string  `json:"type"`
	Param   *string `json:"param"`
	Code    *string `json:"code"`
}

// ResponsePlan describes the logical assistant turn resolved by a Responder before wire serialization.
// Scenario engines (M2-W2-S2) and fault injectors (M2-W2-S3) produce or wrap ResponsePlan.
type ResponsePlan struct {
	Model           string
	Content         string
	ToolCalls       []ToolCall
	FinishReason    string
	ChunkSize       int
	ChunkDelay      time.Duration
	DropAfterChunks int    // > 0: flush N SSE chunks then abort stream before finish_reason/[DONE]
	MalformedJSON   bool   // true: write syntactically invalid JSON payload / SSE frame
	InjectedFault   string // optional label recorded in metrics/OTel spans (e.g. "drop_stream")
}

// Responder turns an incoming OpenAI chat completion request into a ResponsePlan.
type Responder interface {
	Respond(ctx context.Context, req ChatCompletionRequest, headers http.Header) (ResponsePlan, error)
}

// ResponderFunc adapts a plain function to Responder.
type ResponderFunc func(ctx context.Context, req ChatCompletionRequest, headers http.Header) (ResponsePlan, error)

func (f ResponderFunc) Respond(ctx context.Context, req ChatCompletionRequest, headers http.Header) (ResponsePlan, error) {
	return f(ctx, req, headers)
}

// EchoResponder is the default zero-config Responder for skeleton smoke testing.
type EchoResponder struct {
	ChunkSize  int
	ChunkDelay time.Duration
}

func (e EchoResponder) Respond(_ context.Context, req ChatCompletionRequest, _ http.Header) (ResponsePlan, error) {
	var reply string
	if len(req.Messages) > 0 {
		last := req.Messages[len(req.Messages)-1]
		switch last.Role {
		case "tool":
			reply = "mock-tool-ack: " + last.ContentText()
		default:
			for i := len(req.Messages) - 1; i >= 0; i-- {
				if req.Messages[i].Role == "user" {
					reply = "mock: " + req.Messages[i].ContentText()
					break
				}
			}
		}
	}
	if reply == "" {
		reply = "mock: ok"
	}
	return ResponsePlan{
		Model:        req.Model,
		Content:      reply,
		FinishReason: "stop",
		ChunkSize:    e.ChunkSize,
		ChunkDelay:   e.ChunkDelay,
	}, nil
}
