package mockllm_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/mockllm"
)

func TestModelsAndHealthEndpoints(t *testing.T) {
	srv := mockllm.NewServer(mockllm.Options{
		Models: []string{"mock-gpt-4o", "mock-custom"},
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. /healthz
	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz: resp=%v err=%v", resp, err)
	}
	if resp.Header.Get("X-Request-Id") == "" {
		t.Fatal("expected X-Request-Id header")
	}
	resp.Body.Close()

	// 2. GET /v1/models
	resp, err = http.Get(ts.URL + "/v1/models")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/models: resp=%v err=%v", resp, err)
	}
	var list mockllm.ModelListResponse
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
		t.Fatalf("decode models: %v", err)
	}
	resp.Body.Close()
	if list.Object != "list" || len(list.Data) != 2 || list.Data[0].ID != "mock-gpt-4o" || list.Data[1].ID != "mock-custom" {
		t.Fatalf("unexpected models list: %+v", list)
	}

	// 3. GET /v1/models/{id} hit and 404 miss
	resp, err = http.Get(ts.URL + "/v1/models/mock-custom")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/models/mock-custom: resp=%v err=%v", resp, err)
	}
	var one mockllm.ModelObject
	_ = json.NewDecoder(resp.Body).Decode(&one)
	resp.Body.Close()
	if one.ID != "mock-custom" || one.Object != "model" {
		t.Fatalf("unexpected model object: %+v", one)
	}

	resp, err = http.Get(ts.URL + "/v1/models/no-such-model")
	if err != nil || resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET unknown model expected 404, got resp=%v err=%v", resp, err)
	}
	var errEnv mockllm.ErrorEnvelope
	_ = json.NewDecoder(resp.Body).Decode(&errEnv)
	resp.Body.Close()
	if errEnv.Error.Code == nil || *errEnv.Error.Code != "model_not_found" {
		t.Fatalf("unexpected 404 error envelope: %+v", errEnv)
	}
}

func TestChatCompletionsNonStreamingAndMultipartContent(t *testing.T) {
	srv := mockllm.NewServer(mockllm.Options{
		APIKey: "sk-mock-secret",
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Missing API key -> 401
	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", bytes.NewBufferString(`{"model":"mock-gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without auth, got resp=%v err=%v", resp, err)
	}
	resp.Body.Close()

	// 2. Valid key + OpenAI multipart array content -> 200
	reqBody := `{
		"model": "mock-gpt-4o",
		"messages": [
			{"role": "system", "content": "You are helpful."},
			{"role": "user", "content": [{"type": "text", "text": "Hello, "}, {"type": "text", "text": "Kepler"}]}
		]
	}`
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/chat/completions", bytes.NewBufferString(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer sk-mock-secret")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/chat/completions: resp=%v err=%v", resp, err)
	}
	var out mockllm.ChatCompletionResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode completion: %v", err)
	}
	resp.Body.Close()

	if out.Object != "chat.completion" || !strings.HasPrefix(out.ID, "chatcmpl-") || out.Model != "mock-gpt-4o" {
		t.Fatalf("unexpected completion header: %+v", out)
	}
	if len(out.Choices) != 1 || out.Choices[0].FinishReason != "stop" || out.Choices[0].Message.Content == nil || *out.Choices[0].Message.Content != "mock: Hello, Kepler" {
		t.Fatalf("unexpected completion choice: %+v", out.Choices)
	}
	if out.Usage == nil || out.Usage.TotalTokens != out.Usage.PromptTokens+out.Usage.CompletionTokens {
		t.Fatalf("unexpected usage: %+v", out.Usage)
	}

	// 3. Invalid request (empty messages) -> 400
	badReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/chat/completions", bytes.NewBufferString(`{"model":"mock-gpt-4o","messages":[]}`))
	badReq.Header.Set("Content-Type", "application/json")
	badReq.Header.Set("Authorization", "Bearer sk-mock-secret")
	resp, err = http.DefaultClient.Do(badReq)
	if err != nil || resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty messages, got resp=%v err=%v", resp, err)
	}
	resp.Body.Close()
}

func TestChatCompletionsStreamingTextAndToolCalls(t *testing.T) {
	srv := mockllm.NewServer(mockllm.Options{
		DefaultChunkSize: 4,
		Responder: mockllm.ResponderFunc(func(_ context.Context, req mockllm.ChatCompletionRequest, _ http.Header) (mockllm.ResponsePlan, error) {
			last := req.Messages[len(req.Messages)-1]
			if last.Role == "user" && last.ContentText() == "call-tool" {
				return mockllm.ResponsePlan{
					ToolCalls: []mockllm.ToolCall{{
						ID:   "call_abc123",
						Type: "function",
						Function: mockllm.FunctionCall{
							Name:      "python_exec",
							Arguments: `{"code":"print(2+3)"}`,
						},
					}},
				}, nil
			}
			return mockllm.ResponsePlan{
				Content: "Hello world — streaming UTF-8 chunks! café 🚀",
			}, nil
		}),
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Streaming UTF-8 text + stream_options.include_usage
	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", bytes.NewBufferString(`{
		"model": "mock-deepseek",
		"stream": true,
		"stream_options": {"include_usage": true},
		"messages": [{"role": "user", "content": "hello"}]
	}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("streaming text POST: resp=%v err=%v", resp, err)
	}
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("unexpected content-type: %q", resp.Header.Get("Content-Type"))
	}

	var (
		textBuf      strings.Builder
		gotDone      bool
		finishReason string
		gotUsage     bool
		chunkCount   int
	)
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		data := strings.TrimPrefix(line, "data: ")
		if data == "[DONE]" {
			gotDone = true
			break
		}
		var chunk mockllm.ChatCompletionChunk
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			t.Fatalf("unmarshal SSE chunk %q: %v", data, err)
		}
		chunkCount++
		if chunk.Object != "chat.completion.chunk" {
			t.Fatalf("unexpected chunk object: %+v", chunk)
		}
		if chunk.Usage != nil && chunk.Usage.TotalTokens > 0 {
			gotUsage = true
		}
		if len(chunk.Choices) > 0 {
			if chunk.Choices[0].Delta.Content != nil {
				textBuf.WriteString(*chunk.Choices[0].Delta.Content)
			}
			if chunk.Choices[0].FinishReason != nil {
				finishReason = *chunk.Choices[0].FinishReason
			}
		}
	}
	resp.Body.Close()

	if !gotDone || finishReason != "stop" || !gotUsage || chunkCount < 4 {
		t.Fatalf("unexpected stream summary: done=%v finish=%q usage=%v chunks=%d", gotDone, finishReason, gotUsage, chunkCount)
	}
	if textBuf.String() != "Hello world — streaming UTF-8 chunks! café 🚀" {
		t.Fatalf("reassembled UTF-8 text = %q", textBuf.String())
	}

	// 2. Streaming fragmented tool_calls
	resp, err = http.Post(ts.URL+"/chat/completions", "application/json", bytes.NewBufferString(`{
		"model": "mock-deepseek",
		"stream": true,
		"messages": [{"role": "user", "content": "call-tool"}]
	}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("streaming tool POST: resp=%v err=%v", resp, err)
	}
	var (
		tcID   string
		tcName string
		tcArgs strings.Builder
		tcDone bool
		tcFin  string
	)
	scanner = bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		data := strings.TrimPrefix(line, "data: ")
		if data == "[DONE]" {
			tcDone = true
			break
		}
		var chunk mockllm.ChatCompletionChunk
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			t.Fatalf("unmarshal tool chunk: %v", err)
		}
		if len(chunk.Choices) == 0 {
			continue
		}
		for _, tc := range chunk.Choices[0].Delta.ToolCalls {
			if tc.ID != "" {
				tcID = tc.ID
			}
			if tc.Function.Name != "" {
				tcName += tc.Function.Name
			}
			if tc.Function.Arguments != "" {
				tcArgs.WriteString(tc.Function.Arguments)
			}
		}
		if chunk.Choices[0].FinishReason != nil {
			tcFin = *chunk.Choices[0].FinishReason
		}
	}
	resp.Body.Close()

	if !tcDone || tcFin != "tool_calls" || tcID != "call_abc123" || tcName != "python_exec" || tcArgs.String() != `{"code":"print(2+3)"}` {
		t.Fatalf("unexpected reassembled tool call: done=%v fin=%q id=%q name=%q args=%q", tcDone, tcFin, tcID, tcName, tcArgs.String())
	}
}

func TestHTTPErrorAndStreamCancellation(t *testing.T) {
	srv := mockllm.NewServer(mockllm.Options{
		Responder: mockllm.ResponderFunc(func(_ context.Context, req mockllm.ChatCompletionRequest, _ http.Header) (mockllm.ResponsePlan, error) {
			if req.Model == "rate-limited" {
				return mockllm.ResponsePlan{}, &mockllm.HTTPError{
					Status:  http.StatusTooManyRequests,
					Type:    "rate_limit_error",
					Code:    "rate_limit_exceeded",
					Message: "too many requests",
					Headers: map[string]string{"Retry-After": "2"},
				}
			}
			return mockllm.ResponsePlan{
				Content:    strings.Repeat("x", 100),
				ChunkSize:  1,
				ChunkDelay: 50 * time.Millisecond,
			}, nil
		}),
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Custom 429 HTTPError preserves Retry-After header and OpenAI error envelope
	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", bytes.NewBufferString(`{"model":"rate-limited","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil || resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") != "2" {
		t.Fatalf("expected 429 with Retry-After=2, got resp=%v err=%v", resp, err)
	}
	resp.Body.Close()

	// 2. Client context cancellation stops slow stream promptly
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/chat/completions", bytes.NewBufferString(`{"model":"mock-gpt-4o","stream":true,"messages":[{"role":"user","content":"slow"}]}`))
	req.Header.Set("Content-Type", "application/json")
	start := time.Now()
	resp, err = http.DefaultClient.Do(req)
	if err == nil {
		buf := make([]byte, 256)
		for {
			if _, readErr := resp.Body.Read(buf); readErr != nil {
				break
			}
		}
		resp.Body.Close()
	}
	if time.Since(start) > 1*time.Second {
		t.Fatalf("cancelled stream took too long: %v", time.Since(start))
	}
}
