package mockllm_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/KailBug/Kepler/internal/mockllm"
)

func postCompletion(t *testing.T, url string, headers map[string]string, body any) (*http.Response, mockllm.ChatCompletionResponse) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal body: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()

	var out mockllm.ChatCompletionResponse
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatalf("decode completion: %v", err)
		}
	}
	return resp, out
}

func TestScenarioTwoStepToolCallsAndStatelessReplay(t *testing.T) {
	scenariosDir := filepath.Join("..", "..", "deploy", "mockllm")
	scenarios, err := mockllm.LoadScenariosFromPath(scenariosDir)
	if err != nil {
		t.Fatalf("LoadScenariosFromPath(%s): %v", scenariosDir, err)
	}
	eng, err := mockllm.NewScenarioEngine(mockllm.ScenarioEngineOptions{
		Scenarios: scenarios,
	})
	if err != nil {
		t.Fatalf("NewScenarioEngine: %v", err)
	}

	srv := mockllm.NewServer(mockllm.Options{Responder: eng})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Verify /v1/models advertises scenario models and /v1/scenarios lists all loaded scripts.
	scResp, err := http.Get(ts.URL + "/v1/scenarios")
	if err != nil || scResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/scenarios: resp=%v err=%v", scResp, err)
	}
	var scList struct {
		Scenarios []mockllm.ScenarioSummary `json:"scenarios"`
	}
	if err := json.NewDecoder(scResp.Body).Decode(&scList); err != nil {
		t.Fatalf("decode /v1/scenarios: %v", err)
	}
	scResp.Body.Close()
	if len(scList.Scenarios) < 3 {
		t.Fatalf("expected >= 3 loaded scenarios, got %+v", scList.Scenarios)
	}

	// Step 0: user prompt -> 1st tool call (python_exec), selected via X-Mock-Scenario header.
	step0Msgs := []map[string]any{
		{"role": "system", "content": "You are the Kepler assistant."},
		{"role": "user", "content": "Help me compute and charge"},
	}
	resp, c0 := postCompletion(t, ts.URL+"/v1/chat/completions", map[string]string{
		mockllm.HeaderScenario: "two-step-tools",
	}, map[string]any{
		"model":    "mock-gpt-4o",
		"messages": step0Msgs,
	})
	if resp.StatusCode != http.StatusOK || len(c0.Choices) != 1 || c0.Choices[0].FinishReason != "tool_calls" {
		t.Fatalf("step 0 unexpected: status=%d out=%+v", resp.StatusCode, c0)
	}
	if len(c0.Choices[0].Message.ToolCalls) != 1 || c0.Choices[0].Message.ToolCalls[0].Function.Name != "python_exec" {
		t.Fatalf("step 0 expected python_exec tool call, got %+v", c0.Choices[0].Message.ToolCalls)
	}
	tc1 := c0.Choices[0].Message.ToolCalls[0]

	// Stateless replay check: repeating step 0 via model name MUST return identical tool call.
	_, c0Replay := postCompletion(t, ts.URL+"/v1/chat/completions", nil, map[string]any{
		"model":    "mock-two-step-tools",
		"messages": step0Msgs,
	})
	if len(c0Replay.Choices[0].Message.ToolCalls) != 1 || c0Replay.Choices[0].Message.ToolCalls[0] != tc1 {
		t.Fatalf("step 0 replay mismatch: got %+v, want %+v", c0Replay.Choices[0].Message.ToolCalls, tc1)
	}

	// Step 1: after 1st tool result -> 2nd tool call (http_proxy), selected via scenario:<name> prefix.
	step1Msgs := append(append([]map[string]any(nil), step0Msgs...),
		map[string]any{"role": "assistant", "content": "", "tool_calls": []mockllm.ToolCall{tc1}},
		map[string]any{"role": "tool", "tool_call_id": tc1.ID, "content": "5"},
	)
	resp, c1 := postCompletion(t, ts.URL+"/v1/chat/completions", nil, map[string]any{
		"model":    "scenario:two-step-tools",
		"messages": step1Msgs,
	})
	if resp.StatusCode != http.StatusOK || c1.Choices[0].FinishReason != "tool_calls" {
		t.Fatalf("step 1 unexpected: status=%d out=%+v", resp.StatusCode, c1)
	}
	if len(c1.Choices[0].Message.ToolCalls) != 1 || c1.Choices[0].Message.ToolCalls[0].Function.Name != "http_proxy" {
		t.Fatalf("step 1 expected http_proxy tool call, got %+v", c1.Choices[0].Message.ToolCalls)
	}
	tc2 := c1.Choices[0].Message.ToolCalls[0]
	var tc2Args map[string]any
	if err := json.Unmarshal([]byte(tc2.Function.Arguments), &tc2Args); err != nil || tc2Args["target"] != "demo" {
		t.Fatalf("step 1 structured YAML arguments did not normalize to JSON: %q (err=%v)", tc2.Function.Arguments, err)
	}

	// Step 2: after 2nd tool result -> final text answer referencing both tool outputs!
	step2Msgs := append(append([]map[string]any(nil), step1Msgs...),
		map[string]any{"role": "assistant", "content": "", "tool_calls": []mockllm.ToolCall{tc2}},
		map[string]any{"role": "tool", "tool_call_id": tc2.ID, "content": `{"ok":true}`},
	)
	resp, c2 := postCompletion(t, ts.URL+"/v1/chat/completions", nil, map[string]any{
		"model":    "mock-two-step-tools",
		"messages": step2Msgs,
	})
	if resp.StatusCode != http.StatusOK || c2.Choices[0].FinishReason != "stop" || len(c2.Choices[0].Message.ToolCalls) != 0 {
		t.Fatalf("step 2 unexpected: status=%d out=%+v", resp.StatusCode, c2)
	}
	wantFinal := `All done! result=5, proxy={"ok":true}.`
	if c2.Choices[0].Message.Content == nil || *c2.Choices[0].Message.Content != wantFinal {
		t.Fatalf("step 2 final content = %v, want %q", c2.Choices[0].Message.Content, wantFinal)
	}

	// Unknown X-Mock-Scenario header must fail fast with 400.
	resp, _ = postCompletion(t, ts.URL+"/v1/chat/completions", map[string]string{
		mockllm.HeaderScenario: "non-existent-script",
	}, map[string]any{
		"model":    "mock-gpt-4o",
		"messages": step0Msgs,
	})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown X-Mock-Scenario, got %d", resp.StatusCode)
	}
}

func TestScenarioMultiTurnSessionScopeAndJSONBundle(t *testing.T) {
	jsonBundle := `{
		"scenarios": [
			{
				"name": "chat-session",
				"model": "mock-chat-session",
				"scope": "session",
				"on_exhausted": "error",
				"steps": [
					{"content": "turn1:{{last_user}}"},
					{"content": "turn2:{{last_user}}"}
				]
			},
			{
				"name": "auto-id-tools",
				"steps": [
					{"tool_calls": [{"name": "ping", "arguments": "{\"n\":1}"}]},
					{"content": "pong:{{last_tool}}"}
				]
			}
		]
	}`
	scenarios, err := mockllm.ParseScenarios([]byte(jsonBundle))
	if err != nil {
		t.Fatalf("ParseScenarios(json): %v", err)
	}
	eng, err := mockllm.NewScenarioEngine(mockllm.ScenarioEngineOptions{Scenarios: scenarios})
	if err != nil {
		t.Fatalf("NewScenarioEngine: %v", err)
	}

	// Turn 1
	p1, err := eng.Respond(context.Background(), mockllm.ChatCompletionRequest{
		Model:    "mock-chat-session",
		Messages: []mockllm.Message{{Role: "user", Content: json.RawMessage(`"hello"`)}},
	}, nil)
	if err != nil || p1.Content != "turn1:hello" {
		t.Fatalf("turn 1: plan=%+v err=%v", p1, err)
	}

	// Turn 2 (1 prior assistant message in session scope -> steps[1])
	p2, err := eng.Respond(context.Background(), mockllm.ChatCompletionRequest{
		Model: "mock-chat-session",
		Messages: []mockllm.Message{
			{Role: "user", Content: json.RawMessage(`"hello"`)},
			{Role: "assistant", Content: json.RawMessage(`"turn1:hello"`)},
			{Role: "user", Content: json.RawMessage(`"next"`)},
		},
	}, nil)
	if err != nil || p2.Content != "turn2:next" {
		t.Fatalf("turn 2: plan=%+v err=%v", p2, err)
	}

	// Turn 3 -> on_exhausted=error returns 400 HTTPError
	_, err = eng.Respond(context.Background(), mockllm.ChatCompletionRequest{
		Model: "mock-chat-session",
		Messages: []mockllm.Message{
			{Role: "user", Content: json.RawMessage(`"hello"`)},
			{Role: "assistant", Content: json.RawMessage(`"turn1:hello"`)},
			{Role: "user", Content: json.RawMessage(`"next"`)},
			{Role: "assistant", Content: json.RawMessage(`"turn2:next"`)},
			{Role: "user", Content: json.RawMessage(`"extra"`)},
		},
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "exhausted") {
		t.Fatalf("expected exhausted error, got %v", err)
	}

	// Auto-generated tool call IDs must be deterministic across replays
	h := http.Header{mockllm.HeaderScenario: []string{"auto-id-tools"}}
	req := mockllm.ChatCompletionRequest{
		Model:    "mock-gpt-4o",
		Messages: []mockllm.Message{{Role: "user", Content: json.RawMessage(`"go"`)}},
	}
	a1, err := eng.Respond(context.Background(), req, h)
	if err != nil || len(a1.ToolCalls) != 1 || a1.ToolCalls[0].ID == "" {
		t.Fatalf("auto-id step 0: %+v err=%v", a1, err)
	}
	a2, err := eng.Respond(context.Background(), req, h)
	if err != nil || a2.ToolCalls[0].ID != a1.ToolCalls[0].ID {
		t.Fatalf("auto-id replay not deterministic: %q vs %q", a1.ToolCalls[0].ID, a2.ToolCalls[0].ID)
	}
}

func TestScenarioStreamingTwoStepEndToEnd(t *testing.T) {
	scenarios, err := mockllm.LoadScenarioFile(filepath.Join("..", "..", "deploy", "mockllm", "two-step-tools.yaml"))
	if err != nil {
		t.Fatalf("LoadScenarioFile: %v", err)
	}
	eng, err := mockllm.NewScenarioEngine(mockllm.ScenarioEngineOptions{Scenarios: scenarios})
	if err != nil {
		t.Fatalf("NewScenarioEngine: %v", err)
	}
	srv := mockllm.NewServer(mockllm.Options{Responder: eng})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Stream step 0 and verify fragmented tool call + text both arrive cleanly.
	raw, _ := json.Marshal(map[string]any{
		"model":    "mock-two-step-tools",
		"stream":   true,
		"messages": []map[string]any{{"role": "user", "content": "start"}},
	})
	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", bytes.NewReader(raw))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("stream POST: resp=%v err=%v", resp, err)
	}
	defer resp.Body.Close()

	var (
		text   strings.Builder
		tcName string
		tcArgs strings.Builder
		finish string
		done   bool
	)
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		data := strings.TrimPrefix(line, "data: ")
		if data == "[DONE]" {
			done = true
			break
		}
		var chunk mockllm.ChatCompletionChunk
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			t.Fatalf("unmarshal chunk: %v", err)
		}
		if len(chunk.Choices) == 0 {
			continue
		}
		if chunk.Choices[0].Delta.Content != nil {
			text.WriteString(*chunk.Choices[0].Delta.Content)
		}
		for _, tc := range chunk.Choices[0].Delta.ToolCalls {
			tcName += tc.Function.Name
			tcArgs.WriteString(tc.Function.Arguments)
		}
		if chunk.Choices[0].FinishReason != nil {
			finish = *chunk.Choices[0].FinishReason
		}
	}
	if !done || finish != "tool_calls" || tcName != "python_exec" || !strings.Contains(tcArgs.String(), "print(2 + 3)") {
		t.Fatalf("unexpected streamed step 0: done=%v finish=%q text=%q tc=%s(%s)", done, finish, text.String(), tcName, tcArgs.String())
	}
}
