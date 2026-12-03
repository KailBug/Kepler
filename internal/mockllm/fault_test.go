package mockllm_test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/mockllm"
)

func doRawPost(t *testing.T, url string, headers map[string]string, body any) (*http.Response, string) {
	t.Helper()
	raw, _ := json.Marshal(body)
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
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, string(b)
}

func TestFaultHeaderOverridesAllModes(t *testing.T) {
	scenarios, err := mockllm.LoadScenarioFile(filepath.Join("..", "..", "deploy", "mockllm", "two-step-tools.yaml"))
	if err != nil {
		t.Fatalf("LoadScenarioFile: %v", err)
	}
	eng, err := mockllm.NewScenarioEngine(mockllm.ScenarioEngineOptions{Scenarios: scenarios})
	if err != nil {
		t.Fatalf("NewScenarioEngine: %v", err)
	}
	// Server-level Rate429=1.0 is set to verify X-Mock-Fault: none can bypass it cleanly.
	fault := mockllm.NewFaultInjector(eng, mockllm.FaultConfig{
		Seed:       7,
		Rate429:    1.0,
		RetryAfter: "5",
	})
	srv := mockllm.NewServer(mockllm.Options{Responder: fault, DefaultChunkSize: 4})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	baseBody := map[string]any{
		"model":    "mock-two-step-tools",
		"messages": []map[string]any{{"role": "user", "content": "run"}},
	}

	// 1. Default config injects 429 + Retry-After=5
	resp, body := doRawPost(t, ts.URL+"/v1/chat/completions", nil, baseBody)
	if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") != "5" || !strings.Contains(body, "rate_limit_exceeded") {
		t.Fatalf("expected default 429 Retry-After=5, got status=%d retry=%q body=%s", resp.StatusCode, resp.Header.Get("Retry-After"), body)
	}

	// 2. X-Mock-Fault: none bypasses server-level 429
	resp, body = doRawPost(t, ts.URL+"/v1/chat/completions", map[string]string{
		mockllm.HeaderFault: mockllm.FaultNone,
	}, baseBody)
	if resp.StatusCode != http.StatusOK || !strings.Contains(body, "python_exec") {
		t.Fatalf("X-Mock-Fault: none should succeed, got status=%d body=%s", resp.StatusCode, body)
	}

	// 3. Header override 429 + custom Retry-After + X-Mock-Delay
	start := time.Now()
	resp, _ = doRawPost(t, ts.URL+"/v1/chat/completions", map[string]string{
		mockllm.HeaderFault:      mockllm.Fault429,
		mockllm.HeaderRetryAfter: "3",
		mockllm.HeaderDelay:      "60ms",
	}, baseBody)
	if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") != "3" || time.Since(start) < 50*time.Millisecond {
		t.Fatalf("expected delayed 429 Retry-After=3, got status=%d retry=%q elapsed=%v", resp.StatusCode, resp.Header.Get("Retry-After"), time.Since(start))
	}

	// 4. Header override 5xx (500 / 503)
	resp, body = doRawPost(t, ts.URL+"/v1/chat/completions", map[string]string{
		mockllm.HeaderFault: mockllm.Fault500,
	}, baseBody)
	if resp.StatusCode != http.StatusInternalServerError || !strings.Contains(body, "server_error") {
		t.Fatalf("expected 500 server_error, got status=%d body=%s", resp.StatusCode, body)
	}

	// 5. Mid-stream disconnect: flushes N chunks then closes WITHOUT finish_reason or [DONE]
	streamBody := map[string]any{
		"model":    "mock-gpt-4o",
		"stream":   true,
		"messages": []map[string]any{{"role": "user", "content": "abcdefghijklmnopqrstuvwxyz"}},
	}
	resp, rawStream := doRawPost(t, ts.URL+"/v1/chat/completions", map[string]string{
		mockllm.HeaderFault:     mockllm.FaultDropStream,
		mockllm.HeaderDropAfter: "2",
	}, streamBody)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("drop_stream expected HTTP 200 SSE start, got %d", resp.StatusCode)
	}
	dataLines := 0
	scanner := bufio.NewScanner(strings.NewReader(rawStream))
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			dataLines++
			if strings.Contains(line, "[DONE]") {
				t.Fatalf("drop_stream must NOT emit [DONE], got:\n%s", rawStream)
			}
		}
	}
	if dataLines != 2 {
		t.Fatalf("drop_stream expected exactly 2 SSE chunks before disconnect, got %d:\n%s", dataLines, rawStream)
	}

	// 6. Malformed JSON (non-streaming AND streaming)
	resp, badJSON := doRawPost(t, ts.URL+"/v1/chat/completions", map[string]string{
		mockllm.HeaderFault: mockllm.FaultMalformedJSON,
	}, baseBody)
	if resp.StatusCode != http.StatusOK || json.Valid([]byte(badJSON)) {
		t.Fatalf("malformed_json non-stream expected invalid JSON, got status=%d body=%q", resp.StatusCode, badJSON)
	}

	resp, badSSE := doRawPost(t, ts.URL+"/v1/chat/completions", map[string]string{
		mockllm.HeaderFault: mockllm.FaultMalformedJSON,
	}, streamBody)
	if resp.StatusCode != http.StatusOK || !strings.Contains(badSSE, "corrupt") {
		t.Fatalf("malformed_json stream expected corrupt SSE frame, got status=%d body=%q", resp.StatusCode, badSSE)
	}

	// 7. Truncated tool_calls arguments: outer JSON valid, tool arguments invalid JSON!
	resp, truncBody := doRawPost(t, ts.URL+"/v1/chat/completions", map[string]string{
		mockllm.HeaderFault: mockllm.FaultTruncateToolArgs,
	}, baseBody)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("truncate_tool_args status=%d body=%s", resp.StatusCode, truncBody)
	}
	var parsed mockllm.ChatCompletionResponse
	if err := json.Unmarshal([]byte(truncBody), &parsed); err != nil {
		t.Fatalf("outer response should remain valid JSON: %v", err)
	}
	if len(parsed.Choices) != 1 || len(parsed.Choices[0].Message.ToolCalls) != 1 {
		t.Fatalf("expected 1 tool call, got %+v", parsed)
	}
	args := parsed.Choices[0].Message.ToolCalls[0].Function.Arguments
	if json.Valid([]byte(args)) {
		t.Fatalf("expected truncated invalid JSON tool arguments, got valid JSON %q", args)
	}
}

func TestFaultStepTargetingAndRetryBudget(t *testing.T) {
	fault := mockllm.NewFaultInjector(mockllm.EchoResponder{}, mockllm.FaultConfig{
		Seed: 100,
		StepRules: []mockllm.StepFaultRule{
			{Step: 0, Fault: mockllm.Fault429, Times: 2, RetryAfter: "1"},
			{Step: 1, Fault: mockllm.Fault503, Times: 1},
		},
	})
	srv := mockllm.NewServer(mockllm.Options{Responder: fault})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	step0Body := map[string]any{
		"model":    "mock-gpt-4o",
		"messages": []map[string]any{{"role": "user", "content": "hi"}},
	}
	hdrs := map[string]string{mockllm.HeaderFaultKey: "sess-retry-1"}

	// Step 0 fails twice with 429, then succeeds on 3rd attempt!
	r1, _ := doRawPost(t, ts.URL+"/v1/chat/completions", hdrs, step0Body)
	r2, _ := doRawPost(t, ts.URL+"/v1/chat/completions", hdrs, step0Body)
	r3, _ := doRawPost(t, ts.URL+"/v1/chat/completions", hdrs, step0Body)
	if r1.StatusCode != http.StatusTooManyRequests || r2.StatusCode != http.StatusTooManyRequests || r3.StatusCode != http.StatusOK {
		t.Fatalf("step 0 expected [429, 429, 200], got [%d, %d, %d]", r1.StatusCode, r2.StatusCode, r3.StatusCode)
	}

	// Step 1 fails once with 503, then succeeds on 2nd attempt!
	step1Body := map[string]any{
		"model": "mock-gpt-4o",
		"messages": []map[string]any{
			{"role": "user", "content": "hi"},
			{"role": "assistant", "content": "step0"},
			{"role": "tool", "tool_call_id": "c1", "content": "ok"},
		},
	}
	s1a, _ := doRawPost(t, ts.URL+"/v1/chat/completions", hdrs, step1Body)
	s1b, _ := doRawPost(t, ts.URL+"/v1/chat/completions", hdrs, step1Body)
	if s1a.StatusCode != http.StatusServiceUnavailable || s1b.StatusCode != http.StatusOK {
		t.Fatalf("step 1 expected [503, 200], got [%d, %d]", s1a.StatusCode, s1b.StatusCode)
	}
}

func TestFaultProbabilisticSeedDeterminism(t *testing.T) {
	runSequence := func(seed int64) []int {
		fault := mockllm.NewFaultInjector(mockllm.EchoResponder{}, mockllm.FaultConfig{
			Seed:    seed,
			Rate429: 0.35,
			Rate5xx: 0.25,
		})
		srv := mockllm.NewServer(mockllm.Options{Responder: fault})
		ts := httptest.NewServer(srv.Handler())
		defer ts.Close()

		body := map[string]any{
			"model":    "mock-gpt-4o",
			"messages": []map[string]any{{"role": "user", "content": "roll"}},
		}
		codes := make([]int, 20)
		for i := range codes {
			resp, _ := doRawPost(t, ts.URL+"/v1/chat/completions", nil, body)
			codes[i] = resp.StatusCode
		}
		return codes
	}

	seqA := runSequence(2026)
	seqB := runSequence(2026)
	for i := range seqA {
		if seqA[i] != seqB[i] {
			t.Fatalf("same seed produced non-deterministic sequence at [%d]: %v vs %v", i, seqA, seqB)
		}
	}
	has429, has5xx, has200 := false, false, false
	for _, c := range seqA {
		switch c {
		case http.StatusTooManyRequests:
			has429 = true
		case http.StatusServiceUnavailable:
			has5xx = true
		case http.StatusOK:
			has200 = true
		}
	}
	if !has429 || !has5xx || !has200 {
		t.Fatalf("expected mix of 200/429/503 across 20 seeded rolls, got %v", seqA)
	}
}
