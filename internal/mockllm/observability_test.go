package mockllm_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/KailBug/Kepler/internal/mockllm"
	"github.com/KailBug/Kepler/internal/telemetry"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestMockLLMTelemetryTracePropagationAndMetrics(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tel := telemetry.NewModule(telemetry.Options{
		ServiceName:  "kepler-mockllm-test",
		SpanExporter: exporter,
	})
	ctx := context.Background()
	if err := tel.Start(ctx); err != nil {
		t.Fatalf("tel.Start: %v", err)
	}
	t.Cleanup(func() { _ = tel.Stop(ctx) })

	fault := mockllm.NewFaultInjector(mockllm.EchoResponder{ChunkSize: 4}, mockllm.FaultConfig{Seed: 42})
	srv := mockllm.NewServer(mockllm.Options{Responder: fault})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	parentTraceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	parentSpanID := "00f067aa0ba902b7"
	traceparent := "00-" + parentTraceID + "-" + parentSpanID + "-01"

	// 1. Streaming request with W3C traceparent
	resp, _ := doRawPost(t, ts.URL+"/v1/chat/completions", map[string]string{
		"traceparent": traceparent,
	}, map[string]any{
		"model":    "mock-gpt-4o",
		"stream":   true,
		"messages": []map[string]any{{"role": "user", "content": "trace me"}},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stream status=%d", resp.StatusCode)
	}

	// 2. Injected 429 fault with same traceparent
	resp, _ = doRawPost(t, ts.URL+"/v1/chat/completions", map[string]string{
		"traceparent":       traceparent,
		mockllm.HeaderFault: mockllm.Fault429,
	}, map[string]any{
		"model":    "mock-gpt-4o",
		"messages": []map[string]any{{"role": "user", "content": "limit me"}},
	})
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("429 status=%d", resp.StatusCode)
	}

	// Flush telemetry exporter before Stop (InMemoryExporter resets on Shutdown).
	if tp, ok := otel.GetTracerProvider().(*sdktrace.TracerProvider); ok {
		if err := tp.ForceFlush(ctx); err != nil {
			t.Fatalf("ForceFlush: %v", err)
		}
	}
	spans := exporter.GetSpans()
	if len(spans) < 2 {
		t.Fatalf("expected >= 2 recorded spans, got %d", len(spans))
	}
	for _, sp := range spans {
		if sp.SpanContext.TraceID().String() != parentTraceID {
			t.Fatalf("span %q trace_id = %s, want %s", sp.Name, sp.SpanContext.TraceID(), parentTraceID)
		}
	}

	// 3. Verify GET /metrics returns Prometheus text counters for both requests, chunks, and 429 fault.
	mResp, err := http.Get(ts.URL + "/metrics")
	if err != nil || mResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics: resp=%v err=%v", mResp, err)
	}
	rawMetrics, _ := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	text := string(rawMetrics)

	for _, needle := range []string{
		`kepler_mockllm_requests_total{model="mock-gpt-4o",stream="true",status="200"} 1`,
		`kepler_mockllm_requests_total{model="mock-gpt-4o",stream="false",status="429"} 1`,
		`kepler_mockllm_faults_total{fault="429"} 1`,
		`kepler_mockllm_stream_chunks_total `,
		`kepler_mockllm_request_duration_ms_count 2`,
	} {
		if !strings.Contains(text, needle) {
			t.Fatalf("GET /metrics missing %q in:\n%s", needle, text)
		}
	}
}
