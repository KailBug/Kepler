package telemetry

import (
	"context"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestTraceparentRoundTripAndExport(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	mod := NewModule(Options{
		ServiceName:  "keplerd-test",
		SpanExporter: exporter,
	})
	if err := mod.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = mod.Stop(context.Background()) })

	// 1. Create root span and inject W3C traceparent
	ctx, root := Tracer("test").Start(context.Background(), "root.op")
	tp := InjectTraceparent(ctx)
	traceID := TraceIDFromTraceparent(tp)
	if tp == "" || len(traceID) != 32 {
		t.Fatalf("invalid traceparent=%q traceID=%q", tp, traceID)
	}

	// 2. Simulate cross-process hop: extract traceparent into a fresh context and start child span
	childCtx := ExtractTraceparent(context.Background(), tp)
	_, child := Tracer("test").Start(childCtx, "child.op")
	child.End()
	root.End()

	if err := mod.tp.ForceFlush(context.Background()); err != nil {
		t.Fatalf("ForceFlush: %v", err)
	}
	spans := exporter.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("expected 2 spans, got %d", len(spans))
	}
	if spans[0].SpanContext.TraceID().String() != traceID || spans[1].SpanContext.TraceID().String() != traceID {
		t.Fatalf("child and root must share traceID %s: got %s and %s",
			traceID, spans[0].SpanContext.TraceID(), spans[1].SpanContext.TraceID())
	}
	// Verify child's parent is root span
	if spans[0].Parent.SpanID() != root.SpanContext().SpanID() {
		t.Fatalf("child parent = %s, want root %s", spans[0].Parent.SpanID(), root.SpanContext().SpanID())
	}
	_ = sdktrace.AlwaysSample()
}

func TestMeterProviderManualReaderExport(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mod := NewModule(Options{
		ServiceName:  "keplerd-metric-test",
		MetricReader: reader,
	})
	if err := mod.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = mod.Stop(context.Background()) })

	counter, err := Meter("kepler.test").Int64Counter("kepler.test.ops", metric.WithUnit("{op}"))
	if err != nil {
		t.Fatalf("Int64Counter: %v", err)
	}
	counter.Add(context.Background(), 3)

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	found := false
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "kepler.test.ops" {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("expected kepler.test.ops metric in collected ResourceMetrics: %+v", rm)
	}
}

func TestOTLPExportToJaeger(t *testing.T) {
	otlp := os.Getenv("KEPLER_TEST_OTLP_ENDPOINT")
	if otlp == "" {
		t.Skip("set KEPLER_TEST_OTLP_ENDPOINT (e.g. http://127.0.0.1:4318) to test live Jaeger export")
	}
	jaegerUI := os.Getenv("KEPLER_TEST_JAEGER_UI")
	if jaegerUI == "" {
		jaegerUI = "http://127.0.0.1:16686"
	}

	mod := NewModule(Options{ServiceName: "keplerd-jaeger-smoke", OTLPEndpoint: otlp})
	if err := mod.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = mod.Stop(context.Background()) }()

	ctx, root := Tracer("kepler.smoke").Start(context.Background(), "kepler.smoke.root")
	tp := InjectTraceparent(ctx)
	traceID := TraceIDFromTraceparent(tp)
	_, child := Tracer("kepler.smoke").Start(ExtractTraceparent(context.Background(), tp), "kepler.smoke.child")
	child.End()
	root.End()

	if err := mod.tp.ForceFlush(context.Background()); err != nil {
		t.Fatalf("ForceFlush: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(jaegerUI + "/api/traces/" + traceID)
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK && strings.Contains(string(body), "kepler.smoke.child") {
				return
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("trace %s did not appear in Jaeger at %s", traceID, jaegerUI)
}
