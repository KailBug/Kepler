package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const defaultServiceName = "keplerd"

// Options configures OpenTelemetry tracing for keplerd.
type Options struct {
	ServiceName  string
	OTLPEndpoint string // e.g. "http://127.0.0.1:4318"; empty disables network export while keeping trace_id generation
	SpanExporter sdktrace.SpanExporter
	Logger       *slog.Logger
}

// Module manages the global OpenTelemetry TracerProvider lifecycle (implements module.Module).
type Module struct {
	opts   Options
	logger *slog.Logger
	tp     *sdktrace.TracerProvider
}

func NewModule(opts Options) *Module {
	if opts.ServiceName == "" {
		opts.ServiceName = defaultServiceName
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Module{opts: opts, logger: logger}
}

func (m *Module) Name() string { return "telemetry" }

func (m *Module) Start(ctx context.Context) error {
	res, err := resource.Merge(
		resource.Default(),
		resource.NewSchemaless(
			attribute.String("service.name", m.opts.ServiceName),
		),
	)
	if err != nil {
		return fmt.Errorf("create otel resource: %w", err)
	}

	tpOpts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	}

	exporter := m.opts.SpanExporter
	if exporter == nil && strings.TrimSpace(m.opts.OTLPEndpoint) != "" {
		exp, err := newOTLPHTTPExporter(ctx, m.opts.OTLPEndpoint)
		if err != nil {
			return fmt.Errorf("create otlp trace exporter: %w", err)
		}
		exporter = exp
	}
	if exporter != nil {
		tpOpts = append(tpOpts, sdktrace.WithBatcher(exporter))
	}

	m.tp = sdktrace.NewTracerProvider(tpOpts...)
	otel.SetTracerProvider(m.tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	if strings.TrimSpace(m.opts.OTLPEndpoint) != "" {
		m.logger.Info("opentelemetry tracing initialized", "service", m.opts.ServiceName, "otlp_endpoint", m.opts.OTLPEndpoint)
	} else {
		m.logger.Info("opentelemetry tracing initialized (local traceparent only, no OTLP exporter)", "service", m.opts.ServiceName)
	}
	return nil
}

func (m *Module) Stop(ctx context.Context) error {
	if m.tp == nil {
		return nil
	}
	return m.tp.Shutdown(ctx)
}

func newOTLPHTTPExporter(ctx context.Context, rawEndpoint string) (sdktrace.SpanExporter, error) {
	u, err := url.Parse(rawEndpoint)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("invalid OTLP endpoint %q", rawEndpoint)
	}
	opts := []otlptracehttp.Option{
		otlptracehttp.WithEndpoint(u.Host),
	}
	if u.Scheme == "http" {
		opts = append(opts, otlptracehttp.WithInsecure())
	}
	if u.Path != "" && u.Path != "/" {
		opts = append(opts, otlptracehttp.WithURLPath(u.Path))
	}
	return otlptracehttp.New(ctx, opts...)
}

// Tracer returns an instrumentation tracer from the global TracerProvider.
func Tracer(name string) trace.Tracer {
	return otel.Tracer(name)
}

// InjectTraceparent serializes the active SpanContext in ctx into a W3C traceparent string.
func InjectTraceparent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier.Get("traceparent")
}

// ExtractTraceparent parses a W3C traceparent string into ctx as the remote parent SpanContext.
func ExtractTraceparent(ctx context.Context, traceparent string) context.Context {
	if strings.TrimSpace(traceparent) == "" {
		return ctx
	}
	carrier := propagation.MapCarrier{"traceparent": strings.TrimSpace(traceparent)}
	return propagation.TraceContext{}.Extract(ctx, carrier)
}

// ExtractHTTPHeaders extracts W3C trace context from incoming HTTP request headers.
func ExtractHTTPHeaders(ctx context.Context, headers http.Header) context.Context {
	return propagation.TraceContext{}.Extract(ctx, propagation.HeaderCarrier(headers))
}

// TraceIDFromTraceparent extracts the 32-hex trace_id from a W3C traceparent ("00-<traceId>-<spanId>-<flags>").
func TraceIDFromTraceparent(traceparent string) string {
	parts := strings.Split(strings.TrimSpace(traceparent), "-")
	if len(parts) != 4 || len(parts[1]) != 32 {
		return ""
	}
	return parts[1]
}
