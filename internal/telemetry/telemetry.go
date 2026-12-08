package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const defaultServiceName = "keplerd"

// Options configures OpenTelemetry tracing and metrics for keplerd.
type Options struct {
	ServiceName         string
	OTLPEndpoint        string // e.g. "http://127.0.0.1:4318"; empty disables network trace export while keeping trace_id generation
	OTLPMetricsEndpoint string // optional OTLP HTTP metrics endpoint (e.g. OTel Collector); empty keeps local MeterProvider only
	SpanExporter        sdktrace.SpanExporter
	MetricReader        sdkmetric.Reader
	MetricExporter      sdkmetric.Exporter
	Logger              *slog.Logger
}

// Module manages the global OpenTelemetry TracerProvider and MeterProvider lifecycle (implements module.Module).
type Module struct {
	opts   Options
	logger *slog.Logger
	tp     *sdktrace.TracerProvider
	mp     *sdkmetric.MeterProvider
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

	mpOpts := []sdkmetric.Option{
		sdkmetric.WithResource(res),
	}
	switch {
	case m.opts.MetricReader != nil:
		mpOpts = append(mpOpts, sdkmetric.WithReader(m.opts.MetricReader))
	case m.opts.MetricExporter != nil:
		mpOpts = append(mpOpts, sdkmetric.WithReader(sdkmetric.NewPeriodicReader(m.opts.MetricExporter)))
	case strings.TrimSpace(m.opts.OTLPMetricsEndpoint) != "":
		mexp, err := newOTLPMetricHTTPExporter(ctx, m.opts.OTLPMetricsEndpoint)
		if err != nil {
			_ = m.tp.Shutdown(ctx)
			return fmt.Errorf("create otlp metric exporter: %w", err)
		}
		mpOpts = append(mpOpts, sdkmetric.WithReader(sdkmetric.NewPeriodicReader(mexp)))
	}
	m.mp = sdkmetric.NewMeterProvider(mpOpts...)
	otel.SetMeterProvider(m.mp)

	if strings.TrimSpace(m.opts.OTLPEndpoint) != "" {
		m.logger.Info("opentelemetry tracing initialized", "service", m.opts.ServiceName, "otlp_endpoint", m.opts.OTLPEndpoint)
	} else {
		m.logger.Info("opentelemetry tracing initialized (local traceparent only, no OTLP exporter)", "service", m.opts.ServiceName)
	}
	return nil
}

func (m *Module) Stop(ctx context.Context) error {
	var errs []error
	if m.mp != nil {
		if err := m.mp.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if m.tp != nil {
		if err := m.tp.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func newOTLPMetricHTTPExporter(ctx context.Context, rawEndpoint string) (sdkmetric.Exporter, error) {
	u, err := url.Parse(rawEndpoint)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("invalid OTLP metrics endpoint %q", rawEndpoint)
	}
	opts := []otlpmetrichttp.Option{
		otlpmetrichttp.WithEndpoint(u.Host),
	}
	if u.Scheme == "http" {
		opts = append(opts, otlpmetrichttp.WithInsecure())
	}
	if u.Path != "" && u.Path != "/" {
		opts = append(opts, otlpmetrichttp.WithURLPath(u.Path))
	}
	return otlpmetrichttp.New(ctx, opts...)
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

// Meter returns an instrumentation meter from the global MeterProvider.
func Meter(name string) metric.Meter {
	return otel.Meter(name)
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
