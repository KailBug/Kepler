package pool

import (
	"context"
	"time"

	"github.com/KailBug/Kepler/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const otelMeterName = "kepler.sandbox.pool"

type poolMetrics struct {
	acquireTotal metric.Int64Counter
	warmTotal    metric.Int64Counter
	warmDuration metric.Float64Histogram
	reapTotal    metric.Int64Counter
	reg          metric.Registration
}

func newPoolMetrics(p *Provider, meter metric.Meter) (*poolMetrics, error) {
	if meter == nil {
		meter = telemetry.Meter(otelMeterName)
	}

	acquireTotal, err := meter.Int64Counter(
		"kepler.sandbox.pool.acquire.total",
		metric.WithDescription("Total sandbox Acquire calls handled by the Warm Pool, labeled by hit/miss outcome."),
		metric.WithUnit("{call}"),
	)
	if err != nil {
		return nil, err
	}
	warmTotal, err := meter.Int64Counter(
		"kepler.sandbox.pool.warm.total",
		metric.WithDescription("Total background replenishment attempts by outcome (ok/error)."),
		metric.WithUnit("{container}"),
	)
	if err != nil {
		return nil, err
	}
	warmDuration, err := meter.Float64Histogram(
		"kepler.sandbox.pool.warm.duration",
		metric.WithDescription("Duration of background sandbox replenishment Acquire calls."),
		metric.WithUnit("ms"),
	)
	if err != nil {
		return nil, err
	}
	reapTotal, err := meter.Int64Counter(
		"kepler.sandbox.pool.reap.total",
		metric.WithDescription("Total containers removed by Reaper, TTL rotation, or health check eviction."),
		metric.WithUnit("{container}"),
	)
	if err != nil {
		return nil, err
	}

	idleGauge, err := meter.Int64ObservableGauge(
		"kepler.sandbox.pool.idle",
		metric.WithDescription("Current number of idle pre-warmed sandbox containers per bucket."),
		metric.WithUnit("{container}"),
	)
	if err != nil {
		return nil, err
	}
	inUseGauge, err := meter.Int64ObservableGauge(
		"kepler.sandbox.pool.in_use",
		metric.WithDescription("Current number of leased in-use sandbox containers per bucket."),
		metric.WithUnit("{container}"),
	)
	if err != nil {
		return nil, err
	}
	warmingGauge, err := meter.Int64ObservableGauge(
		"kepler.sandbox.pool.warming",
		metric.WithDescription("Current number of sandbox containers warming in the background per bucket."),
		metric.WithUnit("{container}"),
	)
	if err != nil {
		return nil, err
	}
	totalGauge, err := meter.Int64ObservableGauge(
		"kepler.sandbox.pool.total",
		metric.WithDescription("Total live/transitioning sandbox containers tracked by the Warm Pool."),
		metric.WithUnit("{container}"),
	)
	if err != nil {
		return nil, err
	}
	hitRateGauge, err := meter.Float64ObservableGauge(
		"kepler.sandbox.pool.hit_rate",
		metric.WithDescription("Warm Pool Acquire hit ratio (hits / (hits + misses))."),
		metric.WithUnit("1"),
	)
	if err != nil {
		return nil, err
	}

	reg, err := meter.RegisterCallback(func(_ context.Context, obs metric.Observer) error {
		st := p.Stats()
		obs.ObserveInt64(totalGauge, int64(st.Total))
		obs.ObserveFloat64(hitRateGauge, st.HitRate)
		if len(st.Buckets) == 0 {
			obs.ObserveInt64(idleGauge, int64(st.Idle))
			obs.ObserveInt64(inUseGauge, int64(st.InUse))
			obs.ObserveInt64(warmingGauge, int64(st.Warming))
			return nil
		}
		for _, b := range st.Buckets {
			attrs := metric.WithAttributes(
				attribute.String("spec_key", b.SpecKey),
				attribute.String("runtime", b.Spec.Runtime),
			)
			obs.ObserveInt64(idleGauge, int64(b.Idle), attrs)
			obs.ObserveInt64(inUseGauge, int64(b.InUse), attrs)
			obs.ObserveInt64(warmingGauge, int64(b.Warming), attrs)
		}
		return nil
	}, idleGauge, inUseGauge, warmingGauge, totalGauge, hitRateGauge)
	if err != nil {
		return nil, err
	}

	return &poolMetrics{
		acquireTotal: acquireTotal,
		warmTotal:    warmTotal,
		warmDuration: warmDuration,
		reapTotal:    reapTotal,
		reg:          reg,
	}, nil
}

func (m *poolMetrics) recordAcquire(outcome, runtime string) {
	if m == nil {
		return
	}
	m.acquireTotal.Add(context.Background(), 1, metric.WithAttributes(
		attribute.String("outcome", outcome),
		attribute.String("runtime", runtime),
	))
}

func (m *poolMetrics) recordWarm(outcome, runtime string, duration time.Duration) {
	if m == nil {
		return
	}
	attrs := metric.WithAttributes(
		attribute.String("outcome", outcome),
		attribute.String("runtime", runtime),
	)
	m.warmTotal.Add(context.Background(), 1, attrs)
	if outcome == "ok" {
		m.warmDuration.Record(context.Background(), float64(duration)/float64(time.Millisecond),
			metric.WithAttributes(attribute.String("runtime", runtime)))
	}
}

func (m *poolMetrics) recordReap(reason string) {
	if m == nil {
		return
	}
	m.reapTotal.Add(context.Background(), 1, metric.WithAttributes(
		attribute.String("reason", reason),
	))
}

func (m *poolMetrics) unregister() {
	if m != nil && m.reg != nil {
		_ = m.reg.Unregister()
	}
}
