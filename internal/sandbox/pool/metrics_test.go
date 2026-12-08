package pool

import (
	"context"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/sandbox"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestPoolOTelMetricsAndWarmLatencyStats(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	fake := newFakeProvider()
	fake.acquireDelay = 8 * time.Millisecond
	spec := sandbox.DefaultSpec("runc")

	p, err := New(fake, Options{
		MinIdle:             2,
		MaxTotal:            4,
		PrewarmSpecs:        []sandbox.Spec{spec},
		WarmWorkers:         2,
		SyncRelease:         true,
		HealthCheckInterval: -1,
		ReapInterval:        -1,
		Meter:               mp.Meter("kepler.sandbox.pool.test"),
		Logger:              discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = p.Close(context.Background()) })

	waitUntil(t, 2*time.Second, func() bool {
		return p.Stats().Idle == 2 && p.Stats().Warming == 0
	}, "prewarm 2 idle containers")

	// 2 hits + 1 cold miss.
	l1, err := p.Acquire(context.Background(), spec)
	if err != nil {
		t.Fatalf("Acquire(1): %v", err)
	}
	l2, err := p.Acquire(context.Background(), spec)
	if err != nil {
		t.Fatalf("Acquire(2): %v", err)
	}
	l3, err := p.Acquire(context.Background(), spec)
	if err != nil {
		t.Fatalf("Acquire(3): %v", err)
	}

	st := p.Stats()
	if st.Hits != 2 || st.Misses != 1 {
		t.Fatalf("expected hits=2 misses=1, got %+v", st)
	}
	if st.HitRate < 0.66 || st.HitRate > 0.67 {
		t.Fatalf("HitRate = %.4f, want ~0.6667", st.HitRate)
	}
	if st.AvgWarmLatencyMs <= 0 || st.MaxWarmLatencyMs < st.AvgWarmLatencyMs || st.LastWarmLatencyMs <= 0 {
		t.Fatalf("expected positive warm latency stats, got avg=%.2f max=%.2f last=%.2f",
			st.AvgWarmLatencyMs, st.MaxWarmLatencyMs, st.LastWarmLatencyMs)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("reader.Collect: %v", err)
	}

	gotMetrics := make(map[string]metricdata.Metrics)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			gotMetrics[m.Name] = m
		}
	}

	for _, want := range []string{
		"kepler.sandbox.pool.idle",
		"kepler.sandbox.pool.in_use",
		"kepler.sandbox.pool.warming",
		"kepler.sandbox.pool.total",
		"kepler.sandbox.pool.hit_rate",
		"kepler.sandbox.pool.acquire.total",
		"kepler.sandbox.pool.warm.total",
		"kepler.sandbox.pool.warm.duration",
	} {
		if _, ok := gotMetrics[want]; !ok {
			t.Fatalf("missing OTel metric %q in %v", want, gotMetrics)
		}
	}

	hist, ok := gotMetrics["kepler.sandbox.pool.warm.duration"].Data.(metricdata.Histogram[float64])
	if !ok || len(hist.DataPoints) == 0 || hist.DataPoints[0].Count < 2 || hist.DataPoints[0].Sum <= 0 {
		t.Fatalf("unexpected warm.duration histogram: %+v", gotMetrics["kepler.sandbox.pool.warm.duration"])
	}

	hitRateGauge, ok := gotMetrics["kepler.sandbox.pool.hit_rate"].Data.(metricdata.Gauge[float64])
	if !ok || len(hitRateGauge.DataPoints) == 0 || hitRateGauge.DataPoints[0].Value < 0.66 {
		t.Fatalf("unexpected hit_rate gauge: %+v", gotMetrics["kepler.sandbox.pool.hit_rate"])
	}

	_ = p.Release(context.Background(), l1)
	_ = p.Release(context.Background(), l2)
	_ = p.Release(context.Background(), l3)
}
