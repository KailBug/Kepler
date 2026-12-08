package bench

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/sandbox"
	"github.com/KailBug/Kepler/internal/sandbox/docker"
	"github.com/KailBug/Kepler/internal/sandbox/pool"
)

type fakeProvider struct {
	acquireDelay time.Duration
	execDelay    time.Duration
	releaseDelay time.Duration
	stdout       string
	execErr      error
	acquired     atomic.Int64
	executed     atomic.Int64
	released     atomic.Int64
}

func (f *fakeProvider) Acquire(_ context.Context, spec sandbox.Spec) (sandbox.Lease, error) {
	if f.acquireDelay > 0 {
		time.Sleep(f.acquireDelay)
	}
	id := f.acquired.Add(1)
	return sandbox.Lease{
		ID:        fmt.Sprintf("fake-%d", id),
		Runtime:   spec.Runtime,
		CreatedAt: time.Now(),
	}, nil
}

func (f *fakeProvider) Exec(_ context.Context, _ sandbox.Lease, _ sandbox.ExecRequest) (sandbox.ExecResult, error) {
	if f.execDelay > 0 {
		time.Sleep(f.execDelay)
	}
	f.executed.Add(1)
	if f.execErr != nil {
		return sandbox.ExecResult{ExitCode: -1}, f.execErr
	}
	return sandbox.ExecResult{ExitCode: 0, Stdout: f.stdout, Duration: f.execDelay}, nil
}

func (f *fakeProvider) SyncWorkspace(_ context.Context, _ sandbox.Lease, _ string) error { return nil }

func (f *fakeProvider) Release(_ context.Context, _ sandbox.Lease) error {
	if f.releaseDelay > 0 {
		time.Sleep(f.releaseDelay)
	}
	f.released.Add(1)
	return nil
}

func TestSummarizeStats(t *testing.T) {
	samples := make([]time.Duration, 10)
	for i := range samples {
		samples[i] = time.Duration(i+1) * 10 * time.Millisecond
	}
	// Shuffle order to confirm Summarize sorts a copy without mutating caller slice.
	samples[0], samples[9] = samples[9], samples[0]

	stats := Summarize(samples)
	if stats.Count != 10 {
		t.Fatalf("Count = %d, want 10", stats.Count)
	}
	if stats.Min != 10*time.Millisecond || stats.Max != 100*time.Millisecond {
		t.Fatalf("Min/Max = %v/%v, want 10ms/100ms", stats.Min, stats.Max)
	}
	if stats.Mean != 55*time.Millisecond {
		t.Fatalf("Mean = %v, want 55ms", stats.Mean)
	}
	if stats.P50 != 50*time.Millisecond || stats.P95 != 100*time.Millisecond || stats.P99 != 100*time.Millisecond {
		t.Fatalf("P50/P95/P99 = %v/%v/%v, want 50ms/100ms/100ms", stats.P50, stats.P95, stats.P99)
	}
	if samples[0] != 100*time.Millisecond {
		t.Fatal("Summarize mutated caller's input slice")
	}
}

func TestRunWithFakeProvider(t *testing.T) {
	fp := &fakeProvider{
		acquireDelay: 4 * time.Millisecond,
		execDelay:    2 * time.Millisecond,
		releaseDelay: 2 * time.Millisecond,
		stdout:       "kepler-bench-ok\n",
	}

	report, err := Run(context.Background(), fp, Config{
		Label:       "cold/runc",
		Spec:        sandbox.DefaultSpec("runc"),
		Warmup:      2,
		Iterations:  6,
		Concurrency: 2,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if fp.acquired.Load() != 8 || fp.executed.Load() != 8 || fp.released.Load() != 8 {
		t.Fatalf("counts acquire/exec/release = %d/%d/%d, want 8/8/8",
			fp.acquired.Load(), fp.executed.Load(), fp.released.Load())
	}
	if report.Total.Count != 6 || report.Acquire.Count != 6 || report.Exec.Count != 6 || report.Release.Count != 6 {
		t.Fatalf("unexpected report counts: %+v", report)
	}
	if report.Total.P50 < report.AcquireExec.P50 || report.AcquireExec.P50 < report.Acquire.P50 {
		t.Fatalf("expected Total >= AcquireExec >= Acquire, got %v / %v / %v",
			report.Total.P50, report.AcquireExec.P50, report.Acquire.P50)
	}

	md := FormatMarkdownTable([]Report{report})
	if !strings.Contains(md, "| cold/runc | `runc` | 6 (2) |") {
		t.Fatalf("unexpected markdown table:\n%s", md)
	}
}

func TestRunReleasesLeaseOnExecFailure(t *testing.T) {
	fp := &fakeProvider{
		execErr: errors.New("boom"),
	}
	_, err := Run(context.Background(), fp, Config{
		Spec:       sandbox.DefaultSpec("runc"),
		Warmup:     0,
		Iterations: 1,
	})
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("expected exec error, got %v", err)
	}
	if fp.acquired.Load() != 1 || fp.released.Load() != 1 {
		t.Fatalf("lease leaked on exec error: acquired=%d released=%d", fp.acquired.Load(), fp.released.Load())
	}
}

func benchRuntimesFromEnv() []string {
	raw := strings.TrimSpace(os.Getenv("KEPLER_BENCH_RUNTIMES"))
	if raw == "" {
		return []string{"runc", "runsc"}
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if rt := strings.TrimSpace(part); rt != "" {
			out = append(out, rt)
		}
	}
	if len(out) == 0 {
		return []string{"runc", "runsc"}
	}
	return out
}

func benchIntEnv(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return v
}

// TestSandboxColdStartBaseline measures real Docker cold-start Acquire -> Exec(print) -> Release
// latency (P50/P95/P99) across runc and runsc.
//
// Example:
//
//	KEPLER_TEST_DOCKER_CMD="wsl -e docker" KEPLER_BENCH_ITERATIONS=10 go test -v -run TestSandboxColdStartBaseline ./internal/sandbox/bench
func TestSandboxColdStartBaseline(t *testing.T) {
	dockerCmd := strings.TrimSpace(os.Getenv("KEPLER_TEST_DOCKER_CMD"))
	if dockerCmd == "" {
		t.Skip("set KEPLER_TEST_DOCKER_CMD (e.g. 'wsl -e docker' or 'docker') to run real cold-start sandbox baseline")
	}

	runtimes := benchRuntimesFromEnv()
	iterations := benchIntEnv("KEPLER_BENCH_ITERATIONS", 10)
	warmup := benchIntEnv("KEPLER_BENCH_WARMUP", 1)
	concurrency := benchIntEnv("KEPLER_BENCH_CONCURRENCY", 1)
	image := strings.TrimSpace(os.Getenv("KEPLER_BENCH_IMAGE"))

	var reports []Report
	for _, rt := range runtimes {
		spec := sandbox.DefaultSpec(rt)
		if image != "" {
			spec.Image = image
		}
		provider := docker.New(docker.Options{
			CommandPrefix:  docker.ParseCommandPrefix(dockerCmd),
			DefaultRuntime: rt,
			DefaultImage:   spec.Image,
		})

		report, err := Run(context.Background(), provider, Config{
			Label:       "cold/" + rt,
			Spec:        spec,
			Warmup:      warmup,
			Iterations:  iterations,
			Concurrency: concurrency,
		})
		if err != nil {
			t.Fatalf("cold-start baseline (%s): %v", rt, err)
		}
		reports = append(reports, report)
		t.Logf("[%s] n=%d warmup=%d conc=%d | Acquire P50=%s P99=%s | Exec P50=%s P99=%s | Release P50=%s P99=%s | Acquire+Exec P50=%s P99=%s | Total P50=%s P95=%s P99=%s Mean=%s",
			report.Label, report.Iterations, report.Warmup, report.Concurrency,
			FormatDurationMs(report.Acquire.P50), FormatDurationMs(report.Acquire.P99),
			FormatDurationMs(report.Exec.P50), FormatDurationMs(report.Exec.P99),
			FormatDurationMs(report.Release.P50), FormatDurationMs(report.Release.P99),
			FormatDurationMs(report.AcquireExec.P50), FormatDurationMs(report.AcquireExec.P99),
			FormatDurationMs(report.Total.P50), FormatDurationMs(report.Total.P95), FormatDurationMs(report.Total.P99), FormatDurationMs(report.Total.Mean),
		)
	}

	t.Logf("\n%s", FormatMarkdownTable(reports))

	if outPath := strings.TrimSpace(os.Getenv("KEPLER_BENCH_OUT")); outPath != "" {
		raw, err := json.MarshalIndent(reports, "", "  ")
		if err != nil {
			t.Fatalf("marshal reports: %v", err)
		}
		if err := os.WriteFile(outPath, raw, 0o644); err != nil {
			t.Fatalf("write %s: %v", outPath, err)
		}
	}
}

// TestSandboxWarmPoolComparison runs side-by-side Cold Start vs Warm Pool benchmarks across
// runc and runsc, reporting per-phase P50/P99 latency, Warm Pool hit rate, and warm duration.
//
// Example:
//
//	KEPLER_TEST_DOCKER_CMD="wsl -e docker" KEPLER_BENCH_ITERATIONS=10 go test -v -timeout=10m -run TestSandboxWarmPoolComparison ./internal/sandbox/bench
func TestSandboxWarmPoolComparison(t *testing.T) {
	dockerCmd := strings.TrimSpace(os.Getenv("KEPLER_TEST_DOCKER_CMD"))
	if dockerCmd == "" {
		t.Skip("set KEPLER_TEST_DOCKER_CMD (e.g. 'wsl -e docker' or 'docker') to run Cold vs Warm Pool comparison")
	}

	runtimes := benchRuntimesFromEnv()
	iterations := benchIntEnv("KEPLER_BENCH_ITERATIONS", 10)
	warmup := benchIntEnv("KEPLER_BENCH_WARMUP", 1)
	minIdle := benchIntEnv("KEPLER_BENCH_POOL_MIN_IDLE", 4)
	maxTotal := benchIntEnv("KEPLER_BENCH_POOL_MAX_TOTAL", 8)
	warmWorkers := benchIntEnv("KEPLER_BENCH_POOL_WORKERS", 4)
	image := strings.TrimSpace(os.Getenv("KEPLER_BENCH_IMAGE"))

	var reports []Report
	for _, rt := range runtimes {
		spec := sandbox.DefaultSpec(rt)
		if image != "" {
			spec.Image = image
		}

		// 1. Cold start baseline
		coldProvider := docker.New(docker.Options{
			CommandPrefix:  docker.ParseCommandPrefix(dockerCmd),
			DefaultRuntime: rt,
			DefaultImage:   spec.Image,
		})
		coldReport, err := Run(context.Background(), coldProvider, Config{
			Label:       "cold/" + rt,
			Spec:        spec,
			Warmup:      warmup,
			Iterations:  iterations,
			Concurrency: 1,
		})
		if err != nil {
			t.Fatalf("cold benchmark (%s): %v", rt, err)
		}
		reports = append(reports, coldReport)

		// 2. Warm Pool (pre-warmed idle containers + async use-once-burn release & replenish)
		instID := fmt.Sprintf("bench-pool-%s-%d", rt, time.Now().UnixNano())
		poolInner := docker.New(docker.Options{
			CommandPrefix:  docker.ParseCommandPrefix(dockerCmd),
			DefaultRuntime: rt,
			DefaultImage:   spec.Image,
			Labels:         sandbox.PoolLabels(instID),
		})
		warmPool, err := pool.New(poolInner, pool.Options{
			InstanceID:          instID,
			MinIdle:             minIdle,
			MaxTotal:            maxTotal,
			WarmWorkers:         warmWorkers,
			PrewarmSpecs:        []sandbox.Spec{spec},
			HealthCheckInterval: -1,
			ReapInterval:        -1,
			Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("pool.New(%s): %v", rt, err)
		}

		deadline := time.Now().Add(45 * time.Second)
		for time.Now().Before(deadline) && warmPool.Stats().Idle < minIdle {
			time.Sleep(100 * time.Millisecond)
		}
		if st := warmPool.Stats(); st.Idle < minIdle {
			_ = warmPool.Close(context.Background())
			t.Fatalf("pool(%s) did not warm to MinIdle=%d: %+v", rt, minIdle, st)
		}

		poolReport, err := Run(context.Background(), warmPool, Config{
			Label:       "pool/" + rt,
			Spec:        spec,
			Warmup:      warmup,
			Iterations:  iterations,
			Concurrency: 1,
		})
		st := warmPool.Stats()

		closeCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		closeErr := warmPool.Close(closeCtx)
		cancel()
		if err != nil {
			t.Fatalf("warm pool benchmark (%s): %v", rt, err)
		}
		if closeErr != nil {
			t.Fatalf("warmPool.Close(%s): %v", rt, closeErr)
		}

		reports = append(reports, poolReport)
		t.Logf("[%s] poolStats: hits=%d misses=%d hitRate=%.1f%% warmOk=%d warmErr=%d avgWarm=%.1fms maxWarm=%.1fms",
			poolReport.Label, st.Hits, st.Misses, st.HitRate*100, st.WarmSuccesses, st.WarmErrors,
			st.AvgWarmLatencyMs, st.MaxWarmLatencyMs)
		t.Logf("[%s vs %s] Acquire P50: %s -> %s | Acquire+Exec P50: %s -> %s | Total P50: %s -> %s | Total P99: %s -> %s",
			coldReport.Label, poolReport.Label,
			FormatDurationMs(coldReport.Acquire.P50), FormatDurationMs(poolReport.Acquire.P50),
			FormatDurationMs(coldReport.AcquireExec.P50), FormatDurationMs(poolReport.AcquireExec.P50),
			FormatDurationMs(coldReport.Total.P50), FormatDurationMs(poolReport.Total.P50),
			FormatDurationMs(coldReport.Total.P99), FormatDurationMs(poolReport.Total.P99),
		)
	}

	t.Logf("\n%s", FormatMarkdownTable(reports))
}

// BenchmarkSandboxColdStart runs Go's testing.B harness for Acquire -> Exec(print) -> Release
// under runc and runsc and reports per-phase P50/P99 custom metrics.
//
// Example:
//
//	KEPLER_TEST_DOCKER_CMD="wsl -e docker" go test -bench=BenchmarkSandboxColdStart -benchtime=5x ./internal/sandbox/bench
func BenchmarkSandboxColdStart(b *testing.B) {
	dockerCmd := strings.TrimSpace(os.Getenv("KEPLER_TEST_DOCKER_CMD"))
	if dockerCmd == "" {
		b.Skip("set KEPLER_TEST_DOCKER_CMD (e.g. 'wsl -e docker' or 'docker') to run real cold-start sandbox benchmarks")
	}

	image := strings.TrimSpace(os.Getenv("KEPLER_BENCH_IMAGE"))
	for _, rt := range benchRuntimesFromEnv() {
		b.Run("runtime="+rt, func(b *testing.B) {
			spec := sandbox.DefaultSpec(rt)
			if image != "" {
				spec.Image = image
			}
			provider := docker.New(docker.Options{
				CommandPrefix:  docker.ParseCommandPrefix(dockerCmd),
				DefaultRuntime: rt,
				DefaultImage:   spec.Image,
			})
			cfg := Config{
				Label: "cold/" + rt,
				Spec:  spec,
			}

			// Warm up 1 cycle before resetting benchmark timer so page cache effects are separated.
			if _, err := RunOnce(context.Background(), provider, cfg); err != nil {
				b.Fatalf("warmup (%s): %v", rt, err)
			}

			acquires := make([]time.Duration, 0, b.N)
			execs := make([]time.Duration, 0, b.N)
			releases := make([]time.Duration, 0, b.N)
			totals := make([]time.Duration, 0, b.N)

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sample, err := RunOnce(context.Background(), provider, cfg)
				if err != nil {
					b.Fatalf("RunOnce #%d (%s): %v", i+1, rt, err)
				}
				acquires = append(acquires, sample.Acquire)
				execs = append(execs, sample.Exec)
				releases = append(releases, sample.Release)
				totals = append(totals, sample.Total)
			}
			b.StopTimer()

			acqStats := Summarize(acquires)
			execStats := Summarize(execs)
			relStats := Summarize(releases)
			totStats := Summarize(totals)

			b.ReportMetric(float64(acqStats.P50)/float64(time.Millisecond), "acquire_p50_ms")
			b.ReportMetric(float64(acqStats.P99)/float64(time.Millisecond), "acquire_p99_ms")
			b.ReportMetric(float64(execStats.P50)/float64(time.Millisecond), "exec_p50_ms")
			b.ReportMetric(float64(relStats.P50)/float64(time.Millisecond), "release_p50_ms")
			b.ReportMetric(float64(totStats.P50)/float64(time.Millisecond), "total_p50_ms")
			b.ReportMetric(float64(totStats.P99)/float64(time.Millisecond), "total_p99_ms")
		})
	}
}
