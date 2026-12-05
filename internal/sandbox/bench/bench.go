package bench

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/KailBug/Kepler/internal/sandbox"
)

const (
	defaultIterations = 10
	defaultWarmup     = 1
	defaultStdout     = "kepler-bench-ok"
)

// Config controls a sandbox Acquire -> Exec -> Release benchmark run.
type Config struct {
	Label          string
	Spec           sandbox.Spec
	Request        sandbox.ExecRequest
	ExpectedStdout string
	// DisableStdoutCheck skips matching stdout against ExpectedStdout when true.
	DisableStdoutCheck bool
	Warmup             int
	Iterations         int
	Concurrency        int
}

// Sample captures the per-phase durations of one Acquire -> Exec -> Release cycle.
type Sample struct {
	Acquire     time.Duration `json:"acquire_ns"`
	Exec        time.Duration `json:"exec_ns"`
	Release     time.Duration `json:"release_ns"`
	AcquireExec time.Duration `json:"acquire_exec_ns"`
	Total       time.Duration `json:"total_ns"`
}

// Stats summarizes a latency distribution.
type Stats struct {
	Count int           `json:"count"`
	Min   time.Duration `json:"min_ns"`
	Mean  time.Duration `json:"mean_ns"`
	P50   time.Duration `json:"p50_ns"`
	P95   time.Duration `json:"p95_ns"`
	P99   time.Duration `json:"p99_ns"`
	Max   time.Duration `json:"max_ns"`
}

// Report contains aggregate latency statistics and metadata for one benchmark scenario.
type Report struct {
	Label       string    `json:"label"`
	Runtime     string    `json:"runtime"`
	Image       string    `json:"image"`
	Warmup      int       `json:"warmup"`
	Iterations  int       `json:"iterations"`
	Concurrency int       `json:"concurrency"`
	Acquire     Stats     `json:"acquire"`
	Exec        Stats     `json:"exec"`
	Release     Stats     `json:"release"`
	AcquireExec Stats     `json:"acquire_exec"`
	Total       Stats     `json:"total"`
	Samples     []Sample  `json:"samples,omitempty"`
	GeneratedAt time.Time `json:"generated_at"`
}

// DefaultPrintRequest returns the canonical minimal Python print workload used for baseline measurements.
func DefaultPrintRequest() sandbox.ExecRequest {
	return sandbox.ExecRequest{
		Command: []string{"python3", "-"},
		Stdin:   fmt.Sprintf("print(%q)\n", defaultStdout),
		Timeout: 15 * time.Second,
	}
}

// Run executes Warmup + Iterations cycles of Acquire -> Exec -> Release against provider
// and returns per-phase latency statistics (Min, Mean, P50, P95, P99, Max).
func Run(ctx context.Context, provider sandbox.Provider, cfg Config) (Report, error) {
	if provider == nil {
		return Report{}, errors.New("sandbox provider is required")
	}

	resolved := normalizeConfig(cfg)
	for i := 0; i < resolved.Warmup; i++ {
		if _, err := runOnce(ctx, provider, resolved); err != nil {
			return Report{}, fmt.Errorf("warmup iteration %d/%d: %w", i+1, resolved.Warmup, err)
		}
	}

	samples := make([]Sample, resolved.Iterations)
	var (
		firstErr error
		errMu    sync.Mutex
	)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	setErr := func(err error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		errMu.Unlock()
	}

	jobs := make(chan int, resolved.Iterations)
	for i := 0; i < resolved.Iterations; i++ {
		jobs <- i
	}
	close(jobs)

	var wg sync.WaitGroup
	for w := 0; w < resolved.Concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if runCtx.Err() != nil {
					return
				}
				s, err := runOnce(runCtx, provider, resolved)
				if err != nil {
					setErr(fmt.Errorf("iteration %d/%d: %w", idx+1, resolved.Iterations, err))
					return
				}
				samples[idx] = s
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return Report{}, firstErr
	}

	acquire := make([]time.Duration, len(samples))
	execDur := make([]time.Duration, len(samples))
	release := make([]time.Duration, len(samples))
	acquireExec := make([]time.Duration, len(samples))
	total := make([]time.Duration, len(samples))
	for i, s := range samples {
		acquire[i] = s.Acquire
		execDur[i] = s.Exec
		release[i] = s.Release
		acquireExec[i] = s.AcquireExec
		total[i] = s.Total
	}

	return Report{
		Label:       resolved.Label,
		Runtime:     resolved.Spec.Runtime,
		Image:       resolved.Spec.Image,
		Warmup:      resolved.Warmup,
		Iterations:  resolved.Iterations,
		Concurrency: resolved.Concurrency,
		Acquire:     Summarize(acquire),
		Exec:        Summarize(execDur),
		Release:     Summarize(release),
		AcquireExec: Summarize(acquireExec),
		Total:       Summarize(total),
		Samples:     samples,
		GeneratedAt: time.Now().UTC(),
	}, nil
}

// RunOnce executes a single Acquire -> Exec -> Release cycle and guarantees Release on acquired leases.
func RunOnce(ctx context.Context, provider sandbox.Provider, cfg Config) (Sample, error) {
	if provider == nil {
		return Sample{}, errors.New("sandbox provider is required")
	}
	return runOnce(ctx, provider, normalizeConfig(cfg))
}

func runOnce(ctx context.Context, provider sandbox.Provider, cfg Config) (Sample, error) {
	t0 := time.Now()
	lease, err := provider.Acquire(ctx, cfg.Spec)
	t1 := time.Now()
	if err != nil {
		return Sample{}, fmt.Errorf("acquire: %w", err)
	}

	res, execErr := provider.Exec(ctx, lease, cfg.Request)
	t2 := time.Now()

	releaseErr := provider.Release(ctx, lease)
	t3 := time.Now()

	if execErr != nil {
		return Sample{}, fmt.Errorf("exec: %w", execErr)
	}
	if res.ExitCode != 0 {
		return Sample{}, fmt.Errorf("exec exited %d (stdout=%q stderr=%q)", res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	if !cfg.DisableStdoutCheck && cfg.ExpectedStdout != "" {
		if got := strings.TrimSpace(res.Stdout); got != cfg.ExpectedStdout {
			return Sample{}, fmt.Errorf("unexpected stdout %q, want %q", got, cfg.ExpectedStdout)
		}
	}
	if releaseErr != nil {
		return Sample{}, fmt.Errorf("release: %w", releaseErr)
	}

	return Sample{
		Acquire:     t1.Sub(t0),
		Exec:        t2.Sub(t1),
		Release:     t3.Sub(t2),
		AcquireExec: t2.Sub(t0),
		Total:       t3.Sub(t0),
	}, nil
}

func normalizeConfig(cfg Config) Config {
	if cfg.Spec.Image == "" {
		def := sandbox.DefaultSpec(cfg.Spec.Runtime)
		if cfg.Spec.NetworkMode == "" {
			cfg.Spec.NetworkMode = def.NetworkMode
		}
		if cfg.Spec.MemoryMB <= 0 {
			cfg.Spec.MemoryMB = def.MemoryMB
		}
		if cfg.Spec.CPUMilli <= 0 {
			cfg.Spec.CPUMilli = def.CPUMilli
		}
		if cfg.Spec.PIDsLimit <= 0 {
			cfg.Spec.PIDsLimit = def.PIDsLimit
		}
		if cfg.Spec.TmpfsMB <= 0 {
			cfg.Spec.TmpfsMB = def.TmpfsMB
		}
		cfg.Spec.Image = def.Image
	}
	if len(cfg.Request.Command) == 0 {
		cfg.Request = DefaultPrintRequest()
		if !cfg.DisableStdoutCheck && cfg.ExpectedStdout == "" {
			cfg.ExpectedStdout = defaultStdout
		}
	}
	if cfg.Iterations <= 0 {
		cfg.Iterations = defaultIterations
	}
	if cfg.Warmup < 0 {
		cfg.Warmup = defaultWarmup
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.Concurrency > cfg.Iterations {
		cfg.Concurrency = cfg.Iterations
	}
	if cfg.Label == "" {
		rt := cfg.Spec.Runtime
		if rt == "" {
			rt = "default"
		}
		cfg.Label = "cold/" + rt
	}
	return cfg
}

// Summarize computes min, mean, P50, P95, P99, and max using nearest-rank percentiles.
func Summarize(samples []time.Duration) Stats {
	if len(samples) == 0 {
		return Stats{}
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)

	var sum time.Duration
	for _, d := range sorted {
		sum += d
	}

	return Stats{
		Count: len(sorted),
		Min:   sorted[0],
		Mean:  sum / time.Duration(len(sorted)),
		P50:   nearestRank(sorted, 0.50),
		P95:   nearestRank(sorted, 0.95),
		P99:   nearestRank(sorted, 0.99),
		Max:   sorted[len(sorted)-1],
	}
}

func nearestRank(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(math.Ceil(p * float64(len(sorted))))
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

// FormatDurationMs formats a duration in milliseconds with 1 decimal place (e.g. "245.3ms").
func FormatDurationMs(d time.Duration) string {
	return fmt.Sprintf("%.1fms", float64(d)/float64(time.Millisecond))
}

// FormatMarkdownTable renders one or more benchmark Reports into a comparison Markdown table.
func FormatMarkdownTable(reports []Report) string {
	var b strings.Builder
	b.WriteString("| Scenario | Runtime | N (Conc) | Acquire P50 / P99 | Exec P50 / P99 | Release P50 / P99 | Acquire+Exec P50 / P99 | Total P50 / P99 |\n")
	b.WriteString("|---|---|---:|---:|---:|---:|---:|---:|\n")
	for _, r := range reports {
		rt := r.Runtime
		if rt == "" {
			rt = "default"
		}
		fmt.Fprintf(&b, "| %s | `%s` | %d (%d) | %s / %s | %s / %s | %s / %s | %s / %s | %s / %s |\n",
			r.Label,
			rt,
			r.Iterations,
			r.Concurrency,
			FormatDurationMs(r.Acquire.P50), FormatDurationMs(r.Acquire.P99),
			FormatDurationMs(r.Exec.P50), FormatDurationMs(r.Exec.P99),
			FormatDurationMs(r.Release.P50), FormatDurationMs(r.Release.P99),
			FormatDurationMs(r.AcquireExec.P50), FormatDurationMs(r.AcquireExec.P99),
			FormatDurationMs(r.Total.P50), FormatDurationMs(r.Total.P99),
		)
	}
	return b.String()
}
