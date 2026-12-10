package pool

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/KailBug/Kepler/internal/sandbox"
	"go.opentelemetry.io/otel/metric"
)

const (
	defaultMinIdle          = 2
	defaultWarmWorkers      = 2
	defaultAcquireTimeout   = 30 * time.Second
	defaultReleaseTimeout   = 10 * time.Second
	defaultReplenishBackoff = 500 * time.Millisecond

	defaultSpecImage       = "python:3.12-alpine"
	defaultSpecNetworkMode = "none"
	defaultSpecMemoryMB    = int64(256)
	defaultSpecCPUMilli    = int64(500)
	defaultSpecPIDsLimit   = int64(64)
	defaultSpecTmpfsMB     = int64(64)
)

var (
	// ErrPoolClosed is returned when Acquire is called after Close or while closing.
	ErrPoolClosed = errors.New("sandbox warm pool is closed")
	// ErrPoolExhausted is wrapped with ctx.Err() when Acquire cannot obtain a slot under MaxTotal before ctx ends.
	ErrPoolExhausted = errors.New("sandbox warm pool capacity exhausted")
)

// Options configures the Warm Pool decorator around an underlying sandbox.Provider.
type Options struct {
	// MinIdle is the target number of pre-warmed idle instances kept per Spec bucket.
	// Negative values disable background pre-warming (0 defaults to 2 unless DisablePrewarm is set).
	MinIdle int
	// DisablePrewarm sets target MinIdle to 0 when explicitly disabling idle pre-warming.
	DisablePrewarm bool
	// MaxTotal caps total live instances (idle + in-use + warming + releasing) across all buckets.
	// Zero or negative means unlimited.
	MaxTotal int
	// PrewarmSpecs optionally registers initial Spec buckets to warm immediately on Start.
	PrewarmSpecs []sandbox.Spec
	// WarmWorkers caps concurrent background Acquire calls (default 2).
	WarmWorkers int
	// SyncRelease forces Release to wait for inner.Release to complete before returning.
	// By default (false), Release destroys containers asynchronously while still accounting
	// for them against MaxTotal and waiting for completion in Close.
	SyncRelease bool
	// AcquireTimeout bounds each background pre-warm Acquire call (default 30s).
	AcquireTimeout time.Duration
	// ReleaseTimeout bounds each container destruction call (default 10s).
	ReleaseTimeout time.Duration
	// ReplenishBackoff is the delay before retrying after a background pre-warm failure (default 500ms).
	ReplenishBackoff time.Duration
	// DefaultRuntime and DefaultImage align zero-value Spec normalization with the underlying provider.
	DefaultRuntime string
	DefaultImage   string
	// InstanceID identifies this keplerd node/process for orphan container ownership (kepler.instance).
	InstanceID string
	// MaxIdleAge rotates idle containers older than this TTL so pre-warmed containers stay fresh
	// (0 defaults to 10m; negative disables TTL rotation).
	MaxIdleAge time.Duration
	// MaxContainerAge caps how long any pool container across instances may live before being reaped
	// (0 defaults to 30m; negative disables cross-instance max-age reaping).
	MaxContainerAge time.Duration
	// OrphanGracePeriod protects newly created containers of this instance during Acquire before tracking
	// (0 defaults to 15s; negative disables grace period on periodic ticks).
	OrphanGracePeriod time.Duration
	// HealthCheckInterval controls how often idle containers are rotated and health-checked
	// (0 defaults to 30s; negative disables periodic idle maintenance).
	HealthCheckInterval time.Duration
	// HealthCheckTimeout bounds each individual health probe (default 5s).
	HealthCheckTimeout time.Duration
	// HealthCheckOnAcquire runs a synchronous health check before returning an idle container from Acquire.
	// Defaults to false so Acquire pool hits remain sub-millisecond while background HealthCheckInterval probes idle containers.
	HealthCheckOnAcquire bool
	// ReapInterval controls how often the external orphan container Reaper runs
	// (0 defaults to 30s; negative disables periodic orphan reaping).
	ReapInterval time.Duration
	// DisableStartupReap skips the one-time startup orphan sweep in New when true.
	DisableStartupReap bool
	// ReapAllInstancesOnStart sweeps kepler.pool=1 containers regardless of kepler.instance on startup.
	ReapAllInstancesOnStart bool
	// Lister overrides ContainerLister discovery (defaults to inner if it implements sandbox.ContainerLister).
	Lister sandbox.ContainerLister
	// HealthChecker overrides idle container health checks (defaults to inner if it implements sandbox.HealthChecker).
	HealthChecker sandbox.HealthChecker
	// Meter optionally overrides the OpenTelemetry meter used for Warm Pool metrics.
	Meter metric.Meter
	// Logger receives lifecycle and error logs (default slog.Default()).
	Logger *slog.Logger
	// Now overrides time.Now for deterministic tests.
	Now func() time.Time
}

// BucketStats summarizes live counts for one Spec bucket.
type BucketStats struct {
	SpecKey string       `json:"specKey"`
	Spec    sandbox.Spec `json:"spec"`
	Idle    int          `json:"idle"`
	InUse   int          `json:"inUse"`
	Warming int          `json:"warming"`
}

// Stats captures a point-in-time snapshot of pool watermarks and hit/miss counters.
type Stats struct {
	MinIdle         int           `json:"minIdle"`
	MaxTotal        int           `json:"maxTotal"`
	Idle            int           `json:"idle"`
	InUse           int           `json:"inUse"`
	Warming         int           `json:"warming"`
	ColdStarting    int           `json:"coldStarting"`
	Releasing       int           `json:"releasing"`
	Total           int           `json:"total"`
	Hits            int64         `json:"hits"`
	Misses          int64         `json:"misses"`
	HitRate         float64       `json:"hitRate"`
	WarmSuccesses   int64         `json:"warmSuccesses"`
	WarmErrors      int64         `json:"warmErrors"`
	Destroyed       int64         `json:"destroyed"`
	Rotated           int64         `json:"rotated"`
	Unhealthy         int64         `json:"unhealthy"`
	Reaped            int64         `json:"reaped"`
	LastWarmLatency   time.Duration `json:"lastWarmLatencyNs"`
	AvgWarmLatency    time.Duration `json:"avgWarmLatencyNs"`
	MaxWarmLatency    time.Duration `json:"maxWarmLatencyNs"`
	LastWarmLatencyMs float64       `json:"lastWarmLatencyMs"`
	AvgWarmLatencyMs  float64       `json:"avgWarmLatencyMs"`
	MaxWarmLatencyMs  float64       `json:"maxWarmLatencyMs"`
	Buckets           []BucketStats `json:"buckets"`
}

type idleInstance struct {
	lease     sandbox.Lease
	specKey   string
	createdAt time.Time
}

type leasedEntry struct {
	specKey string
	lease   sandbox.Lease
}

type specBucket struct {
	key     string
	spec    sandbox.Spec
	idle    []idleInstance
	inUse   int
	warming int
}

// Provider is a sandbox.Provider decorator that maintains per-Spec pools of pre-warmed
// containers. Acquire prefers an idle instance from the matching Spec bucket and falls back
// to cold-start Acquire when empty; Release always destroys the instance (use-once-burn)
// and triggers asynchronous replenishment.
type Provider struct {
	inner                sandbox.Provider
	minIdle              int
	maxTotal             int
	warmWorkers          int
	syncRelease          bool
	acquireTimeout       time.Duration
	releaseTimeout       time.Duration
	replenishBackoff     time.Duration
	defaultRuntime       string
	defaultImage         string
	instanceID           string
	maxIdleAge           time.Duration
	maxContainerAge      time.Duration
	orphanGracePeriod    time.Duration
	healthCheckInterval  time.Duration
	healthCheckTimeout   time.Duration
	healthCheckOnAcquire bool
	reapInterval         time.Duration
	reapAllOnStart       bool
	lister               sandbox.ContainerLister
	healthChecker        sandbox.HealthChecker
	metrics              *poolMetrics
	logger               *slog.Logger
	now                  func() time.Time
	startedAt            time.Time

	runCtx    context.Context
	runCancel context.CancelFunc
	replCh    chan struct{}

	mu              sync.Mutex
	buckets         map[string]*specBucket
	bucketOrder     []string
	replenishCursor int
	inUseMap        map[string]leasedEntry
	releasingIDs    map[string]struct{}
	stateCh         chan struct{} // closed and replaced whenever capacity/idle/closed state changes

	idleCount       int
	inUseCount      int
	warmingCount    int
	coldStarting    int
	releasingCount  int
	hits            int64
	misses          int64
	warmSuccesses   int64
	warmErrors      int64
	destroyed       int64
	rotated         int64
	unhealthy       int64
	reaped          int64
	lastWarmLatency time.Duration
	warmLatencySum  time.Duration
	warmLatencyMax  time.Duration

	closed bool
	wg     sync.WaitGroup
}

var _ sandbox.Provider = (*Provider)(nil)

// New constructs and starts a Warm Pool decorator wrapping inner.
// Call Close(ctx) during shutdown to stop replenishment and destroy all idle/in-flight containers.
func New(inner sandbox.Provider, opts Options) (*Provider, error) {
	if inner == nil {
		return nil, errors.New("pool inner sandbox.Provider is required")
	}

	minIdle := opts.MinIdle
	if opts.DisablePrewarm || minIdle < 0 {
		minIdle = 0
	} else if minIdle == 0 {
		minIdle = defaultMinIdle
	}
	maxTotal := opts.MaxTotal
	if maxTotal < 0 {
		maxTotal = 0
	}
	if maxTotal > 0 && minIdle > maxTotal {
		minIdle = maxTotal
	}
	warmWorkers := opts.WarmWorkers
	if warmWorkers <= 0 {
		warmWorkers = defaultWarmWorkers
	}
	acquireTimeout := opts.AcquireTimeout
	if acquireTimeout <= 0 {
		acquireTimeout = defaultAcquireTimeout
	}
	releaseTimeout := opts.ReleaseTimeout
	if releaseTimeout <= 0 {
		releaseTimeout = defaultReleaseTimeout
	}
	backoff := opts.ReplenishBackoff
	if backoff <= 0 {
		backoff = defaultReplenishBackoff
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	maxIdleAge := opts.MaxIdleAge
	if maxIdleAge == 0 {
		maxIdleAge = defaultMaxIdleAge
	} else if maxIdleAge < 0 {
		maxIdleAge = 0
	}
	maxContainerAge := opts.MaxContainerAge
	if maxContainerAge == 0 {
		maxContainerAge = defaultMaxContainerAge
	} else if maxContainerAge < 0 {
		maxContainerAge = 0
	}
	orphanGrace := opts.OrphanGracePeriod
	if orphanGrace == 0 {
		orphanGrace = defaultOrphanGracePeriod
	} else if orphanGrace < 0 {
		orphanGrace = 0
	}
	hcInterval := opts.HealthCheckInterval
	if hcInterval == 0 {
		hcInterval = defaultHealthCheckInterval
	} else if hcInterval < 0 {
		hcInterval = 0
	}
	hcTimeout := opts.HealthCheckTimeout
	if hcTimeout <= 0 {
		hcTimeout = defaultHealthCheckTimeout
	}
	reapInterval := opts.ReapInterval
	if reapInterval == 0 {
		reapInterval = defaultReapInterval
	} else if reapInterval < 0 {
		reapInterval = 0
	}

	lister := opts.Lister
	if lister == nil {
		if l, ok := inner.(sandbox.ContainerLister); ok {
			lister = l
		}
	}
	healthChecker := opts.HealthChecker
	if healthChecker == nil {
		if hc, ok := inner.(sandbox.HealthChecker); ok {
			healthChecker = hc
		}
	}

	runCtx, runCancel := context.WithCancel(context.Background())
	p := &Provider{
		inner:                inner,
		minIdle:              minIdle,
		maxTotal:             maxTotal,
		warmWorkers:          warmWorkers,
		syncRelease:          opts.SyncRelease,
		acquireTimeout:       acquireTimeout,
		releaseTimeout:       releaseTimeout,
		replenishBackoff:     backoff,
		defaultRuntime:       opts.DefaultRuntime,
		defaultImage:         opts.DefaultImage,
		instanceID:           opts.InstanceID,
		maxIdleAge:           maxIdleAge,
		maxContainerAge:      maxContainerAge,
		orphanGracePeriod:    orphanGrace,
		healthCheckInterval:  hcInterval,
		healthCheckTimeout:   hcTimeout,
		healthCheckOnAcquire: opts.HealthCheckOnAcquire,
		reapInterval:         reapInterval,
		reapAllOnStart:       opts.ReapAllInstancesOnStart,
		lister:               lister,
		healthChecker:        healthChecker,
		logger:               logger,
		now:                  nowFn,
		startedAt:            nowFn(),
		runCtx:               runCtx,
		runCancel:            runCancel,
		replCh:               make(chan struct{}, 1),
		buckets:              make(map[string]*specBucket),
		inUseMap:             make(map[string]leasedEntry),
		releasingIDs:         make(map[string]struct{}),
		stateCh:              make(chan struct{}),
	}

	if m, err := newPoolMetrics(p, opts.Meter); err == nil {
		p.metrics = m
	} else {
		p.logger.Warn("failed to initialize sandbox pool otel metrics", "error", err)
	}

	if p.lister != nil && !opts.DisableStartupReap {
		reapCtx, cancel := context.WithTimeout(context.Background(), defaultStartupReapTimeout)
		if _, err := p.reapOrphans(reapCtx, true, false); err != nil {
			p.logger.Warn("startup sandbox orphan reap failed", "instance", p.instanceID, "error", err)
		}
		cancel()
	}

	for _, spec := range opts.PrewarmSpecs {
		norm := p.normalizeSpec(spec)
		key := SpecKey(norm)
		p.ensureBucketLocked(key, norm)
	}

	p.wg.Add(1)
	go p.replenishLoop()
	if p.healthCheckInterval > 0 || (p.reapInterval > 0 && p.lister != nil) {
		p.wg.Add(1)
		go p.maintenanceLoop()
	}
	if len(p.buckets) > 0 && p.minIdle > 0 {
		p.triggerReplenish()
	}

	return p, nil
}

// SpecKey returns a deterministic SHA-256 hex digest identifying a sandbox.Spec bucket.
func SpecKey(spec sandbox.Spec) string {
	canonical := fmt.Sprintf("img=%s|rt=%s|net=%s|ro=%t|mem=%d|cpu=%d|pids=%d|tmpfs=%d",
		spec.Image,
		spec.Runtime,
		spec.NetworkMode,
		spec.ReadOnly,
		spec.MemoryMB,
		spec.CPUMilli,
		spec.PIDsLimit,
		spec.TmpfsMB,
	)
	sum := sha256.Sum256([]byte(canonical))
	return hex.EncodeToString(sum[:8])
}

func (p *Provider) normalizeSpec(spec sandbox.Spec) sandbox.Spec {
	if spec.Image == "" {
		if p.defaultImage != "" {
			spec.Image = p.defaultImage
		} else {
			spec.Image = defaultSpecImage
		}
	}
	if spec.Runtime == "" {
		spec.Runtime = p.defaultRuntime
	}
	if spec.NetworkMode == "" {
		spec.NetworkMode = defaultSpecNetworkMode
	}
	if spec.MemoryMB <= 0 {
		spec.MemoryMB = defaultSpecMemoryMB
	}
	if spec.CPUMilli <= 0 {
		spec.CPUMilli = defaultSpecCPUMilli
	}
	if spec.PIDsLimit <= 0 {
		spec.PIDsLimit = defaultSpecPIDsLimit
	}
	if spec.TmpfsMB <= 0 {
		spec.TmpfsMB = defaultSpecTmpfsMB
	}
	return spec
}

// Prewarm registers a Spec bucket (if not already registered) and triggers background warming.
func (p *Provider) Prewarm(spec sandbox.Spec) string {
	norm := p.normalizeSpec(spec)
	key := SpecKey(norm)
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return key
	}
	p.ensureBucketLocked(key, norm)
	p.mu.Unlock()
	p.triggerReplenish()
	return key
}

// Acquire pops a pre-warmed idle instance from the Spec's bucket when available,
// otherwise falls back to cold-starting via the underlying Provider while respecting MaxTotal.
func (p *Provider) Acquire(ctx context.Context, spec sandbox.Spec) (sandbox.Lease, error) {
	if err := ctx.Err(); err != nil {
		return sandbox.Lease{}, err
	}

	norm := p.normalizeSpec(spec)
	key := SpecKey(norm)

	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return sandbox.Lease{}, ErrPoolClosed
		}
		b := p.ensureBucketLocked(key, norm)

		// 1. Fast path: hit an idle instance in this Spec's bucket (FIFO order).
		if len(b.idle) > 0 {
			inst := b.idle[0]
			copy(b.idle, b.idle[1:])
			b.idle[len(b.idle)-1] = idleInstance{}
			b.idle = b.idle[:len(b.idle)-1]
			p.idleCount--

			// Enforce MaxIdleAge before handing out a cached container.
			if p.maxIdleAge > 0 && p.now().Sub(inst.createdAt) >= p.maxIdleAge {
				p.releasingCount++
				p.releasingIDs[inst.lease.ID] = struct{}{}
				p.rotated++
				p.mu.Unlock()

				p.metrics.recordReap("rotated")
				p.destroyTrackedRelease(ctx, inst.lease, "acquire_max_age")
				p.triggerReplenish()
				continue
			}

			// Optional synchronous health check on Acquire when explicitly enabled.
			if p.healthCheckOnAcquire && p.healthChecker != nil {
				p.releasingCount++
				p.releasingIDs[inst.lease.ID] = struct{}{}
				p.mu.Unlock()

				hcCtx, hcCancel := context.WithTimeout(ctx, p.healthCheckTimeout)
				hcErr := p.healthChecker.CheckHealth(hcCtx, inst.lease)
				hcCancel()
				if hcErr != nil {
					p.mu.Lock()
					p.unhealthy++
					p.mu.Unlock()
					p.metrics.recordReap("unhealthy")
					p.logger.Warn("discarding unhealthy idle sandbox container on acquire",
						"lease_id", inst.lease.ID,
						"error", hcErr,
					)
					p.destroyTrackedRelease(ctx, inst.lease, "acquire_unhealthy")
					p.triggerReplenish()
					continue
				}

				p.mu.Lock()
				delete(p.releasingIDs, inst.lease.ID)
				p.releasingCount--
				if p.closed {
					p.releasingCount++
					p.releasingIDs[inst.lease.ID] = struct{}{}
					p.mu.Unlock()
					p.destroyTrackedRelease(context.Background(), inst.lease, "pool_closed")
					return sandbox.Lease{}, ErrPoolClosed
				}
				b = p.ensureBucketLocked(key, norm)
				b.inUse++
				p.inUseCount++
				p.inUseMap[inst.lease.ID] = leasedEntry{specKey: key, lease: inst.lease}
				p.hits++
				p.mu.Unlock()

				p.metrics.recordAcquire("hit", norm.Runtime)
				p.triggerReplenish()
				return inst.lease, nil
			}

			b.inUse++
			p.inUseCount++
			p.inUseMap[inst.lease.ID] = leasedEntry{specKey: key, lease: inst.lease}
			p.hits++
			p.mu.Unlock()

			p.metrics.recordAcquire("hit", norm.Runtime)
			p.triggerReplenish()
			return inst.lease, nil
		}

		// 2. Cold-start fallback when capacity allows.
		if p.maxTotal == 0 || p.totalLocked() < p.maxTotal {
			p.coldStarting++
			p.mu.Unlock()
			return p.coldAcquire(ctx, key, norm)
		}

		// 3. Capacity is full: try evicting one idle instance from a different bucket to make room.
		if evicted, ok := p.popOtherIdleLocked(key); ok {
			p.releasingCount++
			p.releasingIDs[evicted.lease.ID] = struct{}{}
			p.mu.Unlock()

			p.destroyTrackedRelease(ctx, evicted.lease, "cross_bucket_eviction")
			continue
		}

		// 4. All MaxTotal slots are busy (in-use, warming, cold-starting, or releasing): wait for state change.
		waitCh := p.stateCh
		p.mu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return sandbox.Lease{}, fmt.Errorf("%w: %w", ErrPoolExhausted, ctx.Err())
		}
	}
}

func (p *Provider) coldAcquire(ctx context.Context, key string, spec sandbox.Spec) (sandbox.Lease, error) {
	lease, err := p.inner.Acquire(ctx, spec)
	if err != nil {
		p.mu.Lock()
		p.coldStarting--
		p.broadcastStateChangedLocked()
		p.mu.Unlock()
		p.triggerReplenish()
		return sandbox.Lease{}, err
	}

	p.mu.Lock()
	p.coldStarting--
	if p.closed {
		p.mu.Unlock()
		relCtx, cancel := context.WithTimeout(context.Background(), p.releaseTimeout)
		_ = p.inner.Release(relCtx, lease)
		cancel()
		return sandbox.Lease{}, ErrPoolClosed
	}
	b := p.ensureBucketLocked(key, spec)
	b.inUse++
	p.inUseCount++
	p.inUseMap[lease.ID] = leasedEntry{specKey: key, lease: lease}
	p.misses++
	p.mu.Unlock()

	p.metrics.recordAcquire("miss", spec.Runtime)
	p.triggerReplenish()
	return lease, nil
}

// Exec delegates directly to the underlying Provider.
func (p *Provider) Exec(ctx context.Context, lease sandbox.Lease, req sandbox.ExecRequest) (sandbox.ExecResult, error) {
	return p.inner.Exec(ctx, lease, req)
}

// SyncWorkspace delegates directly to the underlying Provider.
func (p *Provider) SyncWorkspace(ctx context.Context, lease sandbox.Lease, hostDir string) error {
	return p.inner.SyncWorkspace(ctx, lease, hostDir)
}

// StartInteractive delegates interactive stdio execution to the underlying Provider when supported.
func (p *Provider) StartInteractive(ctx context.Context, lease sandbox.Lease, req sandbox.ExecRequest) (sandbox.InteractiveSession, error) {
	ie, ok := p.inner.(sandbox.InteractiveExecutor)
	if !ok {
		return nil, errors.New("underlying sandbox provider does not support interactive execution")
	}
	return ie.StartInteractive(ctx, lease, req)
}

// Release always destroys the sandbox instance (never returns a used container to the pool)
// and triggers asynchronous replenishment of its Spec bucket.
// Repeated Release calls for the same lease are idempotent.
func (p *Provider) Release(ctx context.Context, lease sandbox.Lease) error {
	if lease.ID == "" {
		return nil
	}

	p.mu.Lock()
	entry, tracked := p.inUseMap[lease.ID]
	if !tracked {
		p.mu.Unlock()
		return nil
	}
	delete(p.inUseMap, lease.ID)
	p.inUseCount--
	if b, ok := p.buckets[entry.specKey]; ok && b.inUse > 0 {
		b.inUse--
	}

	// Synchronous teardown when configured or when pool is already closing (so wg.Add never races Close).
	if p.syncRelease || p.closed {
		p.releasingCount++
		p.releasingIDs[lease.ID] = struct{}{}
		p.mu.Unlock()

		relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.releaseTimeout)
		err := p.inner.Release(relCtx, lease)
		cancel()

		p.mu.Lock()
		delete(p.releasingIDs, lease.ID)
		p.releasingCount--
		p.destroyed++
		p.broadcastStateChangedLocked()
		p.mu.Unlock()
		p.triggerReplenish()
		return err
	}

	// Default: asynchronous use-once-burn destruction so callers return immediately.
	p.releasingCount++
	p.releasingIDs[lease.ID] = struct{}{}
	p.wg.Add(1)
	p.mu.Unlock()

	// Kick replenisher now in case headroom below MaxTotal already exists.
	p.triggerReplenish()

	go func() {
		defer p.wg.Done()
		relCtx, cancel := context.WithTimeout(context.Background(), p.releaseTimeout)
		err := p.inner.Release(relCtx, lease)
		cancel()
		if err != nil {
			p.logger.Warn("pool async release failed", "lease_id", lease.ID, "error", err)
		}

		p.mu.Lock()
		delete(p.releasingIDs, lease.ID)
		p.releasingCount--
		p.destroyed++
		p.broadcastStateChangedLocked()
		p.mu.Unlock()
		p.triggerReplenish()
	}()
	return nil
}

// Close stops background replenishment, destroys all idle containers, and waits for
// all in-flight warmups and async releases to finish (bounded by ctx).
func (p *Provider) Close(ctx context.Context) error {
	p.mu.Lock()
	alreadyClosed := p.closed
	p.closed = true
	var toDestroy []idleInstance
	if !alreadyClosed {
		for _, b := range p.buckets {
			toDestroy = append(toDestroy, b.idle...)
			b.idle = nil
		}
		p.idleCount = 0
		p.broadcastStateChangedLocked()
	}
	p.mu.Unlock()

	p.runCancel()
	if !alreadyClosed {
		p.metrics.unregister()
	}

	// Destroy drained idle instances concurrently.
	var (
		destroyErr error
		errMu      sync.Mutex
		destroyWG  sync.WaitGroup
	)
	for _, inst := range toDestroy {
		destroyWG.Add(1)
		go func(lease sandbox.Lease) {
			defer destroyWG.Done()
			relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.releaseTimeout)
			err := p.inner.Release(relCtx, lease)
			cancel()
			if err != nil {
				errMu.Lock()
				if destroyErr == nil {
					destroyErr = err
				}
				errMu.Unlock()
			}
			p.mu.Lock()
			p.destroyed++
			p.mu.Unlock()
		}(inst.lease)
	}

	done := make(chan struct{})
	go func() {
		destroyWG.Wait()
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// Final sweep for any container materialized by the runtime daemon right as an in-flight Acquire was cancelled.
		if !alreadyClosed && p.lister != nil && p.instanceID != "" {
			sweepCtx, sweepCancel := context.WithTimeout(context.WithoutCancel(ctx), p.releaseTimeout)
			if _, err := p.reapOrphans(sweepCtx, false, true); err != nil {
				p.logger.Warn("pool close orphan sweep failed", "instance", p.instanceID, "error", err)
			}
			sweepCancel()
		}
		return destroyErr
	case <-ctx.Done():
		if destroyErr != nil {
			return destroyErr
		}
		return ctx.Err()
	}
}

// Stats returns a point-in-time snapshot of pool watermarks, hit rate, and per-bucket counts.
func (p *Provider) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()

	buckets := make([]BucketStats, 0, len(p.buckets))
	for _, b := range p.buckets {
		buckets = append(buckets, BucketStats{
			SpecKey: b.key,
			Spec:    b.spec,
			Idle:    len(b.idle),
			InUse:   b.inUse,
			Warming: b.warming,
		})
	}
	sort.Slice(buckets, func(i, j int) bool { return buckets[i].SpecKey < buckets[j].SpecKey })

	var hitRate float64
	if totalReq := p.hits + p.misses; totalReq > 0 {
		hitRate = float64(p.hits) / float64(totalReq)
	}
	var avgWarm time.Duration
	if p.warmSuccesses > 0 {
		avgWarm = p.warmLatencySum / time.Duration(p.warmSuccesses)
	}
	toMs := func(d time.Duration) float64 {
		return float64(d) / float64(time.Millisecond)
	}

	return Stats{
		MinIdle:           p.minIdle,
		MaxTotal:          p.maxTotal,
		Idle:              p.idleCount,
		InUse:             p.inUseCount,
		Warming:           p.warmingCount,
		ColdStarting:      p.coldStarting,
		Releasing:         p.releasingCount,
		Total:             p.totalLocked(),
		Hits:              p.hits,
		Misses:            p.misses,
		HitRate:           hitRate,
		WarmSuccesses:     p.warmSuccesses,
		WarmErrors:        p.warmErrors,
		Destroyed:         p.destroyed,
		Rotated:           p.rotated,
		Unhealthy:         p.unhealthy,
		Reaped:            p.reaped,
		LastWarmLatency:   p.lastWarmLatency,
		AvgWarmLatency:    avgWarm,
		MaxWarmLatency:    p.warmLatencyMax,
		LastWarmLatencyMs: toMs(p.lastWarmLatency),
		AvgWarmLatencyMs:  toMs(avgWarm),
		MaxWarmLatencyMs:  toMs(p.warmLatencyMax),
		Buckets:           buckets,
	}
}

func (p *Provider) ensureBucketLocked(key string, spec sandbox.Spec) *specBucket {
	if b, ok := p.buckets[key]; ok {
		return b
	}
	b := &specBucket{
		key:  key,
		spec: spec,
	}
	p.buckets[key] = b
	p.bucketOrder = append(p.bucketOrder, key)
	return b
}

func (p *Provider) totalLocked() int {
	return p.idleCount + p.inUseCount + p.warmingCount + p.coldStarting + p.releasingCount
}

func (p *Provider) popOtherIdleLocked(excludeKey string) (idleInstance, bool) {
	for _, k := range p.bucketOrder {
		if k == excludeKey {
			continue
		}
		b := p.buckets[k]
		if len(b.idle) > 0 {
			inst := b.idle[0]
			copy(b.idle, b.idle[1:])
			b.idle[len(b.idle)-1] = idleInstance{}
			b.idle = b.idle[:len(b.idle)-1]
			p.idleCount--
			return inst, true
		}
	}
	return idleInstance{}, false
}

func (p *Provider) broadcastStateChangedLocked() {
	close(p.stateCh)
	p.stateCh = make(chan struct{})
}

func (p *Provider) triggerReplenish() {
	select {
	case p.replCh <- struct{}{}:
	default:
	}
}

func (p *Provider) replenishLoop() {
	defer p.wg.Done()
	for {
		select {
		case <-p.runCtx.Done():
			return
		case <-p.replCh:
			p.scheduleWarmups()
		}
	}
}

func (p *Provider) scheduleWarmups() {
	if p.minIdle <= 0 {
		return
	}
	for {
		p.mu.Lock()
		if p.closed || p.warmingCount >= p.warmWorkers {
			p.mu.Unlock()
			return
		}
		if p.maxTotal > 0 && p.totalLocked() >= p.maxTotal {
			p.mu.Unlock()
			return
		}

		target := p.pickBucketToWarmLocked()
		if target == nil {
			p.mu.Unlock()
			return
		}

		target.warming++
		p.warmingCount++
		p.wg.Add(1)
		key := target.key
		spec := target.spec
		p.mu.Unlock()

		go p.warmOne(key, spec)
	}
}

func (p *Provider) pickBucketToWarmLocked() *specBucket {
	n := len(p.bucketOrder)
	if n == 0 {
		return nil
	}
	for i := 0; i < n; i++ {
		idx := (p.replenishCursor + i) % n
		b := p.buckets[p.bucketOrder[idx]]
		if len(b.idle)+b.warming < p.minIdle {
			p.replenishCursor = (idx + 1) % n
			return b
		}
	}
	return nil
}

func (p *Provider) warmOne(key string, spec sandbox.Spec) {
	defer p.wg.Done()

	start := p.now()
	acqCtx, cancel := context.WithTimeout(p.runCtx, p.acquireTimeout)
	lease, err := p.inner.Acquire(acqCtx, spec)
	cancel()
	elapsed := p.now().Sub(start)

	if err != nil {
		p.mu.Lock()
		if b, ok := p.buckets[key]; ok && b.warming > 0 {
			b.warming--
		}
		p.warmingCount--
		p.warmErrors++
		closed := p.closed
		p.broadcastStateChangedLocked()
		p.mu.Unlock()

		p.metrics.recordWarm("error", spec.Runtime, elapsed)
		if !closed && p.runCtx.Err() == nil {
			p.logger.Warn("pool background warmup failed", "spec_key", key, "runtime", spec.Runtime, "error", err)
			p.scheduleRetryAfterBackoff()
		}
		return
	}

	p.mu.Lock()
	if b, ok := p.buckets[key]; ok && b.warming > 0 {
		b.warming--
	}
	p.warmingCount--
	if p.closed {
		p.mu.Unlock()
		relCtx, relCancel := context.WithTimeout(context.Background(), p.releaseTimeout)
		_ = p.inner.Release(relCtx, lease)
		relCancel()
		p.mu.Lock()
		p.destroyed++
		p.mu.Unlock()
		return
	}

	b := p.ensureBucketLocked(key, spec)
	b.idle = append(b.idle, idleInstance{
		lease:     lease,
		specKey:   key,
		createdAt: p.now(),
	})
	p.idleCount++
	p.warmSuccesses++
	p.lastWarmLatency = elapsed
	p.warmLatencySum += elapsed
	if elapsed > p.warmLatencyMax {
		p.warmLatencyMax = elapsed
	}
	p.broadcastStateChangedLocked()
	p.mu.Unlock()

	p.metrics.recordWarm("ok", spec.Runtime, elapsed)
	p.triggerReplenish()
}

func (p *Provider) scheduleRetryAfterBackoff() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.wg.Add(1)
	p.mu.Unlock()

	go func() {
		defer p.wg.Done()
		timer := time.NewTimer(p.replenishBackoff)
		defer timer.Stop()
		select {
		case <-p.runCtx.Done():
			return
		case <-timer.C:
			p.triggerReplenish()
		}
	}()
}
