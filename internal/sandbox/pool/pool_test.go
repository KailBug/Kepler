package pool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/sandbox"
)

type fakeProvider struct {
	acquireDelay time.Duration
	releaseDelay time.Duration
	failFirst    atomic.Int64

	nextID atomic.Int64

	mu              sync.Mutex
	live            map[string]sandbox.Spec
	released        map[string]int
	maxLive         int
	execCount       int
	syncCount       int
	acquireStarted  chan struct{}
	acquireUnblock  chan struct{}
	blockNextAcq    atomic.Bool
}

func newFakeProvider() *fakeProvider {
	return &fakeProvider{
		live:     make(map[string]sandbox.Spec),
		released: make(map[string]int),
	}
}

func (f *fakeProvider) Acquire(ctx context.Context, spec sandbox.Spec) (sandbox.Lease, error) {
	if f.blockNextAcq.CompareAndSwap(true, false) {
		if f.acquireStarted != nil {
			select {
			case f.acquireStarted <- struct{}{}:
			default:
			}
		}
		if f.acquireUnblock != nil {
			select {
			case <-f.acquireUnblock:
			case <-ctx.Done():
				return sandbox.Lease{}, ctx.Err()
			}
		}
	}

	if f.acquireDelay > 0 {
		timer := time.NewTimer(f.acquireDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return sandbox.Lease{}, ctx.Err()
		case <-timer.C:
		}
	}
	if err := ctx.Err(); err != nil {
		return sandbox.Lease{}, err
	}
	if f.failFirst.Add(-1) >= 0 {
		return sandbox.Lease{}, errors.New("injected transient acquire failure")
	}

	id := fmt.Sprintf("sb-%d", f.nextID.Add(1))
	f.mu.Lock()
	f.live[id] = spec
	if len(f.live) > f.maxLive {
		f.maxLive = len(f.live)
	}
	f.mu.Unlock()

	return sandbox.Lease{
		ID:        id,
		Runtime:   spec.Runtime,
		CreatedAt: time.Now(),
	}, nil
}

func (f *fakeProvider) Exec(_ context.Context, lease sandbox.Lease, _ sandbox.ExecRequest) (sandbox.ExecResult, error) {
	f.mu.Lock()
	_, ok := f.live[lease.ID]
	f.execCount++
	f.mu.Unlock()
	if !ok {
		return sandbox.ExecResult{ExitCode: 1}, fmt.Errorf("exec on unknown or released lease %q", lease.ID)
	}
	return sandbox.ExecResult{ExitCode: 0, Stdout: "ok:" + lease.ID}, nil
}

func (f *fakeProvider) SyncWorkspace(_ context.Context, lease sandbox.Lease, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.live[lease.ID]; !ok {
		return fmt.Errorf("sync on unknown or released lease %q", lease.ID)
	}
	f.syncCount++
	return nil
}

func (f *fakeProvider) Release(_ context.Context, lease sandbox.Lease) error {
	if f.releaseDelay > 0 {
		time.Sleep(f.releaseDelay)
	}
	f.mu.Lock()
	delete(f.live, lease.ID)
	f.released[lease.ID]++
	f.mu.Unlock()
	return nil
}

func (f *fakeProvider) liveCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.live)
}

func (f *fakeProvider) maxLiveObserved() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxLive
}

func (f *fakeProvider) releaseCount(id string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.released[id]
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, msg)
}

func TestNewValidation(t *testing.T) {
	if _, err := New(nil, Options{}); err == nil {
		t.Fatal("expected error when inner provider is nil")
	}
}

func TestSpecKeyDeterminismAndIsolation(t *testing.T) {
	base := sandbox.DefaultSpec("runc")
	if SpecKey(base) != SpecKey(sandbox.DefaultSpec("runc")) {
		t.Fatal("SpecKey must be deterministic for identical specs")
	}

	variants := []sandbox.Spec{
		func() sandbox.Spec { s := base; s.Runtime = "runsc"; return s }(),
		func() sandbox.Spec { s := base; s.Image = "python:3.11-alpine"; return s }(),
		func() sandbox.Spec { s := base; s.NetworkMode = "bridge"; return s }(),
		func() sandbox.Spec { s := base; s.ReadOnly = false; return s }(),
		func() sandbox.Spec { s := base; s.MemoryMB = 512; return s }(),
		func() sandbox.Spec { s := base; s.CPUMilli = 1000; return s }(),
		func() sandbox.Spec { s := base; s.PIDsLimit = 128; return s }(),
		func() sandbox.Spec { s := base; s.TmpfsMB = 128; return s }(),
	}
	baseKey := SpecKey(base)
	for i, v := range variants {
		if SpecKey(v) == baseKey {
			t.Fatalf("variant %d (%+v) collided with base SpecKey %s", i, v, baseKey)
		}
	}
}

func TestPoolPrewarmWatermarksHitAndUseOnceBurn(t *testing.T) {
	fake := newFakeProvider()
	fake.acquireDelay = 5 * time.Millisecond

	spec := sandbox.DefaultSpec("runc")
	p, err := New(fake, Options{
		MinIdle:      3,
		MaxTotal:     6,
		PrewarmSpecs: []sandbox.Spec{spec},
		WarmWorkers:  3,
		Logger:       discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = p.Close(context.Background()) })

	// 1. Background pre-warming fills bucket to MinIdle=3.
	waitUntil(t, 2*time.Second, func() bool {
		st := p.Stats()
		return st.Idle == 3 && st.Warming == 0 && st.Total == 3
	}, "initial prewarm to MinIdle=3")

	if got := fake.liveCount(); got != 3 {
		t.Fatalf("fake liveCount = %d, want 3", got)
	}

	// 2. Acquire hits warm idle instance immediately, delegates Exec & SyncWorkspace.
	lease1, err := p.Acquire(context.Background(), spec)
	if err != nil {
		t.Fatalf("Acquire(1): %v", err)
	}
	if res, err := p.Exec(context.Background(), lease1, sandbox.ExecRequest{Command: []string{"echo"}}); err != nil || res.Stdout != "ok:"+lease1.ID {
		t.Fatalf("Exec: res=%+v err=%v", res, err)
	}
	if err := p.SyncWorkspace(context.Background(), lease1, t.TempDir()); err != nil {
		t.Fatalf("SyncWorkspace: %v", err)
	}

	st := p.Stats()
	if st.Hits != 1 || st.Misses != 0 || st.InUse != 1 {
		t.Fatalf("expected 1 hit / 0 miss / 1 inUse, got %+v", st)
	}

	// Replenisher brings idle back up to MinIdle=3 even while lease1 is still in use.
	waitUntil(t, 2*time.Second, func() bool {
		st := p.Stats()
		return st.Idle == 3 && st.InUse == 1 && st.Total == 4
	}, "replenish while lease1 in use")

	// 3. Release destroys lease1 (use-once-burn); repeated Release is idempotent.
	if err := p.Release(context.Background(), lease1); err != nil {
		t.Fatalf("Release(1): %v", err)
	}
	if err := p.Release(context.Background(), lease1); err != nil {
		t.Fatalf("Release(1) duplicate: %v", err)
	}
	waitUntil(t, 2*time.Second, func() bool {
		return fake.releaseCount(lease1.ID) == 1 && p.Stats().Releasing == 0
	}, "lease1 destroyed once")

	// 4. Subsequent Acquires never return a previously used lease ID.
	seen := map[string]bool{lease1.ID: true}
	for i := 0; i < 4; i++ {
		l, err := p.Acquire(context.Background(), spec)
		if err != nil {
			t.Fatalf("Acquire(%d): %v", i+2, err)
		}
		if seen[l.ID] {
			t.Fatalf("pool reused previously acquired lease %q", l.ID)
		}
		seen[l.ID] = true
		if err := p.Release(context.Background(), l); err != nil {
			t.Fatalf("Release(%d): %v", i+2, err)
		}
	}

	// Pool settles cleanly back to MinIdle=3 idle containers.
	waitUntil(t, 2*time.Second, func() bool {
		st := p.Stats()
		return st.Idle == 3 && st.InUse == 0 && st.Warming == 0 && st.Releasing == 0
	}, "settle back to MinIdle=3")
}

func TestPoolColdFallbackAndMultiBucketIsolation(t *testing.T) {
	fake := newFakeProvider()
	specRunc := sandbox.DefaultSpec("runc")
	specRunsc := sandbox.DefaultSpec("runsc")

	p, err := New(fake, Options{
		MinIdle:      2,
		MaxTotal:     8,
		PrewarmSpecs: []sandbox.Spec{specRunc},
		SyncRelease:  true,
		Logger:       discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = p.Close(context.Background()) })

	waitUntil(t, 2*time.Second, func() bool {
		return p.Stats().Idle == 2
	}, "runc prewarmed to 2")

	// Burst 4 concurrent runc acquires: 2 hits + 2 cold fallbacks.
	var leases []sandbox.Lease
	for i := 0; i < 4; i++ {
		l, err := p.Acquire(context.Background(), specRunc)
		if err != nil {
			t.Fatalf("Acquire runc #%d: %v", i, err)
		}
		if l.Runtime != "runc" {
			t.Fatalf("expected runtime runc, got %q", l.Runtime)
		}
		leases = append(leases, l)
	}
	st := p.Stats()
	if st.Hits != 2 || st.Misses != 2 {
		t.Fatalf("expected 2 hits + 2 misses, got hits=%d misses=%d", st.Hits, st.Misses)
	}

	// Acquiring a different Spec (runsc) must cold-start a runsc container, never returning runc.
	lRunsc, err := p.Acquire(context.Background(), specRunsc)
	if err != nil {
		t.Fatalf("Acquire runsc: %v", err)
	}
	if lRunsc.Runtime != "runsc" {
		t.Fatalf("expected runtime runsc, got %q", lRunsc.Runtime)
	}
	leases = append(leases, lRunsc)

	for _, l := range leases {
		if err := p.Release(context.Background(), l); err != nil {
			t.Fatalf("Release(%s): %v", l.ID, err)
		}
	}

	// Both runc and runsc buckets now replenish up to MinIdle=2 each (total 4 idle).
	waitUntil(t, 2*time.Second, func() bool {
		st := p.Stats()
		return len(st.Buckets) == 2 && st.Idle == 4 && st.Warming == 0
	}, "both runc and runsc buckets warmed to 2 each")
}

func TestPoolMaxTotalCapBackpressureAndCrossBucketEviction(t *testing.T) {
	fake := newFakeProvider()
	specRunc := sandbox.DefaultSpec("runc")
	specRunsc := sandbox.DefaultSpec("runsc")

	p, err := New(fake, Options{
		MinIdle:      2,
		MaxTotal:     2,
		PrewarmSpecs: []sandbox.Spec{specRunc},
		SyncRelease:  true,
		Logger:       discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = p.Close(context.Background()) })

	waitUntil(t, 2*time.Second, func() bool {
		return p.Stats().Idle == 2 && p.Stats().Total == 2
	}, "runc fills MaxTotal=2 idle slots")

	// Cross-bucket eviction: requesting runsc when all 2 slots are runc idle must evict 1 runc and succeed.
	lRunsc, err := p.Acquire(context.Background(), specRunsc)
	if err != nil {
		t.Fatalf("Acquire(runsc) with cross-bucket eviction: %v", err)
	}
	if lRunsc.Runtime != "runsc" {
		t.Fatalf("expected runsc, got %q", lRunsc.Runtime)
	}
	// Take the remaining idle runc slot -> now 2/2 slots are InUse.
	lRunc, err := p.Acquire(context.Background(), specRunc)
	if err != nil {
		t.Fatalf("Acquire(runc): %v", err)
	}

	// 3rd Acquire must respect MaxTotal=2 and fail with ErrPoolExhausted + DeadlineExceeded on timeout.
	shortCtx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	_, err = p.Acquire(shortCtx, specRunc)
	cancel()
	if !errors.Is(err, ErrPoolExhausted) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected ErrPoolExhausted wrapping DeadlineExceeded, got %v", err)
	}

	// Blocked Acquire wakes up and succeeds as soon as a lease is released.
	waiterDone := make(chan sandbox.Lease, 1)
	waiterErr := make(chan error, 1)
	go func() {
		waitCtx, wCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer wCancel()
		l, err := p.Acquire(waitCtx, specRunc)
		if err != nil {
			waiterErr <- err
			return
		}
		waiterDone <- l
	}()

	time.Sleep(30 * time.Millisecond)
	if err := p.Release(context.Background(), lRunc); err != nil {
		t.Fatalf("Release(lRunc): %v", err)
	}

	var l3 sandbox.Lease
	select {
	case err := <-waiterErr:
		t.Fatalf("blocked Acquire failed: %v", err)
	case l3 = <-waiterDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for blocked Acquire to wake after Release")
	}

	_ = p.Release(context.Background(), lRunsc)
	_ = p.Release(context.Background(), l3)

	if maxLive := fake.maxLiveObserved(); maxLive > 2 {
		t.Fatalf("MaxTotal=2 violated: observed %d simultaneous live containers", maxLive)
	}
}

func TestPoolWarmupFailureBackoffAndRecovery(t *testing.T) {
	fake := newFakeProvider()
	fake.failFirst.Store(2)

	spec := sandbox.DefaultSpec("runc")
	p, err := New(fake, Options{
		MinIdle:          2,
		MaxTotal:         4,
		PrewarmSpecs:     []sandbox.Spec{spec},
		WarmWorkers:      1,
		ReplenishBackoff: 15 * time.Millisecond,
		Logger:           discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = p.Close(context.Background()) })

	waitUntil(t, 2*time.Second, func() bool {
		st := p.Stats()
		return st.Idle == 2 && st.WarmErrors >= 2 && st.WarmSuccesses >= 2
	}, "recover to MinIdle=2 after transient warmup failures")
}

func TestPoolConcurrentStressAndZeroLeaks(t *testing.T) {
	fake := newFakeProvider()
	fake.acquireDelay = 3 * time.Millisecond
	fake.releaseDelay = 2 * time.Millisecond

	specA := sandbox.DefaultSpec("runc")
	specB := sandbox.DefaultSpec("runsc")
	const maxTotal = 6

	p, err := New(fake, Options{
		MinIdle:      2,
		MaxTotal:     maxTotal,
		PrewarmSpecs: []sandbox.Spec{specA, specB},
		WarmWorkers:  3,
		Logger:       discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	var (
		usedMu  sync.Mutex
		usedIDs = make(map[string]bool)
		errCh   = make(chan error, 32)
		wg      sync.WaitGroup
	)
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			spec := specA
			if worker%2 == 1 {
				spec = specB
			}
			for iter := 0; iter < 8; iter++ {
				acqCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				lease, err := p.Acquire(acqCtx, spec)
				cancel()
				if err != nil {
					errCh <- fmt.Errorf("worker %d iter %d Acquire: %w", worker, iter, err)
					return
				}
				if lease.Runtime != spec.Runtime {
					errCh <- fmt.Errorf("worker %d got runtime %q, want %q", worker, lease.Runtime, spec.Runtime)
					_ = p.Release(context.Background(), lease)
					return
				}
				usedMu.Lock()
				if usedIDs[lease.ID] {
					usedMu.Unlock()
					errCh <- fmt.Errorf("lease %q was reused", lease.ID)
					_ = p.Release(context.Background(), lease)
					return
				}
				usedIDs[lease.ID] = true
				usedMu.Unlock()

				if _, err := p.Exec(context.Background(), lease, sandbox.ExecRequest{Command: []string{"true"}}); err != nil {
					errCh <- fmt.Errorf("worker %d iter %d Exec: %w", worker, iter, err)
					_ = p.Release(context.Background(), lease)
					return
				}
				if err := p.Release(context.Background(), lease); err != nil {
					errCh <- fmt.Errorf("worker %d iter %d Release: %w", worker, iter, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	if maxLive := fake.maxLiveObserved(); maxLive > maxTotal {
		t.Fatalf("MaxTotal=%d violated under concurrent stress: maxLive=%d", maxTotal, maxLive)
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Close(closeCtx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	st := p.Stats()
	if st.Idle != 0 || st.InUse != 0 || st.Warming != 0 || st.Releasing != 0 || fake.liveCount() != 0 {
		t.Fatalf("leaked resources after Close: stats=%+v fake.live=%d", st, fake.liveCount())
	}
}

func TestPoolCloseDestroysIdleAndInFlightWarmupsAndUnblocksWaiters(t *testing.T) {
	fake := newFakeProvider()
	fake.acquireStarted = make(chan struct{}, 4)
	fake.acquireUnblock = make(chan struct{}, 1)
	fake.blockNextAcq.Store(true)

	spec := sandbox.DefaultSpec("runc")
	p, err := New(fake, Options{
		MinIdle:      2,
		MaxTotal:     2,
		PrewarmSpecs: []sandbox.Spec{spec},
		WarmWorkers:  1,
		Logger:       discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Wait until background warmup #1 enters inner.Acquire, unblock it, and wait for idle == 1.
	select {
	case <-fake.acquireStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for background warmup #1 to enter inner.Acquire")
	}

	// Re-arm blockNextAcq before sending 1 token so warmup #2 stays blocked until Close cancels runCtx.
	fake.blockNextAcq.Store(true)
	fake.acquireUnblock <- struct{}{}

	waitUntil(t, 2*time.Second, func() bool {
		return p.Stats().Idle == 1
	}, "warmup #1 becomes idle")
	select {
	case <-fake.acquireStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for background warmup #2 to block inside inner.Acquire")
	}

	// Close must cancel runCtx (unblocking warmup #2) and destroy idle #1 with zero leaks.
	closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := p.Close(closeCtx); err != nil {
		t.Fatalf("Close(1): %v", err)
	}
	// Double Close must be idempotent.
	if err := p.Close(closeCtx); err != nil {
		t.Fatalf("Close(2): %v", err)
	}

	if _, err := p.Acquire(context.Background(), spec); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("Acquire after Close = %v, want ErrPoolClosed", err)
	}
	if fake.liveCount() != 0 {
		t.Fatalf("expected 0 live containers after Close, got %d", fake.liveCount())
	}

	// Verify a foreground Acquire waiting at MaxTotal unblocks with ErrPoolClosed when Close runs.
	fake2 := newFakeProvider()
	p2, err := New(fake2, Options{
		DisablePrewarm: true,
		MaxTotal:       1,
		SyncRelease:    true,
		Logger:         discardLogger(),
	})
	if err != nil {
		t.Fatalf("New(p2): %v", err)
	}
	held, err := p2.Acquire(context.Background(), spec)
	if err != nil {
		t.Fatalf("Acquire held: %v", err)
	}
	waitErr := make(chan error, 1)
	go func() {
		_, err := p2.Acquire(context.Background(), spec)
		waitErr <- err
	}()
	time.Sleep(30 * time.Millisecond)
	_ = p2.Close(context.Background())

	select {
	case err := <-waitErr:
		if !errors.Is(err, ErrPoolClosed) {
			t.Fatalf("blocked Acquire on Close got %v, want ErrPoolClosed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked Acquire did not unblock on Close")
	}
	// Releasing a lease that was held across Close must still destroy cleanly without panicking.
	if err := p2.Release(context.Background(), held); err != nil {
		t.Fatalf("Release after Close: %v", err)
	}
	if fake2.liveCount() != 0 {
		t.Fatalf("expected 0 live containers in fake2 after Release, got %d", fake2.liveCount())
	}
}
