package pool

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/sandbox"
	"github.com/KailBug/Kepler/internal/sandbox/docker"
)

type fakeManagedProvider struct {
	*fakeProvider

	metaMu     sync.Mutex
	containers map[string]sandbox.ContainerInfo
	unhealthy  map[string]error
	instanceID string
	now        func() time.Time
}

func newFakeManagedProvider(instanceID string, now func() time.Time) *fakeManagedProvider {
	return &fakeManagedProvider{
		fakeProvider: newFakeProvider(),
		containers:   make(map[string]sandbox.ContainerInfo),
		unhealthy:    make(map[string]error),
		instanceID:   instanceID,
		now:          now,
	}
}

func (f *fakeManagedProvider) Acquire(ctx context.Context, spec sandbox.Spec) (sandbox.Lease, error) {
	lease, err := f.fakeProvider.Acquire(ctx, spec)
	if err != nil {
		return sandbox.Lease{}, err
	}
	createdAt := f.now()
	lease.CreatedAt = createdAt

	f.metaMu.Lock()
	f.containers[lease.ID] = sandbox.ContainerInfo{
		ID:        lease.ID,
		Name:      lease.ID,
		State:     "running",
		CreatedAt: createdAt,
		Labels: map[string]string{
			sandbox.LabelManaged:     "true",
			sandbox.LabelPool:        "1",
			sandbox.LabelInstance:    f.instanceID,
			sandbox.LabelCreatedAtMs: fmt.Sprintf("%d", createdAt.UnixMilli()),
		},
	}
	f.metaMu.Unlock()
	return lease, nil
}

func (f *fakeManagedProvider) Release(ctx context.Context, lease sandbox.Lease) error {
	f.metaMu.Lock()
	delete(f.containers, lease.ID)
	delete(f.unhealthy, lease.ID)
	f.metaMu.Unlock()
	return f.fakeProvider.Release(ctx, lease)
}

func (f *fakeManagedProvider) ListContainers(_ context.Context, labels map[string]string) ([]sandbox.ContainerInfo, error) {
	f.metaMu.Lock()
	defer f.metaMu.Unlock()
	var out []sandbox.ContainerInfo
	for _, c := range f.containers {
		match := true
		for k, v := range labels {
			if c.Labels[k] != v {
				match = false
				break
			}
		}
		if match {
			out = append(out, c)
		}
	}
	return out, nil
}

func (f *fakeManagedProvider) CheckHealth(_ context.Context, lease sandbox.Lease) error {
	f.metaMu.Lock()
	defer f.metaMu.Unlock()
	if err, bad := f.unhealthy[lease.ID]; bad {
		return err
	}
	c, ok := f.containers[lease.ID]
	if !ok {
		return fmt.Errorf("container %s not found", lease.ID)
	}
	if c.State != "running" {
		return fmt.Errorf("container %s state=%s", lease.ID, c.State)
	}
	return nil
}

func (f *fakeManagedProvider) seedContainer(c sandbox.ContainerInfo) {
	f.metaMu.Lock()
	f.containers[c.ID] = c
	f.metaMu.Unlock()
	f.fakeProvider.mu.Lock()
	f.fakeProvider.live[c.ID] = sandbox.DefaultSpec("runc")
	f.fakeProvider.mu.Unlock()
}

func (f *fakeManagedProvider) markUnhealthy(id string, err error) {
	f.metaMu.Lock()
	f.unhealthy[id] = err
	f.metaMu.Unlock()
}

func (f *fakeManagedProvider) hasContainer(id string) bool {
	f.metaMu.Lock()
	defer f.metaMu.Unlock()
	_, ok := f.containers[id]
	return ok
}

func TestReaperStartupCleansOwnOrphansAndProtectsSiblingInstance(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	var clockMu sync.RWMutex
	clock := func() time.Time {
		clockMu.RLock()
		defer clockMu.RUnlock()
		return now
	}

	fake := newFakeManagedProvider("inst-A", clock)
	// 1. Running orphan from crashed previous inst-A (created 2m ago).
	fake.seedContainer(sandbox.ContainerInfo{
		ID:        "orphan-own-running",
		State:     "running",
		CreatedAt: now.Add(-2 * time.Minute),
		Labels: map[string]string{
			sandbox.LabelManaged:  "true",
			sandbox.LabelPool:     "1",
			sandbox.LabelInstance: "inst-A",
		},
	})
	// 2. Exited orphan from inst-A.
	fake.seedContainer(sandbox.ContainerInfo{
		ID:        "orphan-own-exited",
		State:     "exited",
		CreatedAt: now.Add(-10 * time.Second),
		Labels: map[string]string{
			sandbox.LabelManaged:  "true",
			sandbox.LabelPool:     "1",
			sandbox.LabelInstance: "inst-A",
		},
	})
	// 3. Young healthy container owned by live sibling inst-B -> MUST NOT be reaped.
	fake.seedContainer(sandbox.ContainerInfo{
		ID:        "sibling-live-young",
		State:     "running",
		CreatedAt: now.Add(-2 * time.Minute),
		Labels: map[string]string{
			sandbox.LabelManaged:  "true",
			sandbox.LabelPool:     "1",
			sandbox.LabelInstance: "inst-B",
		},
	})
	// 4. Over-age container from sibling inst-B (45m > MaxContainerAge 30m) -> MUST be reaped.
	fake.seedContainer(sandbox.ContainerInfo{
		ID:        "sibling-over-age",
		State:     "running",
		CreatedAt: now.Add(-45 * time.Minute),
		Labels: map[string]string{
			sandbox.LabelManaged:  "true",
			sandbox.LabelPool:     "1",
			sandbox.LabelInstance: "inst-B",
		},
	})

	p, err := New(fake, Options{
		InstanceID:          "inst-A",
		DisablePrewarm:      true,
		MaxContainerAge:     30 * time.Minute,
		HealthCheckInterval: -1,
		ReapInterval:        -1,
		Now:                 clock,
		Logger:              discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close(context.Background())

	if fake.hasContainer("orphan-own-running") || fake.hasContainer("orphan-own-exited") || fake.hasContainer("sibling-over-age") {
		t.Fatal("expected own orphans and over-age sibling container to be reaped on startup")
	}
	if !fake.hasContainer("sibling-live-young") {
		t.Fatal("young container owned by live sibling instance must NOT be reaped")
	}
	if st := p.Stats(); st.Reaped != 3 {
		t.Fatalf("Stats().Reaped = %d, want 3", st.Reaped)
	}
}

func TestReaperPeriodicGracePeriodAndActiveProtection(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	var clockMu sync.RWMutex
	clock := func() time.Time {
		clockMu.RLock()
		defer clockMu.RUnlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	fake := newFakeManagedProvider("inst-A", clock)
	spec := sandbox.DefaultSpec("runc")
	p, err := New(fake, Options{
		InstanceID:          "inst-A",
		MinIdle:             1,
		MaxTotal:            4,
		PrewarmSpecs:        []sandbox.Spec{spec},
		OrphanGracePeriod:   15 * time.Second,
		HealthCheckInterval: -1,
		ReapInterval:        -1,
		Now:                 clock,
		Logger:              discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close(context.Background())

	waitUntil(t, 2*time.Second, func() bool {
		return p.Stats().Idle == 1
	}, "initial idle container warmed")

	// Acquire an active container so both an inUse and an idle container exist.
	activeLease, err := p.Acquire(context.Background(), spec)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	defer p.Release(context.Background(), activeLease)

	waitUntil(t, 2*time.Second, func() bool {
		return p.Stats().Idle == 1 && p.Stats().InUse == 1
	}, "replenished idle container alongside active lease")

	// Seed a brand-new untracked container (simulating an in-flight docker run just 2s old).
	advance(2 * time.Second)
	fake.seedContainer(sandbox.ContainerInfo{
		ID:        "fresh-untracked",
		State:     "running",
		CreatedAt: clock(),
		Labels: map[string]string{
			sandbox.LabelManaged:  "true",
			sandbox.LabelPool:     "1",
			sandbox.LabelInstance: "inst-A",
		},
	})

	// Within OrphanGracePeriod (15s), ReapOrphans must NOT reap fresh-untracked or active/idle containers.
	advance(5 * time.Second)
	rep, err := p.ReapOrphans(context.Background())
	if err != nil {
		t.Fatalf("ReapOrphans(within grace): %v", err)
	}
	if rep.Reaped != 0 || !fake.hasContainer("fresh-untracked") {
		t.Fatalf("expected 0 reaped within grace period, got %+v", rep)
	}

	// Past OrphanGracePeriod, fresh-untracked is reaped while tracked idle & inUse containers remain safe.
	advance(20 * time.Second)
	rep, err = p.ReapOrphans(context.Background())
	if err != nil {
		t.Fatalf("ReapOrphans(past grace): %v", err)
	}
	if rep.Reaped != 1 || fake.hasContainer("fresh-untracked") {
		t.Fatalf("expected fresh-untracked to be reaped past grace period, got %+v", rep)
	}
	if !fake.hasContainer(activeLease.ID) || p.Stats().Idle != 1 || p.Stats().InUse != 1 {
		t.Fatalf("tracked active/idle containers were unexpectedly affected: stats=%+v", p.Stats())
	}
}

func TestIdleMaxAgeRotationOnMaintenanceAndAcquire(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	var clockMu sync.RWMutex
	clock := func() time.Time {
		clockMu.RLock()
		defer clockMu.RUnlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	fake := newFakeManagedProvider("inst-rot", clock)
	spec := sandbox.DefaultSpec("runc")
	p, err := New(fake, Options{
		InstanceID:          "inst-rot",
		MinIdle:             2,
		MaxTotal:            4,
		PrewarmSpecs:        []sandbox.Spec{spec},
		MaxIdleAge:          5 * time.Minute,
		HealthCheckInterval: -1,
		ReapInterval:        -1,
		Now:                 clock,
		Logger:              discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close(context.Background())

	waitUntil(t, 2*time.Second, func() bool {
		return p.Stats().Idle == 2
	}, "prewarm 2 idle containers")

	firstGen := p.snapshotTrackedIDs()

	// Advance past MaxIdleAge -> MaintainIdle rotates both expired containers and replenisher replaces them.
	advance(6 * time.Minute)
	rep := p.MaintainIdle(context.Background())
	if rep.Rotated != 2 {
		t.Fatalf("MaintainIdle rotated = %d, want 2", rep.Rotated)
	}
	for _, oldID := range firstGen {
		if fake.hasContainer(oldID) {
			t.Fatalf("expired container %s was not destroyed", oldID)
		}
	}
	waitUntil(t, 2*time.Second, func() bool {
		return p.Stats().Idle == 2 && p.Stats().Warming == 0
	}, "replenish 2 fresh containers after rotation")

	secondGen := p.snapshotTrackedIDs()
	// Advance again WITHOUT calling MaintainIdle -> Acquire itself must reject stale idle containers!
	advance(6 * time.Minute)
	freshLease, err := p.Acquire(context.Background(), spec)
	if err != nil {
		t.Fatalf("Acquire after TTL expiry: %v", err)
	}
	defer p.Release(context.Background(), freshLease)

	for _, staleID := range secondGen {
		if freshLease.ID == staleID {
			t.Fatalf("Acquire handed out expired idle container %s", staleID)
		}
	}
	if st := p.Stats(); st.Rotated < 4 {
		t.Fatalf("expected Rotated >= 4 (2 maintenance + 2 acquire-time), got %d", st.Rotated)
	}
}

func TestIdleHealthCheckEvictsUnhealthyAndReplenishes(t *testing.T) {
	now := time.Now()
	fake := newFakeManagedProvider("inst-hc", func() time.Time { return now })
	spec := sandbox.DefaultSpec("runc")

	p, err := New(fake, Options{
		InstanceID:           "inst-hc",
		MinIdle:              2,
		MaxTotal:             4,
		PrewarmSpecs:         []sandbox.Spec{spec},
		HealthCheckInterval:  -1,
		ReapInterval:         -1,
		HealthCheckOnAcquire: true,
		Now:                  func() time.Time { return now },
		Logger:               discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close(context.Background())

	waitUntil(t, 2*time.Second, func() bool {
		return p.Stats().Idle == 2 && p.Stats().Warming == 0
	}, "prewarm 2 idle containers")

	ids := p.snapshotTrackedIDs()
	if len(ids) != 2 {
		t.Fatalf("expected 2 idle IDs, got %v", ids)
	}

	// 1. Mark one idle container unhealthy -> MaintainIdle evicts it and replenisher warms a replacement.
	badID := ids[0]
	fake.markUnhealthy(badID, errors.New("container exited"))
	rep := p.MaintainIdle(context.Background())
	if rep.Checked != 2 || rep.Unhealthy != 1 {
		t.Fatalf("MaintainIdle = %+v, want Checked=2 Unhealthy=1", rep)
	}
	if fake.hasContainer(badID) {
		t.Fatalf("unhealthy container %s was not removed", badID)
	}
	waitUntil(t, 2*time.Second, func() bool {
		return p.Stats().Idle == 2 && p.Stats().Warming == 0
	}, "replenish replacement after unhealthy eviction")

	// 2. Mark ALL current idle containers unhealthy -> HealthCheckOnAcquire skips them and returns a healthy one.
	currentIDs := p.snapshotTrackedIDs()
	for _, id := range currentIDs {
		fake.markUnhealthy(id, errors.New("oom killed"))
	}
	lease, err := p.Acquire(context.Background(), spec)
	if err != nil {
		t.Fatalf("Acquire with unhealthy idle containers: %v", err)
	}
	defer p.Release(context.Background(), lease)

	for _, id := range currentIDs {
		if lease.ID == id {
			t.Fatalf("Acquire returned unhealthy container %s", id)
		}
	}
	if st := p.Stats(); st.Unhealthy < 3 {
		t.Fatalf("expected Unhealthy >= 3, got %d", st.Unhealthy)
	}
}

// TestDockerPoolReaperKillAndRestart verifies real Docker label tagging, idle health checks,
// and crash-restart orphan reaping against a live Docker daemon.
//
// Example:
//
//	KEPLER_TEST_DOCKER_CMD="wsl -e docker" go test -v -run TestDockerPoolReaperKillAndRestart ./internal/sandbox/pool
func TestDockerPoolReaperKillAndRestart(t *testing.T) {
	dockerCmd := strings.TrimSpace(os.Getenv("KEPLER_TEST_DOCKER_CMD"))
	if dockerCmd == "" {
		t.Skip("set KEPLER_TEST_DOCKER_CMD (e.g. 'wsl -e docker' or 'docker') to run real Docker Reaper tests")
	}

	ctx := context.Background()
	instanceID := fmt.Sprintf("reaper-test-%d", time.Now().UnixNano())
	spec := sandbox.DefaultSpec("runc")

	// 1. Start Pool #1 -> creates 2 labeled containers (kepler.pool=1, kepler.instance=<instanceID>).
	dp1 := docker.New(docker.Options{
		CommandPrefix:  docker.ParseCommandPrefix(dockerCmd),
		DefaultRuntime: "runc",
		Labels:         sandbox.PoolLabels(instanceID),
	})
	// Simulate crash by acquiring two containers directly through dp1 (the exact same Docker provider
	// backing Pool #1) and NOT calling Release/Close, leaving two running orphan containers behind.
	orphan1, err := dp1.Acquire(ctx, spec)
	if err != nil {
		t.Fatalf("dp1.Acquire(orphan1): %v", err)
	}
	orphan2, err := dp1.Acquire(ctx, spec)
	if err != nil {
		_ = dp1.Release(ctx, orphan1)
		t.Fatalf("dp1.Acquire(orphan2): %v", err)
	}
	t.Cleanup(func() {
		_ = dp1.Release(context.Background(), orphan1)
		_ = dp1.Release(context.Background(), orphan2)
	})

	// Confirm both leaked containers exist and pass CheckHealth before restart.
	listed, err := dp1.ListContainers(ctx, sandbox.PoolLabels(instanceID))
	if err != nil || len(listed) != 2 {
		t.Fatalf("expected 2 leaked containers before restart, got %d (err=%v)", len(listed), err)
	}
	if err := dp1.CheckHealth(ctx, orphan1); err != nil {
		t.Fatalf("CheckHealth(orphan1): %v", err)
	}

	// Small gap so pool #2's startedAt is strictly after the leaked containers' kepler.created_at_ms.
	time.Sleep(10 * time.Millisecond)

	// 2. Restart as Pool #2 with the same InstanceID -> startup Reaper MUST reap both leaked containers
	//    and then prewarm 1 fresh healthy idle container.
	dp2 := docker.New(docker.Options{
		CommandPrefix:  docker.ParseCommandPrefix(dockerCmd),
		DefaultRuntime: "runc",
		Labels:         sandbox.PoolLabels(instanceID),
	})
	pool2, err := New(dp2, Options{
		InstanceID:          instanceID,
		MinIdle:             1,
		MaxTotal:            2,
		PrewarmSpecs:        []sandbox.Spec{spec},
		HealthCheckInterval: -1,
		ReapInterval:        -1,
		Logger:              discardLogger(),
	})
	if err != nil {
		t.Fatalf("New(pool2): %v", err)
	}
	t.Cleanup(func() { _ = pool2.Close(context.Background()) })

	if st := pool2.Stats(); st.Reaped != 2 {
		t.Fatalf("pool2 startup Reaped = %d, want 2", st.Reaped)
	}

	// Wait for pool2's fresh idle container to be ready.
	waitUntil(t, 15*time.Second, func() bool {
		return pool2.Stats().Idle == 1 && pool2.Stats().Warming == 0
	}, "pool2 warms 1 fresh container")

	// Verify old orphans are gone and only pool2's new container exists.
	afterList, err := dp2.ListContainers(ctx, sandbox.PoolLabels(instanceID))
	if err != nil || len(afterList) != 1 {
		t.Fatalf("expected exactly 1 fresh container after startup reap, got %d (%+v, err=%v)", len(afterList), afterList, err)
	}
	freshID := afterList[0].ID
	if freshID == orphan1.ID || freshID == orphan2.ID {
		t.Fatalf("leaked orphan container %s survived restart!", freshID)
	}

	// 3. Kill the fresh idle container externally -> MaintainIdle detects unhealthy container and replaces it!
	if err := dp2.Release(ctx, sandbox.Lease{ID: freshID}); err != nil {
		t.Fatalf("externally kill fresh idle container: %v", err)
	}
	hcReport := pool2.MaintainIdle(ctx)
	if hcReport.Unhealthy != 1 {
		t.Fatalf("MaintainIdle after external kill = %+v, want Unhealthy=1", hcReport)
	}
	waitUntil(t, 15*time.Second, func() bool {
		return pool2.Stats().Idle == 1 && pool2.Stats().Warming == 0
	}, "pool2 replenishes replacement after health check eviction")

	// 4. Clean Close destroys the replacement container -> 0 leftover containers.
	if err := pool2.Close(ctx); err != nil {
		t.Fatalf("pool2.Close: %v", err)
	}
	finalList, err := dp2.ListContainers(ctx, sandbox.PoolLabels(instanceID))
	if err != nil || len(finalList) != 0 {
		t.Fatalf("expected 0 containers after Close, got %d (%+v, err=%v)", len(finalList), finalList, err)
	}
}
