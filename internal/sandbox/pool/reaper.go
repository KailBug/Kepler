package pool

import (
	"context"
	"strings"
	"time"

	"github.com/KailBug/Kepler/internal/sandbox"
)

const (
	defaultMaxIdleAge          = 10 * time.Minute
	defaultMaxContainerAge     = 30 * time.Minute
	defaultOrphanGracePeriod   = 15 * time.Second
	defaultHealthCheckInterval = 30 * time.Second
	defaultHealthCheckTimeout  = 5 * time.Second
	defaultReapInterval        = 30 * time.Second
	defaultStartupReapTimeout  = 10 * time.Second
)

// ReapReport summarizes one execution of ReapOrphans.
type ReapReport struct {
	Scanned int
	Reaped  int
	Errors  int
}

// MaintenanceReport summarizes one execution of MaintainIdle (TTL rotation + health checks).
type MaintenanceReport struct {
	Rotated   int
	Unhealthy int
	Checked   int
}

// ReapOrphans scans container labels via ContainerLister and destroys leaked orphan
// or over-age containers belonging to the Warm Pool.
func (p *Provider) ReapOrphans(ctx context.Context) (ReapReport, error) {
	return p.reapOrphans(ctx, false, false)
}

func (p *Provider) reapOrphans(ctx context.Context, startup, closing bool) (ReapReport, error) {
	if p.lister == nil {
		return ReapReport{}, nil
	}

	filter := map[string]string{
		sandbox.LabelManaged: "true",
		sandbox.LabelPool:    "1",
	}
	containers, err := p.lister.ListContainers(ctx, filter)
	if err != nil {
		return ReapReport{}, err
	}

	tracked := p.snapshotTrackedIDs()
	now := p.now()
	report := ReapReport{Scanned: len(containers)}

	for _, c := range containers {
		if c.ID == "" {
			continue
		}
		if isTrackedContainer(tracked, c.ID, c.Name) {
			continue
		}
		reason, reap := p.shouldReapContainer(c, now, startup, closing)
		if !reap {
			continue
		}

		relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.releaseTimeout)
		err := p.inner.Release(relCtx, sandbox.Lease{ID: c.ID})
		cancel()
		if err != nil {
			report.Errors++
			p.logger.Warn("sandbox reaper failed to remove container",
				"container_id", c.ID,
				"name", c.Name,
				"reason", reason,
				"error", err,
			)
			continue
		}

		report.Reaped++
		p.mu.Lock()
		p.reaped++
		p.destroyed++
		p.mu.Unlock()
		p.metrics.recordReap("orphan")
		p.logger.Info("sandbox reaper removed leaked/expired container",
			"container_id", c.ID,
			"name", c.Name,
			"instance", c.Labels[sandbox.LabelInstance],
			"state", c.State,
			"reason", reason,
		)
	}
	return report, nil
}

func (p *Provider) shouldReapContainer(c sandbox.ContainerInfo, now time.Time, startup, closing bool) (string, bool) {
	cInst := strings.TrimSpace(c.Labels[sandbox.LabelInstance])
	sameInstance := p.instanceID != "" && cInst == p.instanceID
	hasCreated := !c.CreatedAt.IsZero()
	var age time.Duration
	if hasCreated {
		age = now.Sub(c.CreatedAt)
	}

	if closing && sameInstance {
		return "close_orphan", true
	}

	if startup && (sameInstance || p.reapAllOnStart) {
		if !hasCreated || c.CreatedAt.Before(p.startedAt) || (c.State != "" && c.State != "running") {
			return "startup_orphan", true
		}
	}

	if sameInstance {
		if c.State != "" && c.State != "running" {
			return "stopped_orphan", true
		}
		if hasCreated && c.CreatedAt.Before(p.startedAt) {
			return "crashed_instance_orphan", true
		}
		if hasCreated && p.orphanGracePeriod >= 0 && age >= p.orphanGracePeriod {
			return "untracked_orphan", true
		}
	}

	if p.maxContainerAge > 0 && hasCreated && age >= p.maxContainerAge {
		return "max_container_age", true
	}
	return "", false
}

// MaintainIdle rotates idle containers exceeding MaxIdleAge and probes remaining idle containers
// using HealthChecker, destroying any unhealthy instances and triggering replenishment.
func (p *Provider) MaintainIdle(ctx context.Context) MaintenanceReport {
	var report MaintenanceReport
	now := p.now()

	// Phase 1: MaxIdleAge TTL rotation under lock (destroy outside lock).
	var expired []idleInstance
	var candidates []idleInstance

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return report
	}
	for _, b := range p.buckets {
		kept := b.idle[:0]
		for _, inst := range b.idle {
			if p.maxIdleAge > 0 && now.Sub(inst.createdAt) >= p.maxIdleAge {
				expired = append(expired, inst)
				p.idleCount--
				p.releasingCount++
				p.releasingIDs[inst.lease.ID] = struct{}{}
				p.rotated++
			} else {
				kept = append(kept, inst)
				candidates = append(candidates, inst)
			}
		}
		clear(b.idle[len(kept):])
		b.idle = kept
	}
	p.mu.Unlock()

	if len(expired) > 0 {
		report.Rotated = len(expired)
		for _, inst := range expired {
			p.metrics.recordReap("rotated")
			p.destroyTrackedRelease(ctx, inst.lease, "idle_max_age")
		}
		p.triggerReplenish()
	}

	// Phase 2: Health check remaining idle containers outside lock.
	if p.healthChecker == nil || len(candidates) == 0 {
		return report
	}

	for _, cand := range candidates {
		if ctx.Err() != nil {
			break
		}
		report.Checked++
		hcCtx, cancel := context.WithTimeout(ctx, p.healthCheckTimeout)
		err := p.healthChecker.CheckHealth(hcCtx, cand.lease)
		cancel()
		if err == nil {
			continue
		}

		// Re-check under lock: only remove if still sitting in the idle bucket (not already acquired).
		removed := false
		p.mu.Lock()
		if !p.closed {
			if b, ok := p.buckets[cand.specKey]; ok {
				for i, inst := range b.idle {
					if inst.lease.ID == cand.lease.ID {
						copy(b.idle[i:], b.idle[i+1:])
						b.idle[len(b.idle)-1] = idleInstance{}
						b.idle = b.idle[:len(b.idle)-1]
						p.idleCount--
						p.releasingCount++
						p.releasingIDs[cand.lease.ID] = struct{}{}
						p.unhealthy++
						removed = true
						break
					}
				}
			}
		}
		p.mu.Unlock()

		if removed {
			report.Unhealthy++
			p.metrics.recordReap("unhealthy")
			p.logger.Warn("removing unhealthy idle sandbox container",
				"lease_id", cand.lease.ID,
				"spec_key", cand.specKey,
				"error", err,
			)
			p.destroyTrackedRelease(ctx, cand.lease, "unhealthy_idle")
			p.triggerReplenish()
		}
	}

	return report
}

func (p *Provider) destroyTrackedRelease(ctx context.Context, lease sandbox.Lease, reason string) {
	relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.releaseTimeout)
	err := p.inner.Release(relCtx, lease)
	cancel()
	if err != nil {
		p.logger.Warn("pool maintenance release failed", "lease_id", lease.ID, "reason", reason, "error", err)
	}

	p.mu.Lock()
	delete(p.releasingIDs, lease.ID)
	p.releasingCount--
	p.destroyed++
	p.broadcastStateChangedLocked()
	p.mu.Unlock()
}

func (p *Provider) snapshotTrackedIDs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()

	ids := make([]string, 0, p.idleCount+p.inUseCount+len(p.releasingIDs))
	for _, b := range p.buckets {
		for _, inst := range b.idle {
			if inst.lease.ID != "" {
				ids = append(ids, inst.lease.ID)
			}
		}
	}
	for id := range p.inUseMap {
		ids = append(ids, id)
	}
	for id := range p.releasingIDs {
		ids = append(ids, id)
	}
	return ids
}

func isTrackedContainer(trackedIDs []string, containerID, containerName string) bool {
	for _, tid := range trackedIDs {
		if tid == "" {
			continue
		}
		if tid == containerID || (containerName != "" && tid == containerName) {
			return true
		}
		if len(tid) >= 12 && strings.HasPrefix(containerID, tid) {
			return true
		}
		if len(containerID) >= 12 && strings.HasPrefix(tid, containerID) {
			return true
		}
	}
	return false
}

func (p *Provider) maintenanceLoop() {
	defer p.wg.Done()

	var (
		hcTicker   *time.Ticker
		hcCh       <-chan time.Time
		reapTicker *time.Ticker
		reapCh     <-chan time.Time
	)
	if p.healthCheckInterval > 0 {
		hcTicker = time.NewTicker(p.healthCheckInterval)
		hcCh = hcTicker.C
		defer hcTicker.Stop()
	}
	if p.reapInterval > 0 && p.lister != nil {
		reapTicker = time.NewTicker(p.reapInterval)
		reapCh = reapTicker.C
		defer reapTicker.Stop()
	}
	if hcCh == nil && reapCh == nil {
		return
	}

	for {
		select {
		case <-p.runCtx.Done():
			return
		case <-hcCh:
			p.MaintainIdle(p.runCtx)
		case <-reapCh:
			if _, err := p.reapOrphans(p.runCtx, false, false); err != nil && p.runCtx.Err() == nil {
				p.logger.Warn("periodic sandbox orphan reap failed", "error", err)
			}
		}
	}
}
