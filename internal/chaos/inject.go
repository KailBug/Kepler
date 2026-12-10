package chaos

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"
)

// FaultController executes concrete chaos mutations against managed cluster targets.
// Abstracting it behind an interface allows deterministic seeded unit tests without OS processes.
type FaultController interface {
	KillRandomWorker(ctx context.Context, rng *rand.Rand) (target string, detail string, injected bool, err error)
	RestartRandomKeplerd(ctx context.Context, rng *rand.Rand) (target string, detail string, injected bool, err error)
	DisconnectPG(ctx context.Context, rng *rand.Rand) (target string, detail string, injected bool, err error)
}

// Injector coordinates seeded, probabilistic chaos fault injection across workers, keplerd, and PostgreSQL.
type Injector struct {
	cfg    Config
	ctrl   FaultController
	logger *slog.Logger

	rngMu sync.Mutex
	rng   *rand.Rand

	mu              sync.Mutex
	events          []FaultEvent
	workerKills     int
	keplerdRestarts int
	pgDisconnects   int
}

// NewInjector creates a deterministic Fault Injector initialized with cfg.Seed.
func NewInjector(cfg Config, ctrl FaultController) *Injector {
	seed := cfg.Seed
	if seed == 0 {
		seed = DefaultSeed
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Injector{
		cfg:    cfg,
		ctrl:   ctrl,
		logger: logger,
		rng:    rand.New(rand.NewPCG(uint64(seed), 0x517cc1b727220a95)),
	}
}

// Run launches configured fault loops and blocks until ctx is cancelled.
func (inj *Injector) Run(ctx context.Context) {
	if inj.ctrl == nil {
		return
	}
	var wg sync.WaitGroup

	if inj.cfg.KillWorkerInterval > 0 && inj.cfg.KillWorkerProb > 0 && inj.cfg.MaxWorkerKills > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			inj.runLoop(ctx, "kill_worker", inj.cfg.KillWorkerInterval, inj.cfg.KillWorkerProb, inj.cfg.MaxWorkerKills, inj.ctrl.KillRandomWorker)
		}()
	}

	if inj.cfg.RestartKeplerdInterval > 0 && inj.cfg.RestartKeplerdProb > 0 && inj.cfg.MaxKeplerdRestarts > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			inj.runLoop(ctx, "restart_keplerd", inj.cfg.RestartKeplerdInterval, inj.cfg.RestartKeplerdProb, inj.cfg.MaxKeplerdRestarts, inj.ctrl.RestartRandomKeplerd)
		}()
	}

	if inj.cfg.StoreBackend == "postgres" && inj.cfg.PGDisconnectInterval > 0 && inj.cfg.PGDisconnectProb > 0 && inj.cfg.MaxPGDisconnects > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			inj.runLoop(ctx, "pg_disconnect", inj.cfg.PGDisconnectInterval, inj.cfg.PGDisconnectProb, inj.cfg.MaxPGDisconnects, inj.ctrl.DisconnectPG)
		}()
	}

	wg.Wait()
}

func (inj *Injector) runLoop(
	ctx context.Context,
	kind string,
	interval time.Duration,
	prob float64,
	maxHits int,
	action func(ctx context.Context, rng *rand.Rand) (target string, detail string, injected bool, err error),
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	hits := 0
	for hits < maxHits {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if ctx.Err() != nil {
			return
		}

		inj.rngMu.Lock()
		roll := inj.rng.Float64()
		inj.rngMu.Unlock()
		if roll >= prob {
			continue
		}

		inj.rngMu.Lock()
		// Derive a per-action deterministic sub-RNG so action execution never blocks other fault tickers.
		subSeed1 := inj.rng.Uint64()
		subSeed2 := inj.rng.Uint64()
		inj.rngMu.Unlock()
		subRNG := rand.New(rand.NewPCG(subSeed1, subSeed2))

		target, detail, injected, err := action(ctx, subRNG)
		if err != nil {
			if ctx.Err() == nil {
				inj.logger.Warn("chaos fault injection failed", "kind", kind, "error", err)
			}
			continue
		}
		if !injected {
			continue
		}

		hits++
		ev := FaultEvent{
			TimestampMs: time.Now().UnixMilli(),
			Kind:        kind,
			Target:      target,
			Detail:      detail,
		}
		inj.mu.Lock()
		inj.events = append(inj.events, ev)
		switch kind {
		case "kill_worker":
			inj.workerKills++
		case "restart_keplerd":
			inj.keplerdRestarts++
		case "pg_disconnect":
			inj.pgDisconnects++
		}
		inj.mu.Unlock()

		inj.logger.Info("chaos fault injected",
			"kind", kind,
			"target", target,
			"detail", detail,
			"count", hits,
		)
	}
}

// Snapshot returns a copy of all injected fault events and per-kind totals.
func (inj *Injector) Snapshot() (events []FaultEvent, workerKills, keplerdRestarts, pgDisconnects int) {
	inj.mu.Lock()
	defer inj.mu.Unlock()
	cp := make([]FaultEvent, len(inj.events))
	copy(cp, inj.events)
	return cp, inj.workerKills, inj.keplerdRestarts, inj.pgDisconnects
}
