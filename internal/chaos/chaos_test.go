package chaos

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestConfigNormalizeAndValidation(t *testing.T) {
	cfg, err := (Config{}).Normalize()
	if err != nil {
		t.Fatalf("default Normalize: %v", err)
	}
	if cfg.Sessions != DefaultSessions || cfg.Workers != DefaultWorkers || cfg.StoreBackend != "memory" || cfg.Seed != DefaultSeed {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}

	if _, err := (Config{KeplerdInstances: 2, StoreBackend: "memory"}).Normalize(); err == nil {
		t.Fatal("expected error for multi-instance keplerd on memory store")
	}
	if _, err := (Config{StoreBackend: "postgres"}).Normalize(); err == nil {
		t.Fatal("expected error for postgres store without databaseUrl")
	}
	if _, err := (Config{KillWorkerProb: 1.5}).Normalize(); err == nil {
		t.Fatal("expected error for probability > 1")
	}
}

func TestSideEffectCounterTracksHitsDuplicatesAndAuth(t *testing.T) {
	counter := NewSideEffectCounter(0)
	baseURL, err := counter.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = counter.Close(context.Background()) }()

	// Missing auth -> 401
	unauthResp, err := http.Post(baseURL+"/effect/1", "application/json", strings.NewReader(`{"tag":"s1","step":1}`))
	if err != nil || unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without secret, got resp=%v err=%v", unauthResp, err)
	}
	_ = unauthResp.Body.Close()

	post := func(tag string, step int, idem string) {
		t.Helper()
		body, _ := json.Marshal(map[string]any{"tag": tag, "step": step})
		req, _ := http.NewRequest(http.MethodPost, fmt.Sprintf("%s/effect/%d", baseURL, step), bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+counter.Secret())
		req.Header.Set("Idempotency-Key", idem)
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("POST effect failed: resp=%v err=%v", resp, err)
		}
		_ = resp.Body.Close()
	}

	post("s1", 1, "k1")
	post("s1", 2, "k2")
	post("s1", 2, "k2-dup") // intentional duplicate

	stats := counter.Stats([]string{"s1:step1", "s1:step2", "s2:step1"})
	if stats.TotalHits != 3 || stats.UniqueKeys != 2 {
		t.Fatalf("unexpected hit stats: %+v", stats)
	}
	if stats.DuplicateKeys["s1:step2"] != 2 {
		t.Fatalf("expected duplicate key s1:step2=2, got %+v", stats.DuplicateKeys)
	}
	if !slices.Equal(stats.MissingKeys, []string{"s2:step1"}) {
		t.Fatalf("expected missing=[s2:step1], got %v", stats.MissingKeys)
	}
}

type fakeFaultController struct {
	mu      sync.Mutex
	workers []string
	log     []string
}

func (f *fakeFaultController) KillRandomWorker(_ context.Context, rng *rand.Rand) (string, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	victim := f.workers[rng.IntN(len(f.workers))]
	f.log = append(f.log, "kill:"+victim)
	return victim, "fake-kill", true, nil
}

func (f *fakeFaultController) RestartRandomKeplerd(_ context.Context, rng *rand.Rand) (string, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	target := fmt.Sprintf("keplerd-%d", rng.IntN(2)+1)
	f.log = append(f.log, "restart:"+target)
	return target, "fake-restart", true, nil
}

func (f *fakeFaultController) DisconnectPG(_ context.Context, _ *rand.Rand) (string, string, bool, error) {
	return "pg", "fake-pg", true, nil
}

func TestFaultInjectorSeededReproducibility(t *testing.T) {
	runWithSeed := func(seed int64) []string {
		ctrl := &fakeFaultController{workers: []string{"wk-1", "wk-2", "wk-3", "wk-4"}}
		cfg, err := (Config{
			Seed:               seed,
			KillWorkerInterval: 5 * time.Millisecond,
			KillWorkerProb:     0.65,
			MaxWorkerKills:     6,
			Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
		}).Normalize()
		if err != nil {
			t.Fatalf("Normalize: %v", err)
		}
		inj := NewInjector(cfg, ctrl)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		inj.Run(ctx)

		events, kills, _, _ := inj.Snapshot()
		if kills != 6 || len(events) != 6 {
			t.Fatalf("seed=%d expected 6 kills, got kills=%d events=%d", seed, kills, len(events))
		}
		return ctrl.log
	}

	seqA := runWithSeed(12345)
	seqB := runWithSeed(12345)
	if !slices.Equal(seqA, seqB) {
		t.Fatalf("same seed produced non-deterministic fault sequence:\nA=%v\nB=%v", seqA, seqB)
	}

	seqC := runWithSeed(99999)
	if slices.Equal(seqA, seqC) {
		t.Fatalf("different seeds produced identical sequence: %v", seqA)
	}
}

func TestBuildChaosScenarioStructure(t *testing.T) {
	sc := BuildChaosScenario(3)
	if sc.Name != chaosScenarioName || len(sc.Steps) != 4 {
		t.Fatalf("unexpected scenario: name=%q steps=%d", sc.Name, len(sc.Steps))
	}
	for i := 0; i < 3; i++ {
		if len(sc.Steps[i].ToolCalls) != 1 || sc.Steps[i].ToolCalls[0].Name != "http_proxy" {
			t.Fatalf("step %d missing http_proxy tool call: %+v", i, sc.Steps[i])
		}
	}
	if sc.Steps[3].FinishReason != "stop" {
		t.Fatalf("final step finish_reason = %q, want stop", sc.Steps[3].FinishReason)
	}
}

// TestChaosOrchestratorReal50SessionsSmoke runs a live 50-session concurrent workload with real
// keplerd + real Harness Node Workers + embedded Mock LLM + SideEffectCounter + seeded fault injection.
// Enabled via KEPLER_TEST_CHAOS=1.
func TestChaosOrchestratorReal50SessionsSmoke(t *testing.T) {
	if os.Getenv("KEPLER_TEST_CHAOS") != "1" {
		t.Skip("set KEPLER_TEST_CHAOS=1 to run live 50-session chaos smoke test")
	}

	cfg := Config{
		Sessions:           50,
		Concurrency:        16,
		Workers:            4,
		StepsPerSession:    2,
		Seed:               42,
		Timeout:            2 * time.Minute,
		LeaseTTL:           2 * time.Second,
		IdempotencyTTL:     4 * time.Second,
		SideEffectDelay:    30 * time.Millisecond,
		KillWorkerInterval: 1500 * time.Millisecond,
		KillWorkerProb:     0.75,
		MaxWorkerKills:     4,
		LLMDelay:           25 * time.Millisecond,
		LLMJitter:          25 * time.Millisecond,
		LLMRate429:         0.10,
		LLMRateMalformed:   0.05,
		DatabaseURL:        os.Getenv("KEPLER_TEST_DATABASE_URL"),
		Logger:             slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})),
	}
	if cfg.DatabaseURL != "" {
		cfg.StoreBackend = "postgres"
		cfg.KeplerdInstances = 2
		cfg.RestartKeplerdInterval = 4 * time.Second
		cfg.RestartKeplerdProb = 0.8
		cfg.MaxKeplerdRestarts = 1
	}

	orch, err := NewOrchestrator(cfg)
	if err != nil {
		t.Fatalf("NewOrchestrator: %v", err)
	}
	res, err := orch.Run(context.Background())
	if err != nil {
		t.Fatalf("Orchestrator.Run: %v", err)
	}

	t.Logf("Chaos smoke finished in %dms: completed=%d/%d deadLetter=%d failed=%d timeout=%d workerKills=%d keplerdRestarts=%d llmFaults=%v sideEffects=%d/%d dup=%d missing=%d",
		res.DurationMs, res.CompletedCount, len(res.Sessions), res.DeadLetterCount, res.FailedCount, res.TimedOutCount,
		res.WorkerKills, res.KeplerdRestarts, res.LLMFaults,
		res.SideEffects.TotalHits, res.SideEffects.ExpectedKeys, len(res.SideEffects.DuplicateKeys), len(res.SideEffects.MissingKeys))

	if res.CompletedCount != 50 {
		t.Fatalf("expected 50/50 completed sessions, got completed=%d failed=%d deadLetter=%d timeout=%d",
			res.CompletedCount, res.FailedCount, res.DeadLetterCount, res.TimedOutCount)
	}
	if len(res.SideEffects.DuplicateKeys) > 0 {
		t.Fatalf("DUPLICATE SIDE EFFECTS DETECTED: %+v", res.SideEffects.DuplicateKeys)
	}
	if len(res.SideEffects.MissingKeys) > 0 {
		t.Fatalf("MISSING SIDE EFFECTS: %v", res.SideEffects.MissingKeys)
	}
	if res.SideEffects.TotalHits != 100 || res.SideEffects.UniqueKeys != 100 {
		t.Fatalf("expected exactly 100/100 side effects, got hits=%d unique=%d", res.SideEffects.TotalHits, res.SideEffects.UniqueKeys)
	}
	if res.WorkerKills == 0 {
		t.Fatalf("expected at least 1 worker kill fault injected during smoke run")
	}
}

func TestResolveHarnessDirPrefersReferenceWorker(t *testing.T) {
	dir, err := resolveHarnessDir("")
	if err != nil {
		t.Fatalf("resolveHarnessDir: %v", err)
	}
	if !strings.HasSuffix(filepath.ToSlash(dir), "/examples/reference-worker") {
		t.Fatalf("resolveHarnessDir() = %q, want suffix /examples/reference-worker", dir)
	}
}
