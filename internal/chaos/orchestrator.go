package chaos

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/KailBug/Kepler/internal/mockllm"
	"github.com/jackc/pgx/v5/pgxpool"
)

const chaosScenarioName = "chaos-multi-step"

// BuildChaosScenario constructs a deterministic multi-step Mock LLM scenario where each session
// executes `stepsPerSession` side-effecting `http_proxy` calls followed by a final summary answer.
func BuildChaosScenario(stepsPerSession int) mockllm.Scenario {
	if stepsPerSession <= 0 {
		stepsPerSession = DefaultStepsPerSession
	}
	steps := make([]mockllm.ScenarioStep, 0, stepsPerSession+1)
	for i := 1; i <= stepsPerSession; i++ {
		argsJSON := fmt.Sprintf(
			`{"target":"chaos_counter","method":"POST","path":"/effect/%d","body":{"tag":"{{last_user}}","step":%d}}`,
			i, i,
		)
		steps = append(steps, mockllm.ScenarioStep{
			ToolCalls: []mockllm.ScenarioToolCall{
				{
					ID:        fmt.Sprintf("chaos_step_%d", i),
					Type:      "function",
					Name:      "http_proxy",
					Arguments: mockllm.ToolArgs(argsJSON),
				},
			},
			FinishReason: "tool_calls",
		})
	}
	steps = append(steps, mockllm.ScenarioStep{
		Content:      "Chaos task {{last_user}} completed cleanly.",
		FinishReason: "stop",
	})
	return mockllm.Scenario{
		Name:        chaosScenarioName,
		Description: "Deterministic multi-step side-effecting chaos scenario",
		Model:       chaosScenarioName,
		Scope:       mockllm.ScopeTurn,
		OnExhausted: mockllm.OnExhaustedRepeatLast,
		ChunkSize:   16,
		Steps:       steps,
	}
}

// Orchestrator spins up SideEffectCounter, Mock LLM, 1..K keplerd instances behind a failover LB,
// N Harness Workers, and runs concurrent long sessions under deterministic fault injection.
type Orchestrator struct {
	cfg Config

	counter *SideEffectCounter
	mockSrv *mockllm.Server
	proxy   *keplerdProxy
	pgPool  *pgxpool.Pool

	mu           sync.Mutex
	keplerds     []*managedKeplerd
	workers      []*managedWorker
	nextWorkerID atomic.Int64
	tempDir      string
	policyPath   string
	proxyTargets string
	mockBaseURL  string
}

var _ FaultController = (*Orchestrator)(nil)

// NewOrchestrator validates cfg and builds a new chaos Orchestrator.
func NewOrchestrator(cfg Config) (*Orchestrator, error) {
	norm, err := cfg.Normalize()
	if err != nil {
		return nil, err
	}
	return &Orchestrator{cfg: norm}, nil
}

// Run executes the complete chaos workload and always tears down all child processes on return.
func (o *Orchestrator) Run(parentCtx context.Context) (*RunResult, error) {
	runCtx, cancel := context.WithTimeout(parentCtx, o.cfg.Timeout)
	defer cancel()

	keplerdBin, err := resolveKeplerdBin(o.cfg.KeplerdBin)
	if err != nil {
		return nil, err
	}
	o.cfg.KeplerdBin = keplerdBin

	harnessDir, err := resolveHarnessDir(o.cfg.HarnessDir)
	if err != nil {
		return nil, err
	}
	o.cfg.HarnessDir = harnessDir

	tempDir, err := os.MkdirTemp("", "kepler-chaos-*")
	if err != nil {
		return nil, fmt.Errorf("create chaos temp dir: %w", err)
	}
	o.tempDir = tempDir
	defer o.cleanup()

	startedAt := time.Now()

	// 1. Start embedded SideEffectCounter upstream behind http_proxy
	o.counter = NewSideEffectCounter(o.cfg.SideEffectDelay)
	counterURL, err := o.counter.Start()
	if err != nil {
		return nil, err
	}
	proxyBindings, err := json.Marshal([]map[string]any{
		{
			"name":            "chaos_counter",
			"baseUrl":         counterURL,
			"secret":          o.counter.Secret(),
			"allowedMethods":  []string{"GET", "POST"},
			"requireApproval": false,
		},
	})
	if err != nil {
		return nil, err
	}
	o.proxyTargets = string(proxyBindings)

	// 2. Write unattended chaos policy (allow http_proxy so sessions run without manual HITL clicks)
	o.policyPath = filepath.Join(tempDir, "chaos-policy.yaml")
	policyYAML := "default_effect: allow\ntools:\n  http_proxy:\n    effect: allow\n  python_exec:\n    effect: allow\n"
	if err := os.WriteFile(o.policyPath, []byte(policyYAML), 0o644); err != nil {
		return nil, fmt.Errorf("write chaos policy: %w", err)
	}

	// 3. Start embedded Mock LLM with deterministic seeded FaultInjector
	scEngine, err := mockllm.NewScenarioEngine(mockllm.ScenarioEngineOptions{
		Scenarios:       []mockllm.Scenario{BuildChaosScenario(o.cfg.StepsPerSession)},
		DefaultScenario: chaosScenarioName,
	})
	if err != nil {
		return nil, fmt.Errorf("init mockllm scenario engine: %w", err)
	}
	faultResponder := mockllm.NewFaultInjector(scEngine, mockllm.FaultConfig{
		Seed:              o.cfg.Seed,
		Delay:             o.cfg.LLMDelay,
		DelayJitter:       o.cfg.LLMJitter,
		Rate429:           o.cfg.LLMRate429,
		RetryAfter:        "0", // immediate retry-after in fast local chaos tests
		Rate5xx:           o.cfg.LLMRate5xx,
		RateDropStream:    o.cfg.LLMRateDrop,
		RateMalformedJSON: o.cfg.LLMRateMalformed,
	})
	o.mockSrv = mockllm.NewServer(mockllm.Options{
		Addr:      "127.0.0.1:0",
		Models:    []string{chaosScenarioName},
		Responder: faultResponder,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err := o.mockSrv.Start(runCtx); err != nil {
		return nil, fmt.Errorf("start embedded mockllm: %w", err)
	}
	o.mockBaseURL = "http://" + o.mockSrv.Addr() + "/v1"

	// 4. Optional PG pool for pg_disconnect fault injection and direct DB invariant auditing
	if o.cfg.StoreBackend == "postgres" {
		pgPool, err := pgxpool.New(runCtx, o.cfg.DatabaseURL)
		if err != nil {
			return nil, fmt.Errorf("connect postgres for chaos audit/injector: %w", err)
		}
		o.pgPool = pgPool
	}

	// 5. Start 1..K keplerd instances (instance 0 first so PG migrations complete cleanly without races)
	o.proxy = newKeplerdProxy()
	for i := 0; i < o.cfg.KeplerdInstances; i++ {
		addr, err := reserveLocalAddr()
		if err != nil {
			return nil, err
		}
		inst := &managedKeplerd{
			id:   fmt.Sprintf("chaos-keplerd-%d", i+1),
			addr: addr,
		}
		if err := o.startKeplerdInstance(runCtx, inst); err != nil {
			return nil, err
		}
		o.mu.Lock()
		o.keplerds = append(o.keplerds, inst)
		o.mu.Unlock()
		o.proxy.AddBackend(inst)
	}
	lbURL, err := o.proxy.Start()
	if err != nil {
		return nil, fmt.Errorf("start keplerd failover proxy: %w", err)
	}
	o.cfg.Logger.Info("chaos cluster control plane ready",
		"lb_url", lbURL,
		"keplerd_instances", o.cfg.KeplerdInstances,
		"store", o.cfg.StoreBackend,
		"mockllm", o.mockBaseURL,
	)

	// 6. Spawn N Harness Worker processes and wait until all spawned workers are registered online
	expectedWorkers := make([]string, 0, o.cfg.Workers)
	for i := 0; i < o.cfg.Workers; i++ {
		w, err := o.spawnWorker(lbURL)
		if err != nil {
			return nil, err
		}
		expectedWorkers = append(expectedWorkers, w.id)
	}
	if err := waitForWorkersOnline(runCtx, lbURL, expectedWorkers); err != nil {
		return nil, fmt.Errorf("wait for %d workers online: %w", o.cfg.Workers, err)
	}
	o.cfg.Logger.Info("chaos harness workers online", "workers", o.cfg.Workers)

	// 7. Start background Fault Injector and live single-lease auditor while workload runs
	faultCtx, cancelFaults := context.WithCancel(runCtx)
	injector := NewInjector(o.cfg, o)
	var (
		injWG               sync.WaitGroup
		liveLeaseSamples    atomic.Int64
		liveLeaseViolations atomic.Int64
	)
	injWG.Add(1)
	go func() {
		defer injWG.Done()
		injector.Run(faultCtx)
	}()
	if o.pgPool != nil {
		injWG.Add(1)
		go func() {
			defer injWG.Done()
			o.sampleLiveLeaseInvariant(faultCtx, &liveLeaseSamples, &liveLeaseViolations)
		}()
	}

	// 8. Submit N concurrent sessions and track until all reach terminal state or timeout
	sessions, expectedKeys, submitErr := o.submitAndAwaitSessions(runCtx, lbURL)

	// Stop fault injection immediately once sessions settle or timeout.
	cancelFaults()
	injWG.Wait()

	finishedAt := time.Now()
	faultEvents, workerKills, keplerdRestarts, pgDisconnects := injector.Snapshot()

	var dbAudit *DBInvariantSnapshot
	if o.pgPool != nil {
		auditCtx, cancelAudit := context.WithTimeout(context.Background(), 10*time.Second)
		dbAudit = o.collectDBAudit(auditCtx, sessions, int(liveLeaseSamples.Load()), int(liveLeaseViolations.Load()))
		cancelAudit()
	}

	res := &RunResult{
		Config:          o.cfg,
		StartedAtMs:     startedAt.UnixMilli(),
		FinishedAtMs:    finishedAt.UnixMilli(),
		DurationMs:      finishedAt.Sub(startedAt).Milliseconds(),
		LLMRequests:     o.mockSrv.Metrics().TotalRequests(),
		LLMFaults:       o.mockSrv.Metrics().FaultCounts(),
		WorkerKills:     workerKills,
		KeplerdRestarts: keplerdRestarts,
		PGDisconnects:   pgDisconnects,
		Faults:          faultEvents,
		SideEffects:     o.counter.Stats(expectedKeys),
		Sessions:        sessions,
		DBAudit:         dbAudit,
	}
	for _, s := range sessions {
		switch s.TerminalStatus {
		case "completed":
			res.CompletedCount++
		case "dead_lettered":
			res.DeadLetterCount++
		case "timeout":
			res.TimedOutCount++
		default:
			res.FailedCount++
		}
	}
	report := Verify(res)
	res.Verification = &report
	return res, submitErr
}

func (o *Orchestrator) submitAndAwaitSessions(ctx context.Context, lbURL string) ([]SessionOutcome, []string, error) {
	httpClient := &http.Client{Timeout: 10 * time.Second}

	outcomes := make([]SessionOutcome, o.cfg.Sessions)
	expectedKeys := make([]string, 0, o.cfg.Sessions*o.cfg.StepsPerSession)
	for i := 0; i < o.cfg.Sessions; i++ {
		tag := fmt.Sprintf("chaos-sess-%03d", i+1)
		outcomes[i] = SessionOutcome{
			Tag:                 tag,
			ExpectedSideEffects: o.cfg.StepsPerSession,
		}
		for step := 1; step <= o.cfg.StepsPerSession; step++ {
			expectedKeys = append(expectedKeys, SideEffectKey(tag, step))
		}
	}

	// Concurrent session creation + message submission bounded by cfg.Concurrency
	sem := make(chan struct{}, o.cfg.Concurrency)
	var (
		submitWG  sync.WaitGroup
		submitMu  sync.Mutex
		submitErr error
	)
	for i := range outcomes {
		submitWG.Add(1)
		go func(idx int) {
			defer submitWG.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			startMs := time.Now().UnixMilli()
			sessID, err := createAndSubmitSessionWithRetry(ctx, httpClient, lbURL, "chaos-agent", outcomes[idx].Tag)
			submitMu.Lock()
			outcomes[idx].StartedAtMs = startMs
			if err != nil {
				outcomes[idx].TerminalStatus = "failed"
				outcomes[idx].Error = err.Error()
				if submitErr == nil {
					submitErr = err
				}
			} else {
				outcomes[idx].SessionID = sessID
			}
			submitMu.Unlock()
		}(i)
	}
	submitWG.Wait()
	if submitErr != nil {
		return outcomes, expectedKeys, fmt.Errorf("submit chaos sessions: %w", submitErr)
	}

	// Poll all sessions until every session reaches terminal state or ctx times out.
	pending := make(map[int]struct{}, len(outcomes))
	for i := range outcomes {
		pending[i] = struct{}{}
	}

	ticker := time.NewTicker(o.cfg.PollInterval)
	defer ticker.Stop()

	for len(pending) > 0 {
		for idx := range pending {
			snap, err := fetchSessionWithRetry(ctx, httpClient, lbURL, outcomes[idx].SessionID)
			if err != nil {
				continue
			}
			outcomes[idx].Status = snap.Session.Status
			outcomes[idx].LastSeq = snap.Session.LastSeq
			outcomes[idx].LeaseEpoch = snap.Session.LeaseEpoch
			outcomes[idx].ActiveWorkerID = snap.Session.ActiveWorkerID
			outcomes[idx].Events = snap.Events

			if term, ok := detectTerminalStatus(snap.Session.Status, snap.Events); ok {
				nowMs := time.Now().UnixMilli()
				outcomes[idx].TerminalStatus = term
				outcomes[idx].FinishedAtMs = nowMs
				outcomes[idx].DurationMs = nowMs - outcomes[idx].StartedAtMs
				delete(pending, idx)
			}
		}

		if len(pending) == 0 {
			break
		}

		select {
		case <-ctx.Done():
			nowMs := time.Now().UnixMilli()
			for idx := range pending {
				outcomes[idx].TerminalStatus = "timeout"
				outcomes[idx].FinishedAtMs = nowMs
				outcomes[idx].DurationMs = nowMs - outcomes[idx].StartedAtMs
				outcomes[idx].Error = "timed out waiting for session terminal state"
			}
			return outcomes, expectedKeys, nil
		case <-ticker.C:
		}
	}

	return outcomes, expectedKeys, nil
}

func detectTerminalStatus(sessionStatus string, events []EventRecord) (string, bool) {
	if sessionStatus != "idle" || len(events) == 0 {
		return "", false
	}
	last := events[len(events)-1]
	if last.Type == "task-dead-lettered" {
		return "dead_lettered", true
	}
	if last.Type == "turn-ended" && last.Status != "suspended" {
		if last.Status == "" {
			return "completed", true
		}
		return last.Status, true
	}
	return "", false
}

// --- FaultController Implementation ---

func (o *Orchestrator) KillRandomWorker(ctx context.Context, rng *rand.Rand) (string, string, bool, error) {
	o.mu.Lock()
	var alive []*managedWorker
	for _, w := range o.workers {
		if w.isAlive() {
			alive = append(alive, w)
		}
	}
	if len(alive) == 0 {
		o.mu.Unlock()
		return "", "", false, nil
	}
	victim := alive[rng.IntN(len(alive))]
	lbURL := o.proxy.URL()
	o.mu.Unlock()

	pid := victim.kill()
	detail := fmt.Sprintf("SIGKILL pid=%d", pid)

	// Respawn replacement worker after brief delay so failover capacity stays healthy.
	go func() {
		timer := time.NewTimer(o.cfg.WorkerRespawnDelay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return
		}
		if _, err := o.spawnWorker(lbURL); err != nil && ctx.Err() == nil {
			o.cfg.Logger.Warn("failed to respawn replacement chaos worker", "error", err)
		}
	}()

	return victim.id, detail, true, nil
}

func (o *Orchestrator) RestartRandomKeplerd(ctx context.Context, rng *rand.Rand) (string, string, bool, error) {
	o.mu.Lock()
	var candidates []*managedKeplerd
	for _, k := range o.keplerds {
		if k.isUp() {
			candidates = append(candidates, k)
		}
	}
	// In multi-instance mode, always keep at least 1 other keplerd healthy during rolling restart.
	if o.cfg.KeplerdInstances > 1 && len(candidates) <= 1 {
		o.mu.Unlock()
		return "", "", false, nil
	}
	if len(candidates) == 0 {
		o.mu.Unlock()
		return "", "", false, nil
	}
	victim := candidates[rng.IntN(len(candidates))]
	victim.setUp(false)
	o.mu.Unlock()

	victim.stop()

	downTimer := time.NewTimer(o.cfg.KeplerdDownDuration)
	select {
	case <-ctx.Done():
		downTimer.Stop()
		return victim.id, "stopped during shutdown", false, ctx.Err()
	case <-downTimer.C:
	}

	restartCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := o.startKeplerdInstance(restartCtx, victim); err != nil {
		return victim.id, "", false, fmt.Errorf("restart %s: %w", victim.id, err)
	}
	return victim.id, fmt.Sprintf("restarted on %s after %s", victim.addr, o.cfg.KeplerdDownDuration), true, nil
}

func (o *Orchestrator) DisconnectPG(ctx context.Context, _ *rand.Rand) (string, string, bool, error) {
	if o.pgPool == nil {
		return "", "", false, nil
	}
	var terminated int
	err := o.pgPool.QueryRow(ctx, `
		WITH victim AS (
			SELECT pid
			FROM pg_stat_activity
			WHERE datname = current_database()
			  AND backend_type = 'client backend'
			  AND pid <> pg_backend_pid()
			  AND state IS NOT NULL
			ORDER BY random()
			LIMIT 1
		)
		SELECT count(*) FROM victim WHERE pg_terminate_backend(pid)
	`).Scan(&terminated)
	if err != nil {
		return "", "", false, err
	}
	if terminated == 0 {
		return "", "", false, nil
	}
	return "postgres", fmt.Sprintf("terminated %d backend connection(s)", terminated), true, nil
}

func (o *Orchestrator) sampleLiveLeaseInvariant(ctx context.Context, samples, violations *atomic.Int64) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			qCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			var dup int
			err := o.pgPool.QueryRow(qCtx, `
				SELECT count(*) FROM (
					SELECT session_id
					FROM tasks
					WHERE status = 'leased'
					GROUP BY session_id
					HAVING count(*) > 1
				) t
			`).Scan(&dup)
			cancel()
			if err == nil {
				samples.Add(1)
				if dup > 0 {
					violations.Add(int64(dup))
				}
			}
		}
	}
}

func (o *Orchestrator) collectDBAudit(ctx context.Context, sessions []SessionOutcome, liveSamples, liveViolations int) *DBInvariantSnapshot {
	sessionIDs := make([]string, 0, len(sessions))
	for _, s := range sessions {
		if s.SessionID != "" {
			sessionIDs = append(sessionIDs, s.SessionID)
		}
	}
	if len(sessionIDs) == 0 {
		return nil
	}
	snap := &DBInvariantSnapshot{
		LiveLeaseSamples:    liveSamples,
		LiveLeaseViolations: liveViolations,
	}
	if err := o.pgPool.QueryRow(ctx, `
		SELECT
			count(*),
			count(*) FILTER (WHERE status NOT IN ('completed', 'dead_lettered', 'failed', 'cancelled')),
			count(*) FILTER (WHERE status = 'leased'),
			count(*) FILTER (WHERE attempts > 1),
			COALESCE(max(lease_epoch), 0)
		FROM tasks
		WHERE session_id = ANY($1)
	`, sessionIDs).Scan(
		&snap.TotalTasks,
		&snap.NonTerminalTasks,
		&snap.ActiveLeasedTasks,
		&snap.RecoveredTasks,
		&snap.MaxLeaseEpoch,
	); err != nil {
		o.cfg.Logger.Warn("collectDBAudit tasks query failed", "error", err)
		return nil
	}
	_ = o.pgPool.QueryRow(ctx, `
		SELECT count(*) FROM (
			SELECT session_id
			FROM tasks
			WHERE session_id = ANY($1) AND status = 'leased'
			GROUP BY session_id
			HAVING count(*) > 1
		) t
	`, sessionIDs).Scan(&snap.DuplicateActiveLeases)
	_ = o.pgPool.QueryRow(ctx, `
		SELECT count(*) FROM (
			SELECT session_id, count(*) AS cnt, min(seq) AS min_seq, max(seq) AS max_seq
			FROM events
			WHERE session_id = ANY($1)
			GROUP BY session_id
			HAVING min(seq) <> 1 OR max(seq) <> count(*)
		) t
	`, sessionIDs).Scan(&snap.EventSeqViolations)
	_ = o.pgPool.QueryRow(ctx, `
		SELECT
			count(*) FILTER (WHERE status IN ('in_progress', 'executing')),
			count(*) FILTER (WHERE status IN ('completed', 'committed'))
		FROM tool_idempotency
		WHERE session_id = ANY($1)
	`, sessionIDs).Scan(&snap.PendingIdempotencyLocks, &snap.CompletedIdempotency)
	return snap
}

// --- Process Lifecycle Helpers ---

type managedKeplerd struct {
	id   string
	addr string

	mu   sync.Mutex
	cmd  *exec.Cmd
	done chan struct{}
	up   atomic.Bool
}

func (k *managedKeplerd) isUp() bool   { return k.up.Load() }
func (k *managedKeplerd) setUp(v bool) { k.up.Store(v) }
func (k *managedKeplerd) stop() {
	k.up.Store(false)
	k.mu.Lock()
	cmd := k.cmd
	done := k.done
	k.cmd = nil
	k.done = nil
	k.mu.Unlock()
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
	if done != nil {
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
	}
}

func (o *Orchestrator) startKeplerdInstance(ctx context.Context, inst *managedKeplerd) error {
	notifier := "local"
	if o.cfg.StoreBackend == "postgres" {
		notifier = "pg"
	}

	cmd := exec.Command(o.cfg.KeplerdBin)
	cmd.Env = append(os.Environ(),
		"KEPLER_INSTANCE_ID="+inst.id,
		"KEPLER_HTTP_ADDR="+inst.addr,
		"KEPLER_STORE="+o.cfg.StoreBackend,
		"KEPLER_NOTIFIER="+notifier,
		"KEPLER_DATABASE_URL="+o.cfg.DatabaseURL,
		"KEPLER_LEASE_TTL="+o.cfg.LeaseTTL.String(),
		"KEPLER_IDEMPOTENCY_TTL="+o.cfg.IdempotencyTTL.String(),
		"KEPLER_PROXY_TARGETS="+o.proxyTargets,
		"KEPLER_POLICY_FILE="+o.policyPath,
		"KEPLER_SANDBOX_POOL_ENABLED=false",
		"KEPLER_WEB_DIST=",
	)
	var logBuf limitedSyncBuffer
	logBuf.limit = 8192
	cmd.Stdout = &logBuf
	cmd.Stderr = &logBuf

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", inst.id, err)
	}
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(done)
	}()

	inst.mu.Lock()
	inst.cmd = cmd
	inst.done = done
	inst.mu.Unlock()

	if err := waitHTTPHealthy(ctx, "http://"+inst.addr+"/healthz", 15*time.Second); err != nil {
		inst.stop()
		return fmt.Errorf("%s failed healthz: %w (output: %s)", inst.id, err, strings.TrimSpace(logBuf.String()))
	}
	inst.setUp(true)
	return nil
}

type limitedSyncBuffer struct {
	mu    sync.Mutex
	limit int
	buf   bytes.Buffer
}

func (b *limitedSyncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.limit > 0 && b.buf.Len() < b.limit {
		rem := b.limit - b.buf.Len()
		if len(p) > rem {
			b.buf.Write(p[:rem])
		} else {
			b.buf.Write(p)
		}
	}
	return len(p), nil
}

func (b *limitedSyncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type managedWorker struct {
	id    string
	cmd   *exec.Cmd
	done  chan struct{}
	alive atomic.Bool
}

func (w *managedWorker) isAlive() bool { return w.alive.Load() }

func (w *managedWorker) kill() int {
	w.alive.Store(false)
	pid := 0
	if w.cmd != nil && w.cmd.Process != nil {
		pid = w.cmd.Process.Pid
		_ = w.cmd.Process.Kill()
	}
	if w.done != nil {
		select {
		case <-w.done:
		case <-time.After(3 * time.Second):
		}
	}
	return pid
}

func (o *Orchestrator) spawnWorker(keplerURL string) (*managedWorker, error) {
	seq := o.nextWorkerID.Add(1)
	id := fmt.Sprintf("chaos-%d-wk-%02d", o.cfg.Seed, seq)

	workerEntry := filepath.Join(o.cfg.HarnessDir, "apps", "worker", "src", "main.ts")
	cmd := exec.Command(o.cfg.NodeBin, workerEntry)
	cmd.Dir = o.cfg.HarnessDir
	cmd.Env = append(os.Environ(),
		"KEPLER_URL="+keplerURL,
		"KEPLER_WORKER_ID="+id,
		"LLM_PROVIDER=mock",
		"KEPLER_MOCKLLM_URL="+o.mockBaseURL,
		"OPENAI_MODEL="+chaosScenarioName,
		"OPENAI_MAX_RETRIES=6",
		"OPENAI_RETRY_BASE_DELAY_MS=50",
		"OPENAI_RETRY_MAX_DELAY_MS=400",
		"OPENAI_RETRY_ON_PROTOCOL_ERROR=true",
	)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("spawn harness worker %s: %w", id, err)
	}
	w := &managedWorker{
		id:   id,
		cmd:  cmd,
		done: make(chan struct{}),
	}
	w.alive.Store(true)
	go func() {
		_ = cmd.Wait()
		w.alive.Store(false)
		close(w.done)
	}()

	o.mu.Lock()
	o.workers = append(o.workers, w)
	o.mu.Unlock()
	return w, nil
}

func (o *Orchestrator) cleanup() {
	o.mu.Lock()
	workers := append([]*managedWorker(nil), o.workers...)
	keplerds := append([]*managedKeplerd(nil), o.keplerds...)
	o.workers = nil
	o.keplerds = nil
	o.mu.Unlock()

	for _, w := range workers {
		w.kill()
	}
	if o.proxy != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = o.proxy.Close(closeCtx)
		cancel()
	}
	for _, k := range keplerds {
		k.stop()
	}
	if o.mockSrv != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = o.mockSrv.Stop(closeCtx)
		cancel()
	}
	if o.counter != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = o.counter.Close(closeCtx)
		cancel()
	}
	if o.pgPool != nil {
		o.pgPool.Close()
		o.pgPool = nil
	}
	if o.tempDir != "" {
		_ = os.RemoveAll(o.tempDir)
	}
}

// --- Failover Round-Robin Load Balancer Proxy ---

type keplerdProxy struct {
	mu       sync.RWMutex
	backends []*managedKeplerd
	rr       atomic.Uint64
	ln       net.Listener
	srv      *http.Server
}

func newKeplerdProxy() *keplerdProxy {
	return &keplerdProxy{}
}

func (p *keplerdProxy) AddBackend(k *managedKeplerd) {
	p.mu.Lock()
	p.backends = append(p.backends, k)
	p.mu.Unlock()
}

func (p *keplerdProxy) pickTarget() *url.URL {
	p.mu.RLock()
	var live []*managedKeplerd
	for _, b := range p.backends {
		if b.isUp() {
			live = append(live, b)
		}
	}
	p.mu.RUnlock()
	if len(live) == 0 {
		return nil
	}
	idx := p.rr.Add(1) % uint64(len(live))
	u, _ := url.Parse("http://" + live[idx].addr)
	return u
}

func (p *keplerdProxy) Start() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	p.ln = ln
	rp := &httputil.ReverseProxy{
		FlushInterval: -1,
		Director: func(req *http.Request) {
			target := p.pickTarget()
			if target == nil {
				return
			}
			req.URL.Scheme = target.Scheme
			req.URL.Host = target.Host
			req.Host = target.Host
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			http.Error(w, "keplerd backend temporarily unavailable: "+err.Error(), http.StatusServiceUnavailable)
		},
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p.pickTarget() == nil {
			http.Error(w, "all keplerd backends are restarting", http.StatusServiceUnavailable)
			return
		}
		rp.ServeHTTP(w, r)
	})
	p.srv = &http.Server{Handler: handler}
	go func() {
		_ = p.srv.Serve(ln)
	}()
	return "http://" + ln.Addr().String(), nil
}

func (p *keplerdProxy) URL() string {
	if p.ln == nil {
		return ""
	}
	return "http://" + p.ln.Addr().String()
}

func (p *keplerdProxy) Close(ctx context.Context) error {
	if p.srv == nil {
		return nil
	}
	return p.srv.Shutdown(ctx)
}

// --- HTTP & Path Resolution Helpers ---

func reserveLocalAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr, nil
}

func waitHTTPHealthy(ctx context.Context, healthURL string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: 1 * time.Second}
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		resp, err := client.Get(healthURL)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for %s", healthURL)
}

func waitForWorkersOnline(ctx context.Context, baseURL string, expectedIDs []string) error {
	wantSet := make(map[string]struct{}, len(expectedIDs))
	for _, id := range expectedIDs {
		wantSet[id] = struct{}{}
	}
	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		resp, err := client.Get(baseURL + "/api/v1/workers")
		if err == nil {
			var payload struct {
				Workers []struct {
					ID     string `json:"id"`
					Status string `json:"status"`
				} `json:"workers"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&payload)
			_ = resp.Body.Close()
			online := 0
			for _, w := range payload.Workers {
				if _, match := wantSet[w.ID]; match && w.Status == "online" {
					online++
				}
			}
			if online >= len(wantSet) {
				return nil
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for %d online workers (%v) at %s", len(wantSet), expectedIDs, baseURL)
}

func createAndSubmitSessionWithRetry(ctx context.Context, client *http.Client, baseURL, agentID, text string) (string, error) {
	var sessionID string
	var lastErr error

	for attempt := 0; attempt < 10; attempt++ {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if sessionID == "" {
			body, _ := json.Marshal(map[string]string{"agentId": agentID})
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/api/sessions", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				lastErr = err
				time.Sleep(150 * time.Millisecond)
				continue
			}
			var created struct {
				Session struct {
					ID string `json:"id"`
				} `json:"session"`
			}
			decodeErr := json.NewDecoder(resp.Body).Decode(&created)
			_ = resp.Body.Close()
			if resp.StatusCode >= 300 || decodeErr != nil || created.Session.ID == "" {
				lastErr = fmt.Errorf("create session status=%d err=%v", resp.StatusCode, decodeErr)
				time.Sleep(150 * time.Millisecond)
				continue
			}
			sessionID = created.Session.ID
		}

		msgBody, _ := json.Marshal(map[string]string{"text": text})
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/api/sessions/"+sessionID+"/messages", bytes.NewReader(msgBody))
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			time.Sleep(150 * time.Millisecond)
			continue
		}
		_ = resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return sessionID, nil
		}
		lastErr = fmt.Errorf("send message status=%d", resp.StatusCode)
		time.Sleep(150 * time.Millisecond)
	}
	return "", lastErr
}

type sessionSnapshot struct {
	Session struct {
		ID             string `json:"id"`
		Status         string `json:"status"`
		LastSeq        int64  `json:"lastSeq"`
		LeaseEpoch     int64  `json:"leaseEpoch"`
		ActiveWorkerID string `json:"activeWorkerId"`
	} `json:"session"`
	Events []EventRecord `json:"events"`
}

func fetchSessionWithRetry(ctx context.Context, client *http.Client, baseURL, sessionID string) (sessionSnapshot, error) {
	var snap sessionSnapshot
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/api/sessions/"+sessionID, nil)
	if err != nil {
		return snap, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return snap, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return snap, fmt.Errorf("GET session %s: status %d", sessionID, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		return snap, err
	}
	sort.Slice(snap.Events, func(i, j int) bool { return snap.Events[i].Seq < snap.Events[j].Seq })
	return snap, nil
}

func resolveKeplerdBin(configured string) (string, error) {
	if strings.TrimSpace(configured) != "" {
		abs, err := filepath.Abs(configured)
		if err != nil {
			return "", err
		}
		if _, err := os.Stat(abs); err != nil {
			return "", fmt.Errorf("keplerd binary not found at %q: %w", abs, err)
		}
		return abs, nil
	}
	exeName := "keplerd"
	if runtime.GOOS == "windows" {
		exeName = "keplerd.exe"
	}
	candidates := []string{
		filepath.Join("bin", exeName),
		filepath.Join("..", "bin", exeName),
		filepath.Join("..", "..", "bin", exeName),
	}
	for _, c := range candidates {
		if abs, err := filepath.Abs(c); err == nil {
			if _, err := os.Stat(abs); err == nil {
				return abs, nil
			}
		}
	}
	return "", errors.New("keplerd binary not found (build with `go build -o bin/keplerd ./cmd/keplerd` or pass --keplerd-bin)")
}

func resolveHarnessDir(configured string) (string, error) {
	check := func(dir string) (string, bool) {
		abs, err := filepath.Abs(dir)
		if err != nil {
			return "", false
		}
		entry := filepath.Join(abs, "apps", "worker", "src", "main.ts")
		if _, err := os.Stat(entry); err == nil {
			return abs, true
		}
		return "", false
	}
	if strings.TrimSpace(configured) != "" {
		if abs, ok := check(configured); ok {
			return abs, nil
		}
		return "", fmt.Errorf("reference worker entrypoint not found under %q", configured)
	}
	for _, c := range []string{
		filepath.Join("examples", "reference-worker"),
		filepath.Join("..", "examples", "reference-worker"),
		filepath.Join("..", "..", "examples", "reference-worker"),
		filepath.Join("..", "..", "..", "examples", "reference-worker"),
		// Legacy sibling checkout fallback
		filepath.Join("..", "Kepler-Harness"),
		filepath.Join("..", "..", "Kepler-Harness"),
		filepath.Join("..", "..", "..", "Kepler-Harness"),
	} {
		if abs, ok := check(c); ok {
			return abs, nil
		}
	}
	return "", errors.New("reference worker directory not found (pass --harness-dir pointing to examples/reference-worker)")
}
