package chaos

import (
	"fmt"
	"log/slog"
	"time"
)

const (
	DefaultSessions         = 50
	DefaultConcurrency      = 16
	DefaultWorkers          = 4
	DefaultKeplerdInstances = 1
	DefaultSeed             = int64(42)
	DefaultStepsPerSession  = 2
	DefaultTimeout          = 3 * time.Minute
	DefaultLeaseTTL         = 3 * time.Second
	DefaultIdempotencyTTL   = 5 * time.Second
	DefaultPollInterval     = 250 * time.Millisecond
	DefaultSideEffectDelay  = 25 * time.Millisecond
	DefaultWorkerRespawn    = 300 * time.Millisecond
	DefaultKeplerdDown      = 500 * time.Millisecond
)

// Config configures a Kepler chaos load and fault-injection run.
type Config struct {
	// Workload sizing
	Sessions        int           `json:"sessions"`
	Concurrency     int           `json:"concurrency"`
	Workers         int           `json:"workers"`
	StepsPerSession int           `json:"stepsPerSession"`
	Timeout         time.Duration `json:"timeout"`
	PollInterval    time.Duration `json:"pollInterval"`
	SideEffectDelay time.Duration `json:"sideEffectDelay"`

	// Runtime cluster topology
	KeplerdInstances int           `json:"keplerdInstances"`
	StoreBackend     string        `json:"storeBackend"` // "memory" | "postgres"
	DatabaseURL      string        `json:"databaseUrl,omitempty"`
	LeaseTTL         time.Duration `json:"leaseTtl"`
	IdempotencyTTL   time.Duration `json:"idempotencyTtl"`

	// Process paths (auto-detected if empty)
	KeplerdBin string `json:"keplerdBin,omitempty"`
	HarnessDir string `json:"harnessDir,omitempty"`
	NodeBin    string `json:"nodeBin,omitempty"`

	// Deterministic fault injection
	Seed                   int64         `json:"seed"`
	KillWorkerInterval     time.Duration `json:"killWorkerInterval"`
	KillWorkerProb         float64       `json:"killWorkerProb"`
	MaxWorkerKills         int           `json:"maxWorkerKills"`
	WorkerRespawnDelay     time.Duration `json:"workerRespawnDelay"`
	RestartKeplerdInterval time.Duration `json:"restartKeplerdInterval"`
	RestartKeplerdProb     float64       `json:"restartKeplerdProb"`
	MaxKeplerdRestarts     int           `json:"maxKeplerdRestarts"`
	KeplerdDownDuration    time.Duration `json:"keplerdDownDuration"`
	PGDisconnectInterval   time.Duration `json:"pgDisconnectInterval"`
	PGDisconnectProb       float64       `json:"pgDisconnectProb"`
	MaxPGDisconnects       int           `json:"maxPgDisconnects"`

	// Mock LLM fault parameters (seeded deterministically with Seed)
	LLMDelay         time.Duration `json:"llmDelay"`
	LLMJitter        time.Duration `json:"llmJitter"`
	LLMRate429       float64       `json:"llmRate429"`
	LLMRate5xx       float64       `json:"llmRate5xx"`
	LLMRateDrop      float64       `json:"llmRateDrop"`
	LLMRateMalformed float64       `json:"llmRateMalformed"`

	Logger *slog.Logger `json:"-"`
}

// Normalize fills defaults and validates Config parameters.
func (c Config) Normalize() (Config, error) {
	if c.Sessions <= 0 {
		c.Sessions = DefaultSessions
	}
	if c.Concurrency <= 0 {
		c.Concurrency = DefaultConcurrency
	}
	if c.Concurrency > c.Sessions {
		c.Concurrency = c.Sessions
	}
	if c.Workers <= 0 {
		c.Workers = DefaultWorkers
	}
	if c.KeplerdInstances <= 0 {
		c.KeplerdInstances = DefaultKeplerdInstances
	}
	if c.StepsPerSession <= 0 {
		c.StepsPerSession = DefaultStepsPerSession
	}
	if c.Timeout <= 0 {
		c.Timeout = DefaultTimeout
	}
	if c.LeaseTTL <= 0 {
		c.LeaseTTL = DefaultLeaseTTL
	}
	if c.IdempotencyTTL <= 0 {
		c.IdempotencyTTL = DefaultIdempotencyTTL
	}
	if c.PollInterval <= 0 {
		c.PollInterval = DefaultPollInterval
	}
	if c.SideEffectDelay < 0 {
		return c, fmt.Errorf("sideEffectDelay must be non-negative")
	}
	if c.Seed == 0 {
		c.Seed = DefaultSeed
	}
	if c.NodeBin == "" {
		c.NodeBin = "node"
	}
	if c.StoreBackend == "" {
		if c.DatabaseURL != "" {
			c.StoreBackend = "postgres"
		} else {
			c.StoreBackend = "memory"
		}
	}
	if c.StoreBackend != "memory" && c.StoreBackend != "postgres" {
		return c, fmt.Errorf("unsupported storeBackend %q (expected memory or postgres)", c.StoreBackend)
	}
	if c.StoreBackend == "postgres" && c.DatabaseURL == "" {
		return c, fmt.Errorf("databaseUrl is required when storeBackend=postgres")
	}
	if c.KeplerdInstances > 1 && c.StoreBackend != "postgres" {
		return c, fmt.Errorf("keplerdInstances=%d requires storeBackend=postgres", c.KeplerdInstances)
	}
	if c.WorkerRespawnDelay <= 0 {
		c.WorkerRespawnDelay = DefaultWorkerRespawn
	}
	if c.KeplerdDownDuration <= 0 {
		c.KeplerdDownDuration = DefaultKeplerdDown
	}
	if c.MaxWorkerKills == 0 && c.KillWorkerInterval > 0 && c.KillWorkerProb > 0 {
		c.MaxWorkerKills = 8
	}
	if c.MaxKeplerdRestarts == 0 && c.RestartKeplerdInterval > 0 && c.RestartKeplerdProb > 0 {
		c.MaxKeplerdRestarts = 2
	}
	if c.MaxPGDisconnects == 0 && c.PGDisconnectInterval > 0 && c.PGDisconnectProb > 0 {
		c.MaxPGDisconnects = 3
	}
	for name, rate := range map[string]float64{
		"killWorkerProb":     c.KillWorkerProb,
		"restartKeplerdProb": c.RestartKeplerdProb,
		"pgDisconnectProb":   c.PGDisconnectProb,
		"llmRate429":         c.LLMRate429,
		"llmRate5xx":         c.LLMRate5xx,
		"llmRateDrop":        c.LLMRateDrop,
		"llmRateMalformed":   c.LLMRateMalformed,
	} {
		if rate < 0 || rate > 1 {
			return c, fmt.Errorf("%s=%v must be within [0, 1]", name, rate)
		}
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c, nil
}

// FaultEvent records a single injected chaos fault with timestamp and target details.
type FaultEvent struct {
	TimestampMs int64  `json:"timestampMs"`
	Kind        string `json:"kind"` // "kill_worker" | "restart_keplerd" | "pg_disconnect"
	Target      string `json:"target"`
	Detail      string `json:"detail,omitempty"`
}

// EventRecord captures the normalized wire event fields needed for seq & terminal invariant checks.
type EventRecord struct {
	Seq        int64  `json:"seq"`
	Type       string `json:"type"`
	Status     string `json:"status,omitempty"`
	ToolCallID string `json:"toolCallId,omitempty"`
	ToolName   string `json:"name,omitempty"`
	IsError    bool   `json:"isError,omitempty"`
	Error      string `json:"error,omitempty"`
}

// SessionOutcome captures the observed execution lifecycle and terminal events of one chaos session.
type SessionOutcome struct {
	SessionID           string        `json:"sessionId"`
	Tag                 string        `json:"tag"`
	Status              string        `json:"status"`
	TerminalStatus      string        `json:"terminalStatus"` // "completed" | "dead_lettered" | "failed" | "cancelled" | "timeout"
	LastSeq             int64         `json:"lastSeq"`
	LeaseEpoch          int64         `json:"leaseEpoch"`
	ActiveWorkerID      string        `json:"activeWorkerId,omitempty"`
	StartedAtMs         int64         `json:"startedAtMs"`
	FinishedAtMs        int64         `json:"finishedAtMs"`
	DurationMs          int64         `json:"durationMs"`
	ExpectedSideEffects int           `json:"expectedSideEffects"`
	Events              []EventRecord `json:"events,omitempty"`
	Error               string        `json:"error,omitempty"`
}

// SideEffectStats summarizes exact invocation counts observed by the external side-effect upstream.
type SideEffectStats struct {
	ExpectedKeys  int            `json:"expectedKeys"`
	TotalHits     int            `json:"totalHits"`
	UniqueKeys    int            `json:"uniqueKeys"`
	DuplicateKeys map[string]int `json:"duplicateKeys,omitempty"`
	MissingKeys   []string       `json:"missingKeys,omitempty"`
	HitCounts     map[string]int `json:"hitCounts,omitempty"`
}

// DBInvariantSnapshot captures direct PostgreSQL invariant checks scoped to the sessions in a chaos run.
type DBInvariantSnapshot struct {
	TotalTasks              int   `json:"totalTasks"`
	NonTerminalTasks        int   `json:"nonTerminalTasks"`
	ActiveLeasedTasks       int   `json:"activeLeasedTasks"`
	DuplicateActiveLeases   int   `json:"duplicateActiveLeases"`
	LiveLeaseSamples        int   `json:"liveLeaseSamples"`
	LiveLeaseViolations     int   `json:"liveLeaseViolations"`
	EventSeqViolations      int   `json:"eventSeqViolations"`
	PendingIdempotencyLocks int   `json:"pendingIdempotencyLocks"`
	CompletedIdempotency    int   `json:"completedIdempotency"`
	RecoveredTasks          int   `json:"recoveredTasks"`
	MaxLeaseEpoch           int64 `json:"maxLeaseEpoch"`
}

// LatencyStats summarizes end-to-end session completion latencies in milliseconds.
type LatencyStats struct {
	Count int   `json:"count"`
	MinMs int64 `json:"minMs"`
	P50Ms int64 `json:"p50Ms"`
	P95Ms int64 `json:"p95Ms"`
	P99Ms int64 `json:"p99Ms"`
	MaxMs int64 `json:"maxMs"`
}

// InvariantCheck records the pass/fail result of one formal chaos invariant.
type InvariantCheck struct {
	Name    string   `json:"name"`
	Passed  bool     `json:"passed"`
	Summary string   `json:"summary"`
	Details []string `json:"details,omitempty"`
}

// VerificationReport aggregates all formal invariant checks and recovery metrics for a RunResult.
type VerificationReport struct {
	Passed           bool             `json:"passed"`
	Checks           []InvariantCheck `json:"checks"`
	Latency          LatencyStats     `json:"latency"`
	FailoverSessions int              `json:"failoverSessions"`
	RecoveryRatePct  float64          `json:"recoveryRatePct"`
}

// RunResult is the complete, JSON-serializable telemetry bundle returned by Orchestrator.Run.
type RunResult struct {
	Config          Config               `json:"config"`
	StartedAtMs     int64                `json:"startedAtMs"`
	FinishedAtMs    int64                `json:"finishedAtMs"`
	DurationMs      int64                `json:"durationMs"`
	CompletedCount  int                  `json:"completedCount"`
	FailedCount     int                  `json:"failedCount"`
	DeadLetterCount int                  `json:"deadLetterCount"`
	TimedOutCount   int                  `json:"timedOutCount"`
	LLMRequests     int64                `json:"llmRequests"`
	LLMFaults       map[string]int64     `json:"llmFaults,omitempty"`
	WorkerKills     int                  `json:"workerKills"`
	KeplerdRestarts int                  `json:"keplerdRestarts"`
	PGDisconnects   int                  `json:"pgDisconnects"`
	Faults          []FaultEvent         `json:"faults,omitempty"`
	SideEffects     SideEffectStats      `json:"sideEffects"`
	Sessions        []SessionOutcome     `json:"sessions"`
	DBAudit         *DBInvariantSnapshot `json:"dbAudit,omitempty"`
	Verification    *VerificationReport  `json:"verification,omitempty"`
}
