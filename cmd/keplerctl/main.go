package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/KailBug/Kepler/internal/chaos"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "keplerctl: %v\n", err)
		os.Exit(1)
	}
}

func defaultBaseURL() string {
	if v := strings.TrimSpace(os.Getenv("KEPLER_URL")); v != "" {
		return v
	}
	return "http://127.0.0.1:8080"
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	return runWithIO(ctx, args, os.Stdin, stdout, stderr)
}

func runWithIO(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		printRootUsage(stderr)
		return errors.New("subcommand required (status | review | sessions | chaos)")
	}

	switch args[0] {
	case "-h", "--help", "help":
		printRootUsage(stdout)
		return nil
	case "status":
		return runStatus(ctx, args[1:], stdout, stderr)
	case "review":
		return runReview(ctx, args[1:], stdin, stdout, stderr)
	case "sessions":
		return runSessions(ctx, args[1:], stdout, stderr)
	case "chaos":
		return runChaos(ctx, args[1:], stdout, stderr)
	default:
		printRootUsage(stderr)
		return fmt.Errorf("unknown subcommand %q", args[0])
	}
}

func printRootUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage: keplerctl <command> [flags]")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Commands:")
	fmt.Fprintln(w, "  status     Inspect keplerd status, online workers, tools, staged ledger, and warm pool")
	fmt.Fprintln(w, "  review     Review & batch-commit staged external side effects (\"Morning Commit\" CLI/TUI)")
	fmt.Fprintln(w, "  sessions   Manage sessions (list | create | get | send | cancel | approve)")
	fmt.Fprintln(w, "  chaos      Run concurrent chaos load & fault-injection suites (chaos run)")
}

func runStatus(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	baseURL := fs.String("url", defaultBaseURL(), "keplerd base URL")
	asJSON := fs.Bool("json", false, "output raw JSON")
	timeout := fs.Duration("timeout", 10*time.Second, "request timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}

	client := NewClient(*baseURL, *timeout)
	st, err := client.Status(ctx)
	if err != nil {
		return err
	}
	workers, _ := client.ListWorkers(ctx)
	tools, _ := client.ListTools(ctx)
	staged, _ := client.ListLedger(ctx, LedgerListFilter{Status: "staged", Limit: 500})

	if *asJSON {
		return writePrettyJSON(stdout, map[string]any{
			"status":        st,
			"workers":       workers,
			"tools":         tools,
			"stagedPending": len(staged),
		})
	}

	online := 0
	for _, w := range workers {
		if w.Status == "online" {
			online++
		}
	}
	fmt.Fprintf(stdout, "Service:  %s (%s)\n", st.Service, st.Status)
	fmt.Fprintf(stdout, "URL:      %s\n", *baseURL)
	fmt.Fprintf(stdout, "Modules:  %s\n", strings.Join(st.Modules, ", "))
	fmt.Fprintf(stdout, "Workers:  %d online / %d total\n", online, len(workers))
	fmt.Fprintf(stdout, "Tools:    %d registered\n", len(tools))
	fmt.Fprintf(stdout, "Staged:   %d pending review\n", len(staged))
	if st.SandboxPool != nil {
		fmt.Fprintf(stdout, "WarmPool: idle=%v inUse=%v warming=%v hitRate=%v\n",
			st.SandboxPool["idle"], st.SandboxPool["inUse"], st.SandboxPool["warming"], st.SandboxPool["hitRate"])
	}
	return nil
}

func runSessions(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New("sessions requires an action: list | create | get | send | cancel | approve")
	}
	action := args[0]
	rest := args[1:]

	switch action {
	case "list":
		fs := flag.NewFlagSet("sessions list", flag.ContinueOnError)
		fs.SetOutput(stderr)
		baseURL := fs.String("url", defaultBaseURL(), "keplerd base URL")
		agentID := fs.String("agent", "", "filter by agentId")
		limit := fs.Int("limit", 25, "max sessions to return")
		asJSON := fs.Bool("json", false, "output JSON")
		timeout := fs.Duration("timeout", 10*time.Second, "request timeout")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		sessions, err := NewClient(*baseURL, *timeout).ListSessions(ctx, *agentID, *limit)
		if err != nil {
			return err
		}
		if *asJSON {
			return writePrettyJSON(stdout, sessions)
		}
		tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "ID\tAGENT\tSTATUS\tEPOCH\tSEQ\tWORKER")
		for _, s := range sessions {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%d\t%s\n", s.ID, s.AgentID, s.Status, s.LeaseEpoch, s.LastSeq, s.ActiveWorkerID)
		}
		return tw.Flush()

	case "create":
		fs := flag.NewFlagSet("sessions create", flag.ContinueOnError)
		fs.SetOutput(stderr)
		baseURL := fs.String("url", defaultBaseURL(), "keplerd base URL")
		agentID := fs.String("agent", "kepler-default", "agentId for the session")
		asJSON := fs.Bool("json", false, "output JSON")
		timeout := fs.Duration("timeout", 10*time.Second, "request timeout")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		sess, err := NewClient(*baseURL, *timeout).CreateSession(ctx, *agentID)
		if err != nil {
			return err
		}
		if *asJSON {
			return writePrettyJSON(stdout, sess)
		}
		fmt.Fprintf(stdout, "Created session %s (agent=%s status=%s)\n", sess.ID, sess.AgentID, sess.Status)
		return nil

	case "get":
		fs := flag.NewFlagSet("sessions get", flag.ContinueOnError)
		fs.SetOutput(stderr)
		baseURL := fs.String("url", defaultBaseURL(), "keplerd base URL")
		asJSON := fs.Bool("json", false, "output JSON")
		timeout := fs.Duration("timeout", 10*time.Second, "request timeout")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if fs.NArg() < 1 {
			return errors.New("sessions get requires <session-id>")
		}
		detail, err := NewClient(*baseURL, *timeout).GetSession(ctx, fs.Arg(0))
		if err != nil {
			return err
		}
		if *asJSON {
			return writePrettyJSON(stdout, detail)
		}
		fmt.Fprintf(stdout, "Session: %s\nAgent:   %s\nStatus:  %s\nEpoch:   %d\nEvents:  %d\n",
			detail.Session.ID, detail.Session.AgentID, detail.Session.Status, detail.Session.LeaseEpoch, len(detail.Events))
		return nil

	case "send":
		fs := flag.NewFlagSet("sessions send", flag.ContinueOnError)
		fs.SetOutput(stderr)
		baseURL := fs.String("url", defaultBaseURL(), "keplerd base URL")
		asJSON := fs.Bool("json", false, "output JSON")
		timeout := fs.Duration("timeout", 10*time.Second, "request timeout")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if fs.NArg() < 2 {
			return errors.New("sessions send requires <session-id> <message>")
		}
		resp, err := NewClient(*baseURL, *timeout).SendMessage(ctx, fs.Arg(0), strings.Join(fs.Args()[1:], " "))
		if err != nil {
			return err
		}
		if *asJSON {
			return writePrettyJSON(stdout, resp)
		}
		fmt.Fprintf(stdout, "Submitted turn %s\n", resp["turnId"])
		return nil

	case "cancel":
		fs := flag.NewFlagSet("sessions cancel", flag.ContinueOnError)
		fs.SetOutput(stderr)
		baseURL := fs.String("url", defaultBaseURL(), "keplerd base URL")
		timeout := fs.Duration("timeout", 10*time.Second, "request timeout")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if fs.NArg() < 1 {
			return errors.New("sessions cancel requires <session-id>")
		}
		if err := NewClient(*baseURL, *timeout).CancelSession(ctx, fs.Arg(0)); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "Cancelled session %s\n", fs.Arg(0))
		return nil

	case "approve":
		fs := flag.NewFlagSet("sessions approve", flag.ContinueOnError)
		fs.SetOutput(stderr)
		baseURL := fs.String("url", defaultBaseURL(), "keplerd base URL")
		reject := fs.Bool("reject", false, "reject instead of approve")
		reason := fs.String("reason", "", "optional approval/rejection reason")
		timeout := fs.Duration("timeout", 10*time.Second, "request timeout")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if fs.NArg() < 2 {
			return errors.New("sessions approve requires <session-id> <tool-call-id>")
		}
		approved := !*reject
		if err := NewClient(*baseURL, *timeout).ResolveApproval(ctx, fs.Arg(0), fs.Arg(1), approved, *reason); err != nil {
			return err
		}
		verb := "Approved"
		if !approved {
			verb = "Rejected"
		}
		fmt.Fprintf(stdout, "%s tool call %s in session %s\n", verb, fs.Arg(1), fs.Arg(0))
		return nil

	default:
		return fmt.Errorf("unknown sessions action %q (expected list | create | get | send | cancel | approve)", action)
	}
}

func runChaos(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 || args[0] != "run" {
		return errors.New("usage: keplerctl chaos run [flags]")
	}

	fs := flag.NewFlagSet("chaos run", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var cfg chaos.Config
	var outputJSON string
	fs.IntVar(&cfg.Sessions, "sessions", chaos.DefaultSessions, "number of concurrent long-task sessions")
	fs.IntVar(&cfg.Concurrency, "concurrency", chaos.DefaultConcurrency, "session submission concurrency")
	fs.IntVar(&cfg.Workers, "workers", chaos.DefaultWorkers, "number of managed Harness Worker processes")
	fs.IntVar(&cfg.StepsPerSession, "steps", chaos.DefaultStepsPerSession, "side-effecting tool calls per session")
	fs.IntVar(&cfg.KeplerdInstances, "keplerd-instances", chaos.DefaultKeplerdInstances, "number of keplerd instances (>1 requires postgres)")
	fs.StringVar(&cfg.StoreBackend, "store", "", "store backend (memory | postgres; auto postgres if --database-url is set)")
	fs.StringVar(&cfg.DatabaseURL, "database-url", os.Getenv("KEPLER_DATABASE_URL"), "PostgreSQL DSN for postgres chaos mode")
	fs.Int64Var(&cfg.Seed, "seed", chaos.DefaultSeed, "deterministic RNG seed for all fault injectors")
	fs.DurationVar(&cfg.Timeout, "timeout", chaos.DefaultTimeout, "overall chaos run timeout")
	fs.DurationVar(&cfg.LeaseTTL, "lease-ttl", chaos.DefaultLeaseTTL, "worker task lease TTL")
	fs.DurationVar(&cfg.IdempotencyTTL, "idempotency-ttl", chaos.DefaultIdempotencyTTL, "gateway in_progress idempotency lock TTL")
	fs.DurationVar(&cfg.SideEffectDelay, "side-effect-delay", chaos.DefaultSideEffectDelay, "artificial delay in side-effect upstream")
	fs.StringVar(&cfg.KeplerdBin, "keplerd-bin", "", "path to keplerd binary (auto-detected if empty)")
	fs.StringVar(&cfg.HarnessDir, "harness-dir", "", "path to reference worker fixture (auto-detects examples/reference-worker if empty)")

	fs.DurationVar(&cfg.KillWorkerInterval, "kill-worker-interval", 0, "interval between random worker SIGKILL checks (e.g. 1.5s)")
	fs.Float64Var(&cfg.KillWorkerProb, "kill-worker-prob", 0, "probability [0,1] of killing a worker on each tick")
	fs.IntVar(&cfg.MaxWorkerKills, "max-worker-kills", 8, "maximum worker kills per run")
	fs.DurationVar(&cfg.RestartKeplerdInterval, "restart-keplerd-interval", 0, "interval between keplerd restart checks")
	fs.Float64Var(&cfg.RestartKeplerdProb, "restart-keplerd-prob", 0, "probability [0,1] of restarting a keplerd instance on each tick")
	fs.IntVar(&cfg.MaxKeplerdRestarts, "max-keplerd-restarts", 2, "maximum keplerd restarts per run")
	fs.DurationVar(&cfg.PGDisconnectInterval, "pg-disconnect-interval", 0, "interval between PostgreSQL disconnect checks")
	fs.Float64Var(&cfg.PGDisconnectProb, "pg-disconnect-prob", 0, "probability [0,1] of terminating a PG backend connection")

	fs.DurationVar(&cfg.LLMDelay, "llm-delay", 20*time.Millisecond, "base Mock LLM latency")
	fs.DurationVar(&cfg.LLMJitter, "llm-jitter", 20*time.Millisecond, "Mock LLM latency jitter")
	fs.Float64Var(&cfg.LLMRate429, "llm-rate-429", 0, "probability [0,1] of Mock LLM 429 rate-limit fault")
	fs.Float64Var(&cfg.LLMRate5xx, "llm-rate-5xx", 0, "probability [0,1] of Mock LLM 5xx fault")
	fs.Float64Var(&cfg.LLMRateDrop, "llm-rate-drop", 0, "probability [0,1] of Mock LLM mid-stream disconnect")
	fs.Float64Var(&cfg.LLMRateMalformed, "llm-rate-malformed", 0, "probability [0,1] of Mock LLM malformed JSON")
	fs.StringVar(&outputJSON, "output-json", "", "optional path to save RunResult JSON")

	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	cfg.Logger = slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	orch, err := chaos.NewOrchestrator(cfg)
	if err != nil {
		return err
	}

	res, err := orch.Run(ctx)
	if err != nil {
		return err
	}

	if res.Verification == nil {
		v := chaos.Verify(res)
		res.Verification = &v
	}

	if outputJSON != "" {
		raw, _ := json.MarshalIndent(res, "", "  ")
		if writeErr := os.WriteFile(outputJSON, raw, 0o644); writeErr != nil {
			return fmt.Errorf("write %s: %w", outputJSON, writeErr)
		}
	}

	fmt.Fprintf(stdout, "\n=== Kepler Chaos Run Summary (seed=%d) ===\n", res.Config.Seed)
	fmt.Fprintf(stdout, "Duration:        %dms\n", res.DurationMs)
	fmt.Fprintf(stdout, "Sessions:        %d completed / %d dead_letter / %d failed / %d timeout (total=%d)\n",
		res.CompletedCount, res.DeadLetterCount, res.FailedCount, res.TimedOutCount, len(res.Sessions))
	fmt.Fprintf(stdout, "Side Effects:    %d hits / %d unique / %d expected (duplicates=%d, missing=%d)\n",
		res.SideEffects.TotalHits, res.SideEffects.UniqueKeys, res.SideEffects.ExpectedKeys,
		len(res.SideEffects.DuplicateKeys), len(res.SideEffects.MissingKeys))
	fmt.Fprintf(stdout, "Faults Injected: workerKills=%d keplerdRestarts=%d pgDisconnects=%d llmFaults=%v\n",
		res.WorkerKills, res.KeplerdRestarts, res.PGDisconnects, res.LLMFaults)
	chaos.FormatVerificationTable(stdout, res)

	if !res.Verification.Passed {
		return fmt.Errorf("chaos invariant verification FAILED (completed=%d/%d, duplicates=%d, missing=%d)",
			res.CompletedCount, len(res.Sessions), len(res.SideEffects.DuplicateKeys), len(res.SideEffects.MissingKeys))
	}
	return nil
}

func writePrettyJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
