package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/controlplane"
	"github.com/KailBug/Kepler/internal/gateway"
	"github.com/KailBug/Kepler/internal/sqlitedb"
	"github.com/jackc/pgx/v5/pgxpool"
)

type ledgerStoreFactory func(t *testing.T) (store gateway.Store, ledger gateway.LedgerStore, advance func(time.Duration))

func runLedgerStoreContractSuite(t *testing.T, newStore ledgerStoreFactory) {
	t.Run("FullLifecycleStagedApprovedExecutingCommittedCompensated", func(t *testing.T) {
		ctx := context.Background()
		_, ledger, advance := newStore(t)

		// 1. Stage entry -> idempotent on duplicate IdempotencyKey
		staged, created, err := ledger.StageSideEffect(ctx, gateway.SideEffectEntry{
			IdempotencyKey: "idem-full-1",
			TenantID:       "eng",
			AgentID:        "claude-code",
			SessionID:      "sess-1",
			TurnID:         "turn-1",
			ToolCallID:     "tc-1",
			ToolName:       "http_proxy",
			Arguments:      json.RawMessage(`{"target":"github","method":"POST","path":"/pulls"}`),
			Classification: gateway.ClassExternalWrite,
			RiskLevel:      controlplane.RiskMedium,
			Target:         "api.github.com",
			HTTPMethod:     "POST",
			Reason:         "external write staged",
		})
		if err != nil || !created || staged.ID == "" || staged.Status != gateway.LedgerStatusStaged || staged.StagedAtMs == 0 {
			t.Fatalf("StageSideEffect(1): entry=%+v created=%v err=%v", staged, created, err)
		}
		dup, created2, err := ledger.StageSideEffect(ctx, gateway.SideEffectEntry{
			IdempotencyKey: "idem-full-1",
			ToolName:       "http_proxy",
		})
		if err != nil || created2 || dup.ID != staged.ID || dup.Status != gateway.LedgerStatusStaged {
			t.Fatalf("StageSideEffect(dup): entry=%+v created=%v err=%v", dup, created2, err)
		}

		// Lookup works by both ledger ID and IdempotencyKey.
		byID, err := ledger.GetSideEffect(ctx, staged.ID)
		if err != nil || byID.IdempotencyKey != "idem-full-1" {
			t.Fatalf("GetSideEffect(id): entry=%+v err=%v", byID, err)
		}
		byKey, err := ledger.GetSideEffect(ctx, "idem-full-1")
		if err != nil || byKey.ID != staged.ID {
			t.Fatalf("GetSideEffect(key): entry=%+v err=%v", byKey, err)
		}

		// Cannot execute or compensate while still staged.
		if _, _, err := ledger.BeginApprovedExecution(ctx, staged.ID, 1); !errors.Is(err, gateway.ErrInvalidLedgerTransition) {
			t.Fatalf("BeginApprovedExecution(staged) err = %v, want ErrInvalidLedgerTransition", err)
		}
		if _, err := ledger.CompensateSideEffect(ctx, staged.ID, "alice", "nope"); !errors.Is(err, gateway.ErrInvalidLedgerTransition) {
			t.Fatalf("CompensateSideEffect(staged) err = %v, want ErrInvalidLedgerTransition", err)
		}

		// 2. Approve: staged -> approved
		advance(5 * time.Second)
		approved, err := ledger.ApproveSideEffect(ctx, staged.ID, "alice", "LGTM")
		if err != nil || approved.Status != gateway.LedgerStatusApproved || approved.Reviewer != "alice" || approved.ReviewNote != "LGTM" || approved.ApprovedAtMs <= staged.StagedAtMs {
			t.Fatalf("ApproveSideEffect: entry=%+v err=%v", approved, err)
		}
		// Double approve rejected.
		if _, err := ledger.ApproveSideEffect(ctx, staged.ID, "bob", "dup"); !errors.Is(err, gateway.ErrInvalidLedgerTransition) {
			t.Fatalf("ApproveSideEffect(already approved) err = %v, want ErrInvalidLedgerTransition", err)
		}

		// 3. Begin execution: approved -> executing
		advance(2 * time.Second)
		exec1, acquired, err := ledger.BeginApprovedExecution(ctx, staged.ID, 1)
		if err != nil || !acquired || exec1.Status != gateway.LedgerStatusExecuting || exec1.LeaseEpoch != 1 || exec1.LeaseExpiresAtMs <= 0 {
			t.Fatalf("BeginApprovedExecution(1): entry=%+v acq=%v err=%v", exec1, acquired, err)
		}
		// Concurrent execution while unexpired returns ErrIdempotencyInProgress.
		if _, _, err := ledger.BeginApprovedExecution(ctx, staged.ID, 2); !errors.Is(err, gateway.ErrIdempotencyInProgress) {
			t.Fatalf("BeginApprovedExecution(in-flight) err = %v, want ErrIdempotencyInProgress", err)
		}

		// 4. Abort execution reverts executing -> approved (preserving reviewer approval!)
		if err := ledger.AbortApprovedExecution(ctx, staged.ID, 1); err != nil {
			t.Fatalf("AbortApprovedExecution: %v", err)
		}
		afterAbort, err := ledger.GetSideEffect(ctx, staged.ID)
		if err != nil || afterAbort.Status != gateway.LedgerStatusApproved || afterAbort.Reviewer != "alice" {
			t.Fatalf("after abort expected approved with reviewer preserved: entry=%+v err=%v", afterAbort, err)
		}

		// 5. Re-execute and commit: approved -> executing (epoch=2) -> committed
		advance(2 * time.Second)
		exec2, acquired, err := ledger.BeginApprovedExecution(ctx, staged.ID, 0)
		if err != nil || !acquired || exec2.LeaseEpoch != 2 {
			t.Fatalf("BeginApprovedExecution(2): entry=%+v acq=%v err=%v", exec2, acquired, err)
		}
		// Stale epoch commit must fail.
		if _, err := ledger.CommitSideEffect(ctx, staged.ID, 1, gateway.CallResult{Content: "stale"}); !errors.Is(err, gateway.ErrIdempotencyStaleEpoch) {
			t.Fatalf("CommitSideEffect(stale epoch=1) err = %v, want ErrIdempotencyStaleEpoch", err)
		}
		committed, err := ledger.CommitSideEffect(ctx, staged.ID, exec2.LeaseEpoch, gateway.CallResult{Content: "PR #42 created"})
		if err != nil || committed.Status != gateway.LedgerStatusCommitted || committed.Result == nil || committed.Result.Content != "PR #42 created" || committed.CommittedAtMs == 0 {
			t.Fatalf("CommitSideEffect: entry=%+v err=%v", committed, err)
		}
		// Replay after commit returns cached entry without re-acquiring!
		replay, acquired, err := ledger.BeginApprovedExecution(ctx, staged.ID, 3)
		if err != nil || acquired || replay.Status != gateway.LedgerStatusCommitted || replay.Result == nil || replay.Result.Content != "PR #42 created" {
			t.Fatalf("BeginApprovedExecution(replay): entry=%+v acq=%v err=%v", replay, acquired, err)
		}
		// Cannot drop a committed entry.
		if _, err := ledger.DropSideEffect(ctx, staged.ID, "alice", "too late"); !errors.Is(err, gateway.ErrInvalidLedgerTransition) {
			t.Fatalf("DropSideEffect(committed) err = %v, want ErrInvalidLedgerTransition", err)
		}

		// 6. Compensate: committed -> compensated
		advance(5 * time.Second)
		comp, err := ledger.CompensateSideEffect(ctx, staged.ID, "oncall", "reverted PR #42")
		if err != nil || comp.Status != gateway.LedgerStatusCompensated || comp.CompensationNote != "reverted PR #42" || comp.CompensatedAtMs == 0 {
			t.Fatalf("CompensateSideEffect: entry=%+v err=%v", comp, err)
		}
		// Terminal compensated rejects further transitions.
		if _, err := ledger.CompensateSideEffect(ctx, staged.ID, "oncall", "again"); !errors.Is(err, gateway.ErrInvalidLedgerTransition) {
			t.Fatalf("CompensateSideEffect(terminal) err = %v, want ErrInvalidLedgerTransition", err)
		}
	})

	t.Run("DropFromStagedAndApprovedAndReaperRevertsExpiredExecution", func(t *testing.T) {
		ctx := context.Background()
		store, ledger, advance := newStore(t)

		// Drop directly from staged.
		e1, _, err := ledger.StageSideEffect(ctx, gateway.SideEffectEntry{
			IdempotencyKey: "idem-drop-staged",
			SessionID:      "sess-drop",
			ToolName:       "github.delete_repo",
		})
		if err != nil {
			t.Fatalf("StageSideEffect(1): %v", err)
		}
		dropped1, err := ledger.DropSideEffect(ctx, e1.ID, "sec-ops", "too risky")
		if err != nil || dropped1.Status != gateway.LedgerStatusDropped || dropped1.DroppedAtMs == 0 {
			t.Fatalf("DropSideEffect(staged): entry=%+v err=%v", dropped1, err)
		}
		if _, _, err := ledger.BeginApprovedExecution(ctx, e1.ID, 1); !errors.Is(err, gateway.ErrSideEffectDropped) {
			t.Fatalf("BeginApprovedExecution(dropped) err = %v, want ErrSideEffectDropped", err)
		}

		// Drop from approved.
		e2, _, err := ledger.StageSideEffect(ctx, gateway.SideEffectEntry{
			IdempotencyKey: "idem-drop-approved",
			SessionID:      "sess-drop",
			ToolName:       "slack.post_message",
		})
		if err != nil {
			t.Fatalf("StageSideEffect(2): %v", err)
		}
		if _, err := ledger.ApproveSideEffect(ctx, e2.ID, "alice", "ok"); err != nil {
			t.Fatalf("ApproveSideEffect: %v", err)
		}
		dropped2, err := ledger.DropSideEffect(ctx, e2.ID, "alice", "changed mind")
		if err != nil || dropped2.Status != gateway.LedgerStatusDropped {
			t.Fatalf("DropSideEffect(approved): entry=%+v err=%v", dropped2, err)
		}

		// Reaper must revert an expired executing staged entry back to approved (NEVER delete it!).
		e3, _, err := ledger.StageSideEffect(ctx, gateway.SideEffectEntry{
			IdempotencyKey: "idem-reap-revert",
			SessionID:      "sess-reap",
			ToolName:       "http_proxy",
		})
		if err != nil {
			t.Fatalf("StageSideEffect(3): %v", err)
		}
		if _, err := ledger.ApproveSideEffect(ctx, e3.ID, "alice", "go"); err != nil {
			t.Fatalf("ApproveSideEffect(3): %v", err)
		}
		if _, acq, err := ledger.BeginApprovedExecution(ctx, e3.ID, 1); err != nil || !acq {
			t.Fatalf("BeginApprovedExecution(3): acq=%v err=%v", acq, err)
		}
		advance(45 * time.Second)
		reaped, err := store.ReapExpiredIdempotency(ctx)
		if err != nil || reaped != 1 {
			t.Fatalf("ReapExpiredIdempotency: reaped=%d err=%v, want 1", reaped, err)
		}
		recovered, err := ledger.GetSideEffect(ctx, e3.ID)
		if err != nil || recovered.Status != gateway.LedgerStatusApproved || recovered.LeaseExpiresAtMs != 0 {
			t.Fatalf("expected reaped staged entry reverted to approved: entry=%+v err=%v", recovered, err)
		}

		// ListSideEffects filtering by status and session.
		droppedList, err := ledger.ListSideEffects(ctx, gateway.LedgerFilter{SessionID: "sess-drop", Status: gateway.LedgerStatusDropped})
		if err != nil || len(droppedList) != 2 {
			t.Fatalf("ListSideEffects(dropped): len=%d err=%v", len(droppedList), err)
		}
		approvedList, err := ledger.ListSideEffects(ctx, gateway.LedgerFilter{Status: gateway.LedgerStatusApproved})
		if err != nil || len(approvedList) != 1 || approvedList[0].ID != e3.ID {
			t.Fatalf("ListSideEffects(approved): entries=%+v err=%v", approvedList, err)
		}
	})

	t.Run("ConcurrentBeginApprovedExecutionSingleWinner", func(t *testing.T) {
		ctx := context.Background()
		_, ledger, _ := newStore(t)

		e, _, err := ledger.StageSideEffect(ctx, gateway.SideEffectEntry{
			IdempotencyKey: "idem-race-exec",
			ToolName:       "http_proxy",
		})
		if err != nil {
			t.Fatalf("StageSideEffect: %v", err)
		}
		if _, err := ledger.ApproveSideEffect(ctx, e.ID, "alice", "ok"); err != nil {
			t.Fatalf("ApproveSideEffect: %v", err)
		}

		const racers = 8
		var (
			wonCount        atomic.Int32
			inProgressCount atomic.Int32
			wg              sync.WaitGroup
		)
		start := make(chan struct{})
		for range racers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, acq, err := ledger.BeginApprovedExecution(ctx, e.ID, 0)
				if err == nil && acq {
					wonCount.Add(1)
				} else if errors.Is(err, gateway.ErrIdempotencyInProgress) || errors.Is(err, gateway.ErrIdempotencyStaleEpoch) {
					inProgressCount.Add(1)
				} else {
					t.Errorf("unexpected race error: acq=%v err=%v", acq, err)
				}
			}()
		}
		close(start)
		wg.Wait()

		if wonCount.Load() != 1 || inProgressCount.Load() != racers-1 {
			t.Fatalf("concurrent BeginApprovedExecution: won=%d conflicts=%d, want 1 / %d", wonCount.Load(), inProgressCount.Load(), racers-1)
		}
	})
}

func TestMemoryLedgerStoreContract(t *testing.T) {
	runLedgerStoreContractSuite(t, func(t *testing.T) (gateway.Store, gateway.LedgerStore, func(time.Duration)) {
		now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
		var mu sync.RWMutex
		s := gateway.NewMemoryStore().
			WithClock(func() time.Time {
				mu.RLock()
				defer mu.RUnlock()
				return now
			}).
			WithLeaseTTL(30 * time.Second)
		return s, s, func(d time.Duration) {
			mu.Lock()
			now = now.Add(d)
			mu.Unlock()
		}
	})
}

func TestSQLiteLedgerStoreContract(t *testing.T) {
	runLedgerStoreContractSuite(t, func(t *testing.T) (gateway.Store, gateway.LedgerStore, func(time.Duration)) {
		ctx := context.Background()
		dbPath := filepath.Join(t.TempDir(), "ledger.db")
		db, err := sqlitedb.Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("sqlitedb.Open: %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })

		now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
		var mu sync.RWMutex
		s := gateway.NewSQLiteStore(db).
			WithClock(func() time.Time {
				mu.RLock()
				defer mu.RUnlock()
				return now
			}).
			WithLeaseTTL(30 * time.Second)
		if err := s.Migrate(ctx); err != nil {
			t.Fatalf("Migrate: %v", err)
		}
		return s, s, func(d time.Duration) {
			mu.Lock()
			now = now.Add(d)
			mu.Unlock()
		}
	})
}

func TestPostgresLedgerStoreContract(t *testing.T) {
	dsn := os.Getenv("KEPLER_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set KEPLER_TEST_DATABASE_URL to run PostgreSQL ledger store contract tests")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)

	base := gateway.NewPostgresStore(pool)
	if err := base.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	runLedgerStoreContractSuite(t, func(t *testing.T) (gateway.Store, gateway.LedgerStore, func(time.Duration)) {
		if _, err := pool.Exec(ctx, `TRUNCATE TABLE tool_idempotency, tool_audit_logs`); err != nil {
			t.Fatalf("TRUNCATE: %v", err)
		}
		now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
		var mu sync.RWMutex
		s := gateway.NewPostgresStore(pool).
			WithClock(func() time.Time {
				mu.RLock()
				defer mu.RUnlock()
				return now
			}).
			WithLeaseTTL(30 * time.Second)
		return s, s, func(d time.Duration) {
			mu.Lock()
			now = now.Add(d)
			mu.Unlock()
		}
	})
}

func TestSideEffectReadOnlyPassthroughVsWriteStagingAndHTTPAPI(t *testing.T) {
	ctx := context.Background()
	const secret = "sk-live-kepler-ledger-987654"

	var (
		getHits    atomic.Int32
		postHits   atomic.Int32
		deleteHits atomic.Int32
	)
	upstreamHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			getHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"items":[1,2],"echo":"` + r.Header.Get("Authorization") + `"}`))
		case http.MethodPost:
			postHits.Add(1)
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"created":true,"echo":"` + r.Header.Get("Authorization") + `"}`))
		case http.MethodDelete:
			deleteHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"deleted":true}`))
		}
	}))
	defer upstreamHTTP.Close()

	// Persistent SQLite backing store to verify real SQLite ledger behavior end-to-end.
	db, err := sqlitedb.Open(ctx, filepath.Join(t.TempDir(), "kepler-ledger.db"))
	if err != nil {
		t.Fatalf("sqlitedb.Open: %v", err)
	}
	defer db.Close()
	sqliteStore := gateway.NewSQLiteStore(db)
	if err := sqliteStore.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	gw := gateway.New(sqliteStore)

	policy, err := controlplane.ParsePolicy([]byte(`
default_effect: allow
side_effects:
  mode: auto
  default_write_effect: stage
  read_only_passthrough: true
  http_rules:
    - methods: ["GET", "HEAD", "OPTIONS"]
      domains: ["*"]
      effect: allow
    - methods: ["DELETE"]
      domains: ["*"]
      effect: stage
      risk_level: high
      reason: "HTTP DELETE requires explicit review"
`))
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	gw.SetPolicy(policy)

	if err := gateway.RegisterCredentialProxyTool(gw, gateway.CredentialProxyOptions{
		Bindings: []gateway.CredentialBinding{{
			Name:           "billing",
			BaseURL:        upstreamHTTP.URL,
			Secret:         secret,
			AllowedMethods: []string{"GET", "POST", "DELETE"},
		}},
	}); err != nil {
		t.Fatalf("RegisterCredentialProxyTool: %v", err)
	}

	var readToolHits, writeToolHits, unannotatedHits, localHits atomic.Int32
	_ = gw.Register(gateway.Tool{
		Metadata: gateway.ToolMetadata{
			Name:        "docs.search",
			Description: "Read-only documentation search",
			Annotations: &gateway.ToolAnnotations{ReadOnlyHint: gateway.BoolPtr(true), OpenWorldHint: gateway.BoolPtr(true)},
		},
		Handler: func(ctx context.Context, call gateway.CallContext, args json.RawMessage) (gateway.CallResult, error) {
			readToolHits.Add(1)
			return gateway.CallResult{Content: "docs result"}, nil
		},
	})
	_ = gw.Register(gateway.Tool{
		Metadata: gateway.ToolMetadata{
			Name:        "github.merge_pr",
			Description: "Merge pull request",
			Annotations: &gateway.ToolAnnotations{DestructiveHint: gateway.BoolPtr(true), OpenWorldHint: gateway.BoolPtr(true)},
		},
		Handler: func(ctx context.Context, call gateway.CallContext, args json.RawMessage) (gateway.CallResult, error) {
			writeToolHits.Add(1)
			return gateway.CallResult{Content: "merged pr"}, nil
		},
	})
	_ = gw.Register(gateway.Tool{
		Metadata: gateway.ToolMetadata{
			Name:        "ext.unknown_tool",
			Description: "Unannotated external tool (conservative default must stage)",
		},
		Handler: func(ctx context.Context, call gateway.CallContext, args json.RawMessage) (gateway.CallResult, error) {
			unannotatedHits.Add(1)
			return gateway.CallResult{Content: "executed"}, nil
		},
	})
	_ = gw.Register(gateway.Tool{
		Metadata: gateway.ToolMetadata{
			Name:        "local.sandbox_eval",
			Description: "Closed-world local sandbox compute",
			Annotations: &gateway.ToolAnnotations{OpenWorldHint: gateway.BoolPtr(false), ReadOnlyHint: gateway.BoolPtr(false)},
		},
		Handler: func(ctx context.Context, call gateway.CallContext, args json.RawMessage) (gateway.CallResult, error) {
			localHits.Add(1)
			return gateway.CallResult{Content: "42"}, nil
		},
	})

	// 1. Read-Only Passthrough: http_proxy GET, docs.search (readOnlyHint=true), and local sandbox compute execute immediately!
	resGet, err := gw.CallTool(ctx, "http_proxy", gateway.CallContext{SessionID: "s-1"}, json.RawMessage(`{"target":"billing","method":"GET","path":"/items"}`))
	if err != nil || resGet.IsError || getHits.Load() != 1 || strings.Contains(resGet.Content, secret) {
		t.Fatalf("http_proxy GET passthrough failed: res=%+v hits=%d err=%v", resGet, getHits.Load(), err)
	}
	resDocs, err := gw.CallTool(ctx, "docs.search", gateway.CallContext{SessionID: "s-1"}, json.RawMessage(`{"q":"kepler"}`))
	if err != nil || resDocs.Content != "docs result" || readToolHits.Load() != 1 {
		t.Fatalf("readOnlyHint=true passthrough failed: res=%+v hits=%d err=%v", resDocs, readToolHits.Load(), err)
	}
	resLocal, err := gw.CallTool(ctx, "local.sandbox_eval", gateway.CallContext{SessionID: "s-1"}, json.RawMessage(`{}`))
	if err != nil || resLocal.Content != "42" || localHits.Load() != 1 {
		t.Fatalf("openWorldHint=false passthrough failed: res=%+v hits=%d err=%v", resLocal, localHits.Load(), err)
	}

	// 2. External Write Interception: http_proxy POST, http_proxy DELETE, destructive tool, and unannotated tool MUST stage without executing!
	resPost, err := gw.CallTool(ctx, "http_proxy", gateway.CallContext{
		SessionID:      "s-1",
		AgentID:        "claude-code",
		IdempotencyKey: "charge-100",
	}, json.RawMessage(`{"target":"billing","method":"POST","path":"/charges","body":{"amount":100}}`))
	if err != nil || resPost.IsError || postHits.Load() != 0 {
		t.Fatalf("http_proxy POST should be staged without hitting upstream: res=%+v hits=%d err=%v", resPost, postHits.Load(), err)
	}
	var postReceipt gateway.StagedReceipt
	if err := json.Unmarshal([]byte(resPost.Content), &postReceipt); err != nil || !postReceipt.Staged || postReceipt.Status != gateway.LedgerStatusStaged || postReceipt.HTTPMethod != "POST" {
		t.Fatalf("unexpected staged receipt for POST: %s (err=%v)", resPost.Content, err)
	}

	resDel, err := gw.CallTool(ctx, "http_proxy", gateway.CallContext{
		SessionID:      "s-1",
		IdempotencyKey: "delete-99",
	}, json.RawMessage(`{"target":"billing","method":"DELETE","path":"/items/99"}`))
	if err != nil || resDel.IsError || deleteHits.Load() != 0 {
		t.Fatalf("http_proxy DELETE should be staged: res=%+v hits=%d err=%v", resDel, deleteHits.Load(), err)
	}
	var delReceipt gateway.StagedReceipt
	_ = json.Unmarshal([]byte(resDel.Content), &delReceipt)
	if delReceipt.RiskLevel != controlplane.RiskHigh || !strings.Contains(delReceipt.Reason, "HTTP DELETE") {
		t.Fatalf("expected high risk HTTP DELETE staging receipt, got %+v", delReceipt)
	}

	if _, err := gw.CallTool(ctx, "github.merge_pr", gateway.CallContext{SessionID: "s-1", IdempotencyKey: "pr-7"}, json.RawMessage(`{"pr":7}`)); err != nil || writeToolHits.Load() != 0 {
		t.Fatalf("destructive tool should stage without executing: hits=%d err=%v", writeToolHits.Load(), err)
	}
	if _, err := gw.CallTool(ctx, "ext.unknown_tool", gateway.CallContext{SessionID: "s-1", IdempotencyKey: "unk-1"}, json.RawMessage(`{}`)); err != nil || unannotatedHits.Load() != 0 {
		t.Fatalf("unannotated tool should conservatively stage without executing: hits=%d err=%v", unannotatedHits.Load(), err)
	}

	// 3. Exercise REST Ledger API (/api/v1/ledger/*): list -> approve & execute -> replay -> drop -> compensate!
	mux := http.NewServeMux()
	gw.MountLedgerRoutes(mux)
	apiSrv := httptest.NewServer(mux)
	defer apiSrv.Close()

	// List all staged entries (must be 4).
	resp, err := http.Get(apiSrv.URL + "/api/v1/ledger?status=staged")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/ledger?status=staged: resp=%v err=%v", resp, err)
	}
	var listBody struct {
		Entries []gateway.SideEffectEntry `json:"entries"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&listBody)
	resp.Body.Close()
	if len(listBody.Entries) != 4 {
		t.Fatalf("expected 4 staged entries, got %d", len(listBody.Entries))
	}

	// Approve + immediately execute the POST charge via REST API.
	approveResp, err := http.Post(
		apiSrv.URL+"/api/v1/ledger/"+postReceipt.LedgerID+"/approve",
		"application/json",
		strings.NewReader(`{"reviewer":"dev-alice","note":"verified charge","execute":true}`),
	)
	if err != nil || approveResp.StatusCode != http.StatusOK {
		t.Fatalf("POST approve+execute: resp=%v err=%v", approveResp, err)
	}
	var approveBody struct {
		Entry  gateway.SideEffectEntry `json:"entry"`
		Result gateway.CallResult      `json:"result"`
	}
	_ = json.NewDecoder(approveResp.Body).Decode(&approveBody)
	approveResp.Body.Close()
	if approveBody.Entry.Status != gateway.LedgerStatusCommitted || postHits.Load() != 1 {
		t.Fatalf("expected committed entry & 1 upstream hit, got entry=%+v hits=%d", approveBody.Entry, postHits.Load())
	}
	if strings.Contains(approveBody.Result.Content, secret) || !strings.Contains(approveBody.Result.Content, "[REDACTED]") {
		t.Fatalf("expected redacted credential in committed result, got %q", approveBody.Result.Content)
	}

	// Re-invoking POST via CallTool with same IdempotencyKey MUST return cached result (Exactly-Once: postHits stays 1!).
	replayPost, err := gw.CallTool(ctx, "http_proxy", gateway.CallContext{
		SessionID:      "s-1",
		IdempotencyKey: "charge-100",
	}, json.RawMessage(`{"target":"billing","method":"POST","path":"/charges","body":{"amount":100}}`))
	if err != nil || replayPost.Content != approveBody.Result.Content || postHits.Load() != 1 {
		t.Fatalf("expected Exactly-Once cached replay after commit: res=%+v hits=%d err=%v", replayPost, postHits.Load(), err)
	}

	// Compensate the committed charge via REST API.
	compResp, err := http.Post(
		apiSrv.URL+"/api/v1/ledger/"+postReceipt.LedgerID+"/compensate",
		"application/json",
		bytes.NewReader([]byte(`{"reviewer":"dev-alice","note":"refunded charge"}`)),
	)
	if err != nil || compResp.StatusCode != http.StatusOK {
		t.Fatalf("POST compensate: resp=%v err=%v", compResp, err)
	}
	compResp.Body.Close()

	// Drop the DELETE entry via REST API, then confirm agent retry is rejected and deleteHits stays 0.
	dropResp, err := http.Post(
		apiSrv.URL+"/api/v1/ledger/"+delReceipt.LedgerID+"/drop",
		"application/json",
		strings.NewReader(`{"reviewer":"dev-alice","note":"do not delete"}`),
	)
	if err != nil || dropResp.StatusCode != http.StatusOK {
		t.Fatalf("POST drop: resp=%v err=%v", dropResp, err)
	}
	dropResp.Body.Close()

	retryDel, err := gw.CallTool(ctx, "http_proxy", gateway.CallContext{
		SessionID:      "s-1",
		IdempotencyKey: "delete-99",
	}, json.RawMessage(`{"target":"billing","method":"DELETE","path":"/items/99"}`))
	if err != nil || !retryDel.IsError || !strings.Contains(retryDel.Content, "dropped") || deleteHits.Load() != 0 {
		t.Fatalf("expected dropped rejection without hitting upstream: res=%+v hits=%d err=%v", retryDel, deleteHits.Load(), err)
	}

	// Approve github.merge_pr (without execute:true), then let agent retry execute it cleanly once!
	if _, err := gw.ApproveSideEffect(ctx, "pr-7", "dev-alice", "ship it"); err != nil {
		t.Fatalf("ApproveSideEffect(pr-7): %v", err)
	}
	execRes, err := gw.CallTool(ctx, "github.merge_pr", gateway.CallContext{
		SessionID:      "s-1",
		IdempotencyKey: "pr-7",
	}, json.RawMessage(`{"pr":7}`))
	if err != nil || execRes.IsError || execRes.Content != "merged pr" || writeToolHits.Load() != 1 {
		t.Fatalf("expected approved retry to execute once: res=%+v hits=%d err=%v", execRes, writeToolHits.Load(), err)
	}

	// 4. Verify POST /api/v1/ledger/batch handles approve_and_execute + partial failure cleanly.
	_, _ = gw.CallTool(ctx, "ext.unknown_tool", gateway.CallContext{SessionID: "s-batch", IdempotencyKey: "batch-1"}, json.RawMessage(`{"n":1}`))
	_, _ = gw.CallTool(ctx, "ext.unknown_tool", gateway.CallContext{SessionID: "s-batch", IdempotencyKey: "batch-2"}, json.RawMessage(`{"n":2}`))

	batchResp, err := http.Post(
		apiSrv.URL+"/api/v1/ledger/batch",
		"application/json",
		strings.NewReader(`{"ids":["batch-1","batch-2","does-not-exist"],"action":"approve_and_execute","reviewer":"morning-dev","note":"batch commit"}`),
	)
	if err != nil || batchResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/v1/ledger/batch: resp=%v err=%v", batchResp, err)
	}
	var batchBody struct {
		Succeeded int `json:"succeeded"`
		Failed    int `json:"failed"`
		Results   []struct {
			ID    string `json:"id"`
			OK    bool   `json:"ok"`
			Error string `json:"error"`
		} `json:"results"`
	}
	_ = json.NewDecoder(batchResp.Body).Decode(&batchBody)
	batchResp.Body.Close()
	if batchBody.Succeeded != 2 || batchBody.Failed != 1 || unannotatedHits.Load() != 2 {
		t.Fatalf("unexpected batch result: %+v (hits=%d)", batchBody, unannotatedHits.Load())
	}
}
