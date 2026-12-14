package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/gateway"
	"github.com/KailBug/Kepler/internal/sqlitedb"
)

func TestSQLiteGatewayStore(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "gateway.db")
	db, err := sqlitedb.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlitedb.Open: %v", err)
	}
	defer db.Close()

	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	store := gateway.NewSQLiteStore(db).
		WithClock(func() time.Time { return now }).
		WithLeaseTTL(30 * time.Second)
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("Migrate(1): %v", err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("Migrate(2) idempotency: %v", err)
	}

	// 1. Reserve key -> verify lease_expires_at_ms > 0 -> in_progress conflict -> finish -> lease_expires_at_ms == 0 -> cache hit
	call1 := gateway.CallContext{IdempotencyKey: "sqlite-key-1", SessionID: "s1", TurnID: "t1", LeaseEpoch: 1}
	cached, acquired, err := store.BeginIdempotency(ctx, call1, "python_exec")
	if err != nil || !acquired || cached != nil {
		t.Fatalf("BeginIdempotency(1): cached=%v acquired=%v err=%v", cached, acquired, err)
	}
	var leaseExpiresAtMs int64
	if err := db.QueryRowContext(ctx, `SELECT lease_expires_at_ms FROM tool_idempotency WHERE idempotency_key = ?`, "sqlite-key-1").Scan(&leaseExpiresAtMs); err != nil || leaseExpiresAtMs <= 0 {
		t.Fatalf("expected positive lease_expires_at_ms while in_progress, got %d (err=%v)", leaseExpiresAtMs, err)
	}
	if _, _, err := store.BeginIdempotency(ctx, call1, "python_exec"); !errors.Is(err, gateway.ErrIdempotencyInProgress) {
		t.Fatalf("expected ErrIdempotencyInProgress, got %v", err)
	}
	if err := store.FinishIdempotency(ctx, "sqlite-key-1", 1, gateway.CallResult{Content: "42"}); err != nil {
		t.Fatalf("FinishIdempotency: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT lease_expires_at_ms FROM tool_idempotency WHERE idempotency_key = ?`, "sqlite-key-1").Scan(&leaseExpiresAtMs); err != nil || leaseExpiresAtMs != 0 {
		t.Fatalf("expected lease_expires_at_ms reset to 0 on finish, got %d (err=%v)", leaseExpiresAtMs, err)
	}
	cached, acquired, err = store.BeginIdempotency(ctx, call1, "python_exec")
	if err != nil || acquired || cached == nil || cached.Content != "42" {
		t.Fatalf("BeginIdempotency(hit): cached=%+v acquired=%v err=%v", cached, acquired, err)
	}

	// 2. Abort releases key for retry; zombie epoch Abort is ignored
	callAbort := gateway.CallContext{IdempotencyKey: "sqlite-key-abort", SessionID: "s1", TurnID: "t1", LeaseEpoch: 2}
	_, acquired, err = store.BeginIdempotency(ctx, callAbort, "python_exec")
	if err != nil || !acquired {
		t.Fatalf("BeginIdempotency(abort): acquired=%v err=%v", acquired, err)
	}
	if err := store.AbortIdempotency(ctx, "sqlite-key-abort", 1); err != nil {
		t.Fatalf("AbortIdempotency(stale epoch=1): %v", err)
	}
	if _, _, err := store.BeginIdempotency(ctx, callAbort, "python_exec"); !errors.Is(err, gateway.ErrIdempotencyInProgress) {
		t.Fatalf("stale AbortIdempotency should not release epoch=2 lock, got %v", err)
	}
	if err := store.AbortIdempotency(ctx, "sqlite-key-abort", 2); err != nil {
		t.Fatalf("AbortIdempotency(epoch=2): %v", err)
	}
	_, acquired, err = store.BeginIdempotency(ctx, callAbort, "python_exec")
	if err != nil || !acquired {
		t.Fatalf("BeginIdempotency(retry): acquired=%v err=%v", acquired, err)
	}
	_ = store.AbortIdempotency(ctx, "sqlite-key-abort", 2)

	// 3. Hanging lock expiry + higher epoch takeover + Reaper cleanup
	_, acquired, err = store.BeginIdempotency(ctx, gateway.CallContext{
		IdempotencyKey: "sqlite-key-hang",
		SessionID:      "s1",
		TurnID:         "t1",
		LeaseEpoch:     1,
	}, "python_exec")
	if err != nil || !acquired {
		t.Fatalf("BeginIdempotency(hang, epoch=1): %v", err)
	}
	now = now.Add(10 * time.Second)
	if _, _, err := store.BeginIdempotency(ctx, gateway.CallContext{
		IdempotencyKey: "sqlite-key-hang",
		LeaseEpoch:     2,
	}, "python_exec"); !errors.Is(err, gateway.ErrIdempotencyInProgress) {
		t.Fatalf("expected ErrIdempotencyInProgress before expiry, got %v", err)
	}
	now = now.Add(25 * time.Second)
	if _, _, err := store.BeginIdempotency(ctx, gateway.CallContext{
		IdempotencyKey: "sqlite-key-hang",
		LeaseEpoch:     1,
	}, "python_exec"); !errors.Is(err, gateway.ErrIdempotencyStaleEpoch) {
		t.Fatalf("expected ErrIdempotencyStaleEpoch for zombie epoch=1, got %v", err)
	}
	_, acquired, err = store.BeginIdempotency(ctx, gateway.CallContext{
		IdempotencyKey: "sqlite-key-hang",
		SessionID:      "s1",
		TurnID:         "t1",
		LeaseEpoch:     2,
	}, "python_exec")
	if err != nil || !acquired {
		t.Fatalf("expected takeover by epoch=2, got acquired=%v err=%v", acquired, err)
	}
	if ok, err := store.RenewIdempotency(ctx, "sqlite-key-hang", 2); err != nil || !ok {
		t.Fatalf("RenewIdempotency(epoch=2): ok=%v err=%v", ok, err)
	}
	now = now.Add(40 * time.Second)
	reaped, err := store.ReapExpiredIdempotency(ctx)
	if err != nil || reaped != 1 {
		t.Fatalf("ReapExpiredIdempotency: reaped=%d err=%v, want 1", reaped, err)
	}

	// 4. Concurrent BeginIdempotency race: exactly 1 caller acquires lock, others get ErrIdempotencyInProgress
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
			_, acq, err := store.BeginIdempotency(ctx, gateway.CallContext{
				IdempotencyKey: "sqlite-key-race",
				SessionID:      "s-race",
				LeaseEpoch:     1,
			}, "http_proxy")
			if err == nil && acq {
				wonCount.Add(1)
			} else if errors.Is(err, gateway.ErrIdempotencyInProgress) {
				inProgressCount.Add(1)
			} else {
				t.Errorf("unexpected race result: acq=%v err=%v", acq, err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if wonCount.Load() != 1 || inProgressCount.Load() != racers-1 {
		t.Fatalf("concurrent BeginIdempotency: won=%d inProgress=%d, want 1 / %d", wonCount.Load(), inProgressCount.Load(), racers-1)
	}

	// 5. Audit log write + principal attribution (tenant_id / agent_id) + filtered read
	if err := store.RecordAudit(ctx, gateway.AuditEntry{
		TenantID:       "ops",
		AgentID:        "sre-agent",
		SessionID:      "s1",
		TurnID:         "t1",
		ToolCallID:     "c1",
		IdempotencyKey: "sqlite-key-1",
		ToolName:       "python_exec",
		Arguments:      json.RawMessage(`{"code":"print(42)"}`),
		Status:         "ok",
		OutputPreview:  "42",
		DurationMs:     120,
	}); err != nil {
		t.Fatalf("RecordAudit(ok): %v", err)
	}
	if err := store.RecordAudit(ctx, gateway.AuditEntry{
		TenantID:  "public",
		AgentID:   "guest-agent",
		SessionID: "s2",
		ToolName:  "http_proxy",
		Arguments: json.RawMessage(`{"target":"prod"}`),
		Status:    "denied",
		Error:     "public tenant prohibited",
	}); err != nil {
		t.Fatalf("RecordAudit(denied): %v", err)
	}

	// 6. Close and reopen SQLite file: verify completed idempotency cache and audit entries survived!
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	db2, err := sqlitedb.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlitedb.Open(2): %v", err)
	}
	defer db2.Close()

	store2 := gateway.NewSQLiteStore(db2)
	if err := store2.Migrate(ctx); err != nil {
		t.Fatalf("Migrate after reopen: %v", err)
	}
	cached, acquired, err = store2.BeginIdempotency(ctx, call1, "python_exec")
	if err != nil || acquired || cached == nil || cached.Content != "42" {
		t.Fatalf("completed record missing after reopen: cached=%+v acquired=%v err=%v", cached, acquired, err)
	}
	entries, err := store2.ListAuditLogs(ctx, gateway.AuditFilter{SessionID: "s1", Limit: 10})
	if err != nil || len(entries) != 1 || entries[0].OutputPreview != "42" || entries[0].TenantID != "ops" || entries[0].AgentID != "sre-agent" {
		t.Fatalf("ListAuditLogs(session=s1) after reopen: entries=%+v err=%v", entries, err)
	}
	deniedEntries, err := store2.ListAuditLogs(ctx, gateway.AuditFilter{TenantID: "public", AgentID: "guest-agent", Limit: 10})
	if err != nil || len(deniedEntries) != 1 || deniedEntries[0].Status != "denied" || deniedEntries[0].ToolName != "http_proxy" {
		t.Fatalf("ListAuditLogs(tenant=public, agent=guest-agent): entries=%+v err=%v", deniedEntries, err)
	}
}
