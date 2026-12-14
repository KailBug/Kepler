package workspace_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/sqlitedb"
	"github.com/KailBug/Kepler/internal/workspace"
	"github.com/jackc/pgx/v5/pgxpool"
)

type storeFactory func(t *testing.T) (store workspace.Store, advance func(time.Duration))

func runStoreContractSuite(t *testing.T, newStore storeFactory) {
	t.Run("CreateValidationAndUniqueness", func(t *testing.T) {
		ctx := context.Background()
		store, _ := newStore(t)

		if _, err := store.Create(ctx, workspace.Workspace{HostPath: "/tmp/ws"}); !errors.Is(err, workspace.ErrInvalidSessionID) {
			t.Fatalf("missing session_id err = %v, want ErrInvalidSessionID", err)
		}
		if _, err := store.Create(ctx, workspace.Workspace{SessionID: "s-1"}); !errors.Is(err, workspace.ErrInvalidPath) {
			t.Fatalf("missing host_path err = %v, want ErrInvalidPath", err)
		}
		if _, err := store.Create(ctx, workspace.Workspace{SessionID: "s-1", HostPath: "/tmp/ws", SizeBytes: -1}); !errors.Is(err, workspace.ErrInvalidSize) {
			t.Fatalf("negative size err = %v, want ErrInvalidSize", err)
		}
		if _, err := store.Create(ctx, workspace.Workspace{SessionID: "s-1", HostPath: "/tmp/ws", Status: workspace.StatusBound}); !errors.Is(err, workspace.ErrInvalidTransition) {
			t.Fatalf("non-created initial status err = %v, want ErrInvalidTransition", err)
		}

		ws, err := store.Create(ctx, workspace.Workspace{
			SessionID: "s-1",
			HostPath:  "/var/lib/kepler/ws-s1",
		})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if ws.ID == "" || ws.Status != workspace.StatusCreated || ws.CreatedAtMs == 0 || ws.UpdatedAtMs != ws.CreatedAtMs {
			t.Fatalf("unexpected created workspace: %+v", ws)
		}
		if ws.BoundAtMs != 0 || ws.ArchivedAtMs != 0 || ws.DeletedAtMs != 0 {
			t.Fatalf("unexpected non-zero stage timestamps on create: %+v", ws)
		}

		gotByID, err := store.Get(ctx, ws.ID)
		if err != nil || gotByID != ws {
			t.Fatalf("Get(%s) = %+v, err=%v; want %+v", ws.ID, gotByID, err, ws)
		}
		gotBySess, err := store.GetBySession(ctx, "s-1")
		if err != nil || gotBySess != ws {
			t.Fatalf("GetBySession(s-1) = %+v, err=%v; want %+v", gotBySess, err, ws)
		}
		if _, err := store.Get(ctx, "does-not-exist"); !errors.Is(err, workspace.ErrNotFound) {
			t.Fatalf("Get(missing) err = %v, want ErrNotFound", err)
		}
		if _, err := store.GetBySession(ctx, "missing-session"); !errors.Is(err, workspace.ErrNotFound) {
			t.Fatalf("GetBySession(missing) err = %v, want ErrNotFound", err)
		}

		// Duplicate active session must fail with ErrAlreadyExists.
		if _, err := store.Create(ctx, workspace.Workspace{SessionID: "s-1", HostPath: "/tmp/other"}); !errors.Is(err, workspace.ErrAlreadyExists) {
			t.Fatalf("duplicate active session err = %v, want ErrAlreadyExists", err)
		}
		// Duplicate ID must fail with ErrAlreadyExists.
		if _, err := store.Create(ctx, workspace.Workspace{ID: ws.ID, SessionID: "s-2", HostPath: "/tmp/other"}); !errors.Is(err, workspace.ErrAlreadyExists) {
			t.Fatalf("duplicate ID err = %v, want ErrAlreadyExists", err)
		}
	})

	t.Run("LifecycleStateMachineAndReCreateAfterDelete", func(t *testing.T) {
		ctx := context.Background()
		store, advance := newStore(t)

		ws, err := store.Create(ctx, workspace.Workspace{
			SessionID: "sess-lc",
			HostPath:  "/var/lib/kepler/ws-lc-1",
		})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}

		// Invalid transitions from created.
		for _, bad := range []workspace.Status{workspace.StatusCreated, workspace.StatusArchived, workspace.StatusDeleted, workspace.Status("bogus")} {
			if _, err := store.Transition(ctx, ws.ID, bad); !errors.Is(err, workspace.ErrInvalidTransition) {
				t.Fatalf("created -> %q err = %v, want ErrInvalidTransition", bad, err)
			}
		}

		// created -> bound
		advance(5 * time.Second)
		bound, err := store.Transition(ctx, ws.ID, workspace.StatusBound)
		if err != nil {
			t.Fatalf("created -> bound: %v", err)
		}
		if bound.Status != workspace.StatusBound || bound.BoundAtMs <= bound.CreatedAtMs || bound.UpdatedAtMs != bound.BoundAtMs {
			t.Fatalf("unexpected bound state: %+v", bound)
		}

		// Invalid transitions from bound.
		for _, bad := range []workspace.Status{workspace.StatusCreated, workspace.StatusBound, workspace.StatusDeleted} {
			if _, err := store.Transition(ctx, ws.ID, bad); !errors.Is(err, workspace.ErrInvalidTransition) {
				t.Fatalf("bound -> %q err = %v, want ErrInvalidTransition", bad, err)
			}
		}

		// bound -> archived
		advance(10 * time.Second)
		archived, err := store.Transition(ctx, ws.ID, workspace.StatusArchived)
		if err != nil {
			t.Fatalf("bound -> archived: %v", err)
		}
		if archived.Status != workspace.StatusArchived || archived.ArchivedAtMs <= archived.BoundAtMs || archived.UpdatedAtMs != archived.ArchivedAtMs {
			t.Fatalf("unexpected archived state: %+v", archived)
		}

		// Invalid transitions from archived.
		for _, bad := range []workspace.Status{workspace.StatusCreated, workspace.StatusBound, workspace.StatusArchived} {
			if _, err := store.Transition(ctx, ws.ID, bad); !errors.Is(err, workspace.ErrInvalidTransition) {
				t.Fatalf("archived -> %q err = %v, want ErrInvalidTransition", bad, err)
			}
		}

		// archived -> deleted
		advance(15 * time.Second)
		deleted, err := store.Transition(ctx, ws.ID, workspace.StatusDeleted)
		if err != nil {
			t.Fatalf("archived -> deleted: %v", err)
		}
		if deleted.Status != workspace.StatusDeleted || deleted.DeletedAtMs <= deleted.ArchivedAtMs || deleted.UpdatedAtMs != deleted.DeletedAtMs {
			t.Fatalf("unexpected deleted state: %+v", deleted)
		}

		// Terminal deleted state rejects all transitions.
		for _, bad := range []workspace.Status{workspace.StatusCreated, workspace.StatusBound, workspace.StatusArchived, workspace.StatusDeleted} {
			if _, err := store.Transition(ctx, ws.ID, bad); !errors.Is(err, workspace.ErrInvalidTransition) {
				t.Fatalf("deleted -> %q err = %v, want ErrInvalidTransition", bad, err)
			}
		}

		// Historical Get still returns deleted record; GetBySession returns ErrNotFound.
		gotHist, err := store.Get(ctx, ws.ID)
		if err != nil || gotHist.Status != workspace.StatusDeleted {
			t.Fatalf("Get(deleted) = %+v, err=%v", gotHist, err)
		}
		if _, err := store.GetBySession(ctx, "sess-lc"); !errors.Is(err, workspace.ErrNotFound) {
			t.Fatalf("GetBySession after delete err = %v, want ErrNotFound", err)
		}

		// Creating a new workspace for the same session after deletion must succeed.
		ws2, err := store.Create(ctx, workspace.Workspace{
			SessionID: "sess-lc",
			HostPath:  "/var/lib/kepler/ws-lc-2",
		})
		if err != nil || ws2.ID == ws.ID || ws2.Status != workspace.StatusCreated {
			t.Fatalf("re-create after delete: ws2=%+v err=%v", ws2, err)
		}
		gotActive, err := store.GetBySession(ctx, "sess-lc")
		if err != nil || gotActive.ID != ws2.ID {
			t.Fatalf("GetBySession after re-create = %+v, err=%v; want %s", gotActive, err, ws2.ID)
		}
	})

	t.Run("UpdateSizeAndListFilters", func(t *testing.T) {
		ctx := context.Background()
		store, advance := newStore(t)

		w1, err := store.Create(ctx, workspace.Workspace{SessionID: "sess-a", HostPath: "/tmp/a"})
		if err != nil {
			t.Fatalf("Create(a): %v", err)
		}
		advance(1 * time.Second)
		w2, err := store.Create(ctx, workspace.Workspace{SessionID: "sess-b", HostPath: "/tmp/b"})
		if err != nil {
			t.Fatalf("Create(b): %v", err)
		}
		advance(1 * time.Second)
		w2, err = store.Transition(ctx, w2.ID, workspace.StatusBound)
		if err != nil {
			t.Fatalf("Transition(b->bound): %v", err)
		}

		// UpdateSize validation and persistence.
		if _, err := store.UpdateSize(ctx, w2.ID, -10); !errors.Is(err, workspace.ErrInvalidSize) {
			t.Fatalf("UpdateSize(-10) err = %v, want ErrInvalidSize", err)
		}
		if _, err := store.UpdateSize(ctx, "missing", 10); !errors.Is(err, workspace.ErrNotFound) {
			t.Fatalf("UpdateSize(missing) err = %v, want ErrNotFound", err)
		}
		advance(1 * time.Second)
		w2, err = store.UpdateSize(ctx, w2.ID, 4096)
		if err != nil || w2.SizeBytes != 4096 {
			t.Fatalf("UpdateSize(4096) = %+v, err=%v", w2, err)
		}

		// List ordering (updated_at_ms DESC) and filtering.
		all, err := store.List(ctx, workspace.ListFilter{})
		if err != nil || len(all) != 2 || all[0].ID != w2.ID || all[1].ID != w1.ID {
			t.Fatalf("List(all) = %+v, err=%v; want [w2, w1]", all, err)
		}
		onlyBound, err := store.List(ctx, workspace.ListFilter{Status: workspace.StatusBound})
		if err != nil || len(onlyBound) != 1 || onlyBound[0].ID != w2.ID {
			t.Fatalf("List(bound) = %+v, err=%v", onlyBound, err)
		}
		onlySessA, err := store.List(ctx, workspace.ListFilter{SessionID: "sess-a"})
		if err != nil || len(onlySessA) != 1 || onlySessA[0].ID != w1.ID {
			t.Fatalf("List(sess-a) = %+v, err=%v", onlySessA, err)
		}
		limited, err := store.List(ctx, workspace.ListFilter{Limit: 1})
		if err != nil || len(limited) != 1 || limited[0].ID != w2.ID {
			t.Fatalf("List(limit=1) = %+v, err=%v", limited, err)
		}

		// UpdateSize on deleted workspace must fail with ErrInvalidTransition.
		_, _ = store.Transition(ctx, w2.ID, workspace.StatusArchived)
		_, _ = store.Transition(ctx, w2.ID, workspace.StatusDeleted)
		if _, err := store.UpdateSize(ctx, w2.ID, 8192); !errors.Is(err, workspace.ErrInvalidTransition) {
			t.Fatalf("UpdateSize(deleted) err = %v, want ErrInvalidTransition", err)
		}
	})

	t.Run("ConcurrentTransitionOnlyOneSucceeds", func(t *testing.T) {
		ctx := context.Background()
		store, _ := newStore(t)

		ws, err := store.Create(ctx, workspace.Workspace{SessionID: "sess-race", HostPath: "/tmp/race"})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}

		const workers = 8
		var (
			okCount  atomic.Int32
			invCount atomic.Int32
			wg       sync.WaitGroup
		)
		start := make(chan struct{})
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, err := store.Transition(ctx, ws.ID, workspace.StatusBound)
				if err == nil {
					okCount.Add(1)
				} else if errors.Is(err, workspace.ErrInvalidTransition) {
					invCount.Add(1)
				} else {
					t.Errorf("unexpected concurrent transition error: %v", err)
				}
			}()
		}
		close(start)
		wg.Wait()

		if okCount.Load() != 1 || invCount.Load() != workers-1 {
			t.Fatalf("concurrent created->bound: ok=%d invalid=%d, want 1 / %d", okCount.Load(), invCount.Load(), workers-1)
		}
	})
}

func TestMemoryWorkspaceStoreContract(t *testing.T) {
	runStoreContractSuite(t, func(t *testing.T) (workspace.Store, func(time.Duration)) {
		now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
		var mu sync.RWMutex
		s := workspace.NewMemoryStore().WithClock(func() time.Time {
			mu.RLock()
			defer mu.RUnlock()
			return now
		})
		return s, func(d time.Duration) {
			mu.Lock()
			now = now.Add(d)
			mu.Unlock()
		}
	})
}

func TestSQLiteWorkspaceStoreContract(t *testing.T) {
	runStoreContractSuite(t, func(t *testing.T) (workspace.Store, func(time.Duration)) {
		ctx := context.Background()
		dbPath := filepath.Join(t.TempDir(), "workspaces.db")
		db, err := sqlitedb.Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("sqlitedb.Open: %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })

		now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
		var mu sync.RWMutex
		s := workspace.NewSQLiteStore(db).WithClock(func() time.Time {
			mu.RLock()
			defer mu.RUnlock()
			return now
		})
		for pass := range 2 {
			if err := s.Migrate(ctx); err != nil {
				t.Fatalf("Migrate pass %d: %v", pass, err)
			}
		}
		return s, func(d time.Duration) {
			mu.Lock()
			now = now.Add(d)
			mu.Unlock()
		}
	})
}

func TestPostgresWorkspaceStoreContract(t *testing.T) {
	dsn := os.Getenv("KEPLER_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set KEPLER_TEST_DATABASE_URL to run PostgreSQL workspace contract tests")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)

	// Verify 005_workspace.sql migration is idempotent across repeated executions.
	base := workspace.NewPostgresStore(pool)
	for pass := range 2 {
		if err := base.Migrate(ctx); err != nil {
			t.Fatalf("Migrate pass %d: %v", pass, err)
		}
	}

	runStoreContractSuite(t, func(t *testing.T) (workspace.Store, func(time.Duration)) {
		if _, err := pool.Exec(ctx, `TRUNCATE TABLE workspaces CASCADE`); err != nil {
			t.Fatalf("TRUNCATE workspaces: %v", err)
		}
		now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
		var mu sync.RWMutex
		s := workspace.NewPostgresStore(pool).WithClock(func() time.Time {
			mu.RLock()
			defer mu.RUnlock()
			return now
		})
		return s, func(d time.Duration) {
			mu.Lock()
			now = now.Add(d)
			mu.Unlock()
		}
	})
}

func TestWorkspaceManagerLifecyclePathSafetyAndConcurrency(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	mgr, err := workspace.NewManager(workspace.NewMemoryStore(), root)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// 1. Hostile traversal session ID must be sanitized and contained under root.
	hostile, err := mgr.EnsureBound(ctx, "../../etc/passwd")
	if err != nil {
		t.Fatalf("EnsureBound(hostile): %v", err)
	}
	if hostile.Status != workspace.StatusBound {
		t.Fatalf("status = %s, want bound", hostile.Status)
	}
	rel, err := filepath.Rel(mgr.RootDir(), hostile.HostPath)
	if err != nil || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		t.Fatalf("hostPath %q escaped root %q (rel=%q, err=%v)", hostile.HostPath, mgr.RootDir(), rel, err)
	}
	if info, err := os.Stat(hostile.HostPath); err != nil || !info.IsDir() {
		t.Fatalf("expected directory at %q, stat=%v err=%v", hostile.HostPath, info, err)
	}

	// 2. Concurrent EnsureBound for same session converges to the exact same workspace ID.
	const racers = 8
	ids := make([]string, racers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range racers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			ws, err := mgr.EnsureBound(ctx, "sess-concurrent")
			if err != nil {
				t.Errorf("EnsureBound[%d]: %v", idx, err)
				return
			}
			ids[idx] = ws.ID
		}(i)
	}
	close(start)
	wg.Wait()
	for i := 1; i < racers; i++ {
		if ids[i] == "" || ids[i] != ids[0] {
			t.Fatalf("concurrent EnsureBound returned divergent IDs: %v", ids)
		}
	}

	// 3. Write files -> RefreshSize -> reject Delete while bound -> Archive -> reject EnsureBound -> Delete cleans disk -> re-EnsureBound succeeds.
	ws, err := mgr.EnsureBound(ctx, "sess-files")
	if err != nil {
		t.Fatalf("EnsureBound(sess-files): %v", err)
	}
	data := []byte("hello kepler workspace!\n")
	if err := os.WriteFile(filepath.Join(ws.HostPath, "notes.txt"), data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	refreshed, err := mgr.RefreshSize(ctx, ws.ID)
	if err != nil || refreshed.SizeBytes != int64(len(data)) {
		t.Fatalf("RefreshSize = %+v (err=%v), want size=%d", refreshed, err, len(data))
	}

	// Delete while bound must fail AND must NOT remove files on disk.
	if _, err := mgr.Delete(ctx, ws.ID); !errors.Is(err, workspace.ErrInvalidTransition) {
		t.Fatalf("Delete(bound) err = %v, want ErrInvalidTransition", err)
	}
	if _, err := os.Stat(filepath.Join(ws.HostPath, "notes.txt")); err != nil {
		t.Fatalf("rejected Delete(bound) removed file on disk: %v", err)
	}

	// Archive transitions bound -> archived and preserves size.
	archived, err := mgr.Archive(ctx, ws.ID)
	if err != nil || archived.Status != workspace.StatusArchived || archived.SizeBytes != int64(len(data)) {
		t.Fatalf("Archive = %+v, err=%v", archived, err)
	}
	// EnsureBound on archived session must fail (archived cannot be silently reused).
	if _, err := mgr.EnsureBound(ctx, "sess-files"); !errors.Is(err, workspace.ErrInvalidTransition) {
		t.Fatalf("EnsureBound(archived) err = %v, want ErrInvalidTransition", err)
	}

	// Delete transitions archived -> deleted and purges directory on disk.
	deleted, err := mgr.Delete(ctx, ws.ID)
	if err != nil || deleted.Status != workspace.StatusDeleted {
		t.Fatalf("Delete(archived) = %+v, err=%v", deleted, err)
	}
	if _, err := os.Stat(ws.HostPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected %q to be deleted from disk, stat err=%v", ws.HostPath, err)
	}

	// After deletion, EnsureBound allocates a brand-new isolated directory.
	recreated, err := mgr.EnsureBound(ctx, "sess-files")
	if err != nil || recreated.ID == ws.ID || recreated.HostPath == ws.HostPath || recreated.Status != workspace.StatusBound {
		t.Fatalf("EnsureBound after delete = %+v, err=%v", recreated, err)
	}
}
