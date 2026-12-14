package sqlite_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/runtime"
	sqlitestore "github.com/KailBug/Kepler/internal/runtime/sqlite"
	"github.com/KailBug/Kepler/internal/runtime/storetest"
	"github.com/KailBug/Kepler/internal/sqlitedb"
)

func TestSQLiteRuntimeStoreContractMemory(t *testing.T) {
	storetest.Run(t, func(t *testing.T) (runtime.Store, func(time.Duration)) {
		ctx := context.Background()
		db, err := sqlitedb.Open(ctx, ":memory:")
		if err != nil {
			t.Fatalf("sqlitedb.Open(:memory:): %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })

		now := time.Now()
		var mu sync.RWMutex
		s := sqlitestore.New(db).WithClock(func() time.Time {
			mu.RLock()
			defer mu.RUnlock()
			return now
		})
		// Verify Migrate is idempotent across repeated invocations.
		if err := s.Migrate(ctx); err != nil {
			t.Fatalf("Migrate(1): %v", err)
		}
		if err := s.Migrate(ctx); err != nil {
			t.Fatalf("Migrate(2): %v", err)
		}
		return s, func(d time.Duration) {
			mu.Lock()
			now = now.Add(d)
			mu.Unlock()
		}
	})
}

func TestSQLiteRuntimeStoreContractFileBacked(t *testing.T) {
	storetest.Run(t, func(t *testing.T) (runtime.Store, func(time.Duration)) {
		ctx := context.Background()
		dbPath := filepath.Join(t.TempDir(), "nested", "kepler.db")
		db, err := sqlitedb.Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("sqlitedb.Open(%q): %v", dbPath, err)
		}
		t.Cleanup(func() { _ = db.Close() })

		now := time.Now()
		var mu sync.RWMutex
		s := sqlitestore.New(db).WithClock(func() time.Time {
			mu.RLock()
			defer mu.RUnlock()
			return now
		})
		if err := s.Migrate(ctx); err != nil {
			t.Fatalf("Migrate: %v", err)
		}
		return s, func(d time.Duration) {
			mu.Lock()
			now = now.Add(d)
			mu.Unlock()
		}
	})
}

func TestSQLiteRuntimeStorePersistenceAcrossReopenAndConcurrentAcquire(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "kepler.db")

	db1, err := sqlitedb.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open(1): %v", err)
	}
	s1 := sqlitestore.New(db1)
	if err := s1.Migrate(ctx); err != nil {
		t.Fatalf("Migrate(1): %v", err)
	}

	sess, err := s1.CreateSession(ctx, "local-agent")
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	turnID, _, task, err := s1.SubmitUserMessage(ctx, sess.ID, "persist me across restart")
	if err != nil {
		t.Fatalf("SubmitUserMessage: %v", err)
	}

	// 8 concurrent workers race for the single pending task; exactly 1 must win.
	const workers = 8
	var (
		wonCount atomic.Int32
		wonTask  *runtime.AcquiredTask
		wonMu    sync.Mutex
		wg       sync.WaitGroup
	)
	start := make(chan struct{})
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			acq, err := s1.AcquireTask(ctx, "worker-"+string(rune('a'+idx)), 30*time.Second)
			if err != nil {
				t.Errorf("AcquireTask[%d]: %v", idx, err)
				return
			}
			if acq != nil {
				wonCount.Add(1)
				wonMu.Lock()
				wonTask = acq
				wonMu.Unlock()
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if wonCount.Load() != 1 || wonTask == nil || wonTask.Task.ID != task.ID {
		t.Fatalf("concurrent AcquireTask winners = %d, wonTask = %+v, want 1 (%s)", wonCount.Load(), wonTask, task.ID)
	}

	if _, err := s1.AppendEvents(ctx, sess.ID, wonTask.Task.Lease.LeaseID, wonTask.Task.Lease.Epoch, []runtime.Event{{
		TurnID:  turnID,
		Type:    "assistant",
		Payload: json.RawMessage(`{"text":"saved to sqlite"}`),
	}}); err != nil {
		t.Fatalf("AppendEvents: %v", err)
	}
	if err := s1.CompleteTask(ctx, wonTask.Task.ID, wonTask.Task.Lease.LeaseID, wonTask.Task.Lease.Epoch); err != nil {
		t.Fatalf("CompleteTask: %v", err)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("Close(1): %v", err)
	}

	// Reopen the same SQLite file and verify all durable state survived.
	db2, err := sqlitedb.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open(2): %v", err)
	}
	defer db2.Close()

	s2 := sqlitestore.New(db2)
	if err := s2.Migrate(ctx); err != nil {
		t.Fatalf("Migrate(2): %v", err)
	}
	gotSess, evs, err := s2.GetSession(ctx, sess.ID)
	if err != nil {
		t.Fatalf("GetSession after reopen: %v", err)
	}
	if gotSess.Status != runtime.SessionStatusIdle || gotSess.LastSeq != 2 || len(evs) != 2 {
		t.Fatalf("unexpected persisted session after reopen: sess=%+v evs=%d", gotSess, len(evs))
	}
	gotTask, err := s2.GetTask(ctx, task.ID)
	if err != nil || gotTask.Status != runtime.TaskStatusCompleted {
		t.Fatalf("unexpected persisted task after reopen: task=%+v err=%v", gotTask, err)
	}
}
