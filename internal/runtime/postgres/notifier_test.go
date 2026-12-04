package postgres

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/runtime"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestParseNotifyPayload(t *testing.T) {
	tests := []struct {
		raw    string
		wantID string
		wantOK bool
	}{
		{raw: `{"sessionId":"sess-1","lastSeq":4}`, wantID: "sess-1", wantOK: true},
		{raw: `  {"sessionId":" sess-2 "} `, wantID: "sess-2", wantOK: true},
		{raw: `plain-session-id`, wantID: "plain-session-id", wantOK: true},
		{raw: ``, wantID: "", wantOK: false},
		{raw: `   `, wantID: "", wantOK: false},
		{raw: `{}`, wantID: "", wantOK: false},
		{raw: `{"sessionId":""}`, wantID: "", wantOK: false},
		{raw: `{broken-json`, wantID: "", wantOK: false},
	}

	for _, tc := range tests {
		gotID, gotOK := parseNotifyPayload(tc.raw)
		if gotID != tc.wantID || gotOK != tc.wantOK {
			t.Errorf("parseNotifyPayload(%q) = (%q, %v), want (%q, %v)", tc.raw, gotID, gotOK, tc.wantID, tc.wantOK)
		}
	}
}

func TestNewNotifierValidation(t *testing.T) {
	if _, err := NewNotifier(nil, NotifierOptions{}); err == nil {
		t.Fatal("expected error when both pool and Connect are nil")
	}
}

func waitWake(t *testing.T, ch <-chan struct{}, label string, timeout time.Duration) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("timed out after %v waiting for wake-up on %s", timeout, label)
	}
}

func assertNoWake(t *testing.T, ch <-chan struct{}, label string, wait time.Duration) {
	t.Helper()
	select {
	case <-ch:
		t.Fatalf("unexpected wake-up on %s", label)
	case <-time.After(wait):
	}
}

func drainWake(ch <-chan struct{}) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

func TestPostgresNotifierIntegration(t *testing.T) {
	dsn := os.Getenv("KEPLER_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set KEPLER_TEST_DATABASE_URL to run PostgreSQL Notifier integration tests")
	}

	ctx := context.Background()
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))

	poolA, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New(A): %v", err)
	}
	t.Cleanup(poolA.Close)

	poolB, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New(B): %v", err)
	}
	t.Cleanup(poolB.Close)

	storeA := New(poolA)
	storeB := New(poolB)
	if err := storeA.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if _, err := poolA.Exec(ctx, `TRUNCATE TABLE events, tasks, sessions, workers CASCADE`); err != nil {
		t.Fatalf("TRUNCATE: %v", err)
	}

	t.Run("CrossInstanceStoreWritesWakeRemoteSubscriber", func(t *testing.T) {
		notifierB, err := NewNotifier(poolB, NotifierOptions{
			Logger:              discardLogger,
			SkipPublishOnNotify: true,
			PingInterval:        150 * time.Millisecond,
			ReconnectBaseDelay:  30 * time.Millisecond,
			ReconnectMaxDelay:   200 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewNotifier(B): %v", err)
		}
		if err := notifierB.Start(ctx); err != nil {
			t.Fatalf("notifierB.Start: %v", err)
		}
		t.Cleanup(func() { _ = notifierB.Close() })

		sess, err := storeA.CreateSession(ctx, "agent-pg-notify")
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		otherSess, err := storeA.CreateSession(ctx, "agent-other")
		if err != nil {
			t.Fatalf("CreateSession(other): %v", err)
		}

		ch, unsub := notifierB.Subscribe(sess.ID)
		defer unsub()
		otherCh, unsubOther := notifierB.Subscribe(otherSess.ID)
		defer unsubOther()

		// 1. Instance A SubmitUserMessage -> Instance B receives transactional pg_notify.
		turnID, _, _, err := storeA.SubmitUserMessage(ctx, sess.ID, "hello across instances")
		if err != nil {
			t.Fatalf("SubmitUserMessage: %v", err)
		}
		waitWake(t, ch, "SubmitUserMessage", 2*time.Second)
		assertNoWake(t, otherCh, "otherSession", 60*time.Millisecond)

		// 2. Instance A AcquireTask + AppendEvents -> Instance B wakes and sees seq=2.
		acq, err := storeA.AcquireTask(ctx, "worker-a", 10*time.Second)
		if err != nil || acq == nil {
			t.Fatalf("AcquireTask: acq=%v err=%v", acq, err)
		}
		drainWake(ch)
		if _, err := storeA.AppendEvents(ctx, sess.ID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch, []runtime.Event{{
			TurnID:  turnID,
			Type:    "assistant",
			Payload: json.RawMessage(`{"text":"hello from instance A"}`),
		}}); err != nil {
			t.Fatalf("AppendEvents: %v", err)
		}
		waitWake(t, ch, "AppendEvents", 2*time.Second)
		evs, err := storeB.ListEvents(ctx, sess.ID, 1)
		if err != nil || len(evs) != 1 || evs[0].Seq != 2 {
			t.Fatalf("Instance B ListEvents after wake = %+v, err=%v", evs, err)
		}

		// 3. Instance A CompleteTask -> Instance B wakes and sees status=idle.
		drainWake(ch)
		if err := storeA.CompleteTask(ctx, acq.Task.ID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch); err != nil {
			t.Fatalf("CompleteTask: %v", err)
		}
		waitWake(t, ch, "CompleteTask", 2*time.Second)
		gotSess, _, err := storeB.GetSession(ctx, sess.ID)
		if err != nil || gotSess.Status != runtime.SessionStatusIdle {
			t.Fatalf("Instance B GetSession after CompleteTask = %+v, err=%v", gotSess, err)
		}

		// 4. Instance A ResumeSession -> Instance B wakes and sees status=running.
		drainWake(ch)
		if _, err := storeA.ResumeSession(ctx, sess.ID); err != nil {
			t.Fatalf("ResumeSession: %v", err)
		}
		waitWake(t, ch, "ResumeSession", 2*time.Second)
		gotSess, _, err = storeB.GetSession(ctx, sess.ID)
		if err != nil || gotSess.Status != runtime.SessionStatusRunning {
			t.Fatalf("Instance B GetSession after ResumeSession = %+v, err=%v", gotSess, err)
		}

		// 5. Instance A CancelSession -> Instance B wakes and sees status=idle + cancelled event.
		drainWake(ch)
		if err := storeA.CancelSession(ctx, sess.ID); err != nil {
			t.Fatalf("CancelSession: %v", err)
		}
		waitWake(t, ch, "CancelSession", 2*time.Second)
		gotSess, allEvs, err := storeB.GetSession(ctx, sess.ID)
		if err != nil || gotSess.Status != runtime.SessionStatusIdle || len(allEvs) != 3 {
			t.Fatalf("Instance B GetSession after CancelSession = %+v events=%d err=%v", gotSess, len(allEvs), err)
		}
		if notifierB.DeliveredCount() < 5 {
			t.Fatalf("expected DeliveredCount >= 5, got %d", notifierB.DeliveredCount())
		}
	})

	t.Run("DirectNotifyBroadcastsAcrossStandaloneNotifiers", func(t *testing.T) {
		notifierA, err := NewNotifier(poolA, NotifierOptions{
			Channel: "kepler_events_direct_test",
			Logger:  discardLogger,
		})
		if err != nil {
			t.Fatalf("NewNotifier(A): %v", err)
		}
		notifierB, err := NewNotifier(poolB, NotifierOptions{
			Channel: "kepler_events_direct_test",
			Logger:  discardLogger,
		})
		if err != nil {
			t.Fatalf("NewNotifier(B): %v", err)
		}
		if err := notifierA.Start(ctx); err != nil {
			t.Fatalf("notifierA.Start: %v", err)
		}
		t.Cleanup(func() { _ = notifierA.Close() })
		if err := notifierB.Start(ctx); err != nil {
			t.Fatalf("notifierB.Start: %v", err)
		}
		t.Cleanup(func() { _ = notifierB.Close() })

		chB, unsubB := notifierB.Subscribe("direct-sess-42")
		defer unsubB()

		notifierA.Notify("direct-sess-42")
		waitWake(t, chB, "direct Notify A -> B", 2*time.Second)
	})

	t.Run("DisconnectAutoRecoversAndCompensatesSubscribers", func(t *testing.T) {
		reconnected := make(chan struct{}, 4)
		notifierB, err := NewNotifier(poolB, NotifierOptions{
			Logger:              discardLogger,
			SkipPublishOnNotify: true,
			PingInterval:        80 * time.Millisecond,
			ReconnectBaseDelay:  25 * time.Millisecond,
			ReconnectMaxDelay:   200 * time.Millisecond,
			OnReconnect: func() {
				select {
				case reconnected <- struct{}{}:
				default:
				}
			},
		})
		if err != nil {
			t.Fatalf("NewNotifier(B): %v", err)
		}
		if err := notifierB.Start(ctx); err != nil {
			t.Fatalf("notifierB.Start: %v", err)
		}
		t.Cleanup(func() { _ = notifierB.Close() })

		oldPID := notifierB.BackendPID()
		if oldPID == 0 {
			t.Fatal("expected non-zero BackendPID after Start")
		}

		sess1, err := storeA.CreateSession(ctx, "agent-reconnect-1")
		if err != nil {
			t.Fatalf("CreateSession(1): %v", err)
		}
		sess2, err := storeA.CreateSession(ctx, "agent-reconnect-2")
		if err != nil {
			t.Fatalf("CreateSession(2): %v", err)
		}
		turnID, _, _, err := storeA.SubmitUserMessage(ctx, sess1.ID, "before disconnect")
		if err != nil {
			t.Fatalf("SubmitUserMessage: %v", err)
		}
		acq, err := storeA.AcquireTask(ctx, "worker-rec", 10*time.Second)
		if err != nil || acq == nil {
			t.Fatalf("AcquireTask: acq=%v err=%v", acq, err)
		}

		ch1, unsub1 := notifierB.Subscribe(sess1.ID)
		defer unsub1()
		ch2, unsub2 := notifierB.Subscribe(sess2.ID)
		defer unsub2()

		// Let keepalive Ping cycle run at least once to prove WaitForNotification timeout does not drop healthy conn.
		time.Sleep(120 * time.Millisecond)
		if notifierB.ReconnectCount() != 0 {
			t.Fatalf("healthy keepalive ping should not trigger reconnect, got %d", notifierB.ReconnectCount())
		}
		drainWake(ch1)
		drainWake(ch2)

		// Terminate Instance B's dedicated LISTEN backend connection from PostgreSQL server side.
		var terminated bool
		if err := poolA.QueryRow(ctx, `SELECT pg_terminate_backend($1)`, int32(oldPID)).Scan(&terminated); err != nil || !terminated {
			t.Fatalf("pg_terminate_backend(%d): terminated=%v err=%v", oldPID, terminated, err)
		}

		// Commit an event on Instance A during the outage window.
		if _, err := storeA.AppendEvents(ctx, sess1.ID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch, []runtime.Event{{
			TurnID:  turnID,
			Type:    "assistant",
			Payload: json.RawMessage(`{"text":"committed during disconnect"}`),
		}}); err != nil {
			t.Fatalf("AppendEvents during disconnect: %v", err)
		}

		// Wait for automatic reconnect.
		select {
		case <-reconnected:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for postgres notifier reconnect")
		}

		if notifierB.ReconnectCount() < 1 {
			t.Fatalf("expected ReconnectCount >= 1, got %d", notifierB.ReconnectCount())
		}
		newPID := notifierB.BackendPID()
		if newPID == 0 || newPID == oldPID {
			t.Fatalf("expected new BackendPID != %d after reconnect, got %d", oldPID, newPID)
		}

		// Both active subscribers (including sess2 with no writes) must receive catch-up NotifyAll wake-up.
		waitWake(t, ch1, "sess1 compensation wake-up", 2*time.Second)
		waitWake(t, ch2, "sess2 compensation wake-up", 2*time.Second)

		// Pulling by seq=1 recovers the event committed during the disconnect window.
		missedEvs, err := storeB.ListEvents(ctx, sess1.ID, 1)
		if err != nil || len(missedEvs) != 1 || missedEvs[0].Seq != 2 {
			t.Fatalf("ListEvents after compensation wake = %+v, err=%v", missedEvs, err)
		}

		// Verify live delivery resumes normally on the newly established LISTEN connection.
		drainWake(ch1)
		if _, err := storeA.AppendEvents(ctx, sess1.ID, acq.Task.Lease.LeaseID, acq.Task.Lease.Epoch, []runtime.Event{{
			TurnID:  turnID,
			Type:    "turn-ended",
			Payload: json.RawMessage(`{"status":"completed"}`),
		}}); err != nil {
			t.Fatalf("AppendEvents post-reconnect: %v", err)
		}
		waitWake(t, ch1, "post-reconnect live AppendEvents", 2*time.Second)
		postEvs, err := storeB.ListEvents(ctx, sess1.ID, 2)
		if err != nil || len(postEvs) != 1 || postEvs[0].Seq != 3 {
			t.Fatalf("ListEvents post-reconnect = %+v, err=%v", postEvs, err)
		}
	})
}
