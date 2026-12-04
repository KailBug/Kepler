package runtime_test

import (
	"sync"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/runtime"
)

func TestLocalNotifierSubscribeNotifyAndUnsubscribe(t *testing.T) {
	var n runtime.Notifier = runtime.NewLocalNotifier()
	local := n.(*runtime.LocalNotifier)

	chA1, unsubA1 := n.Subscribe("sess-a")
	chA2, unsubA2 := n.Subscribe("sess-a")
	chB, unsubB := n.Subscribe("sess-b")
	defer unsubB()

	if got := local.SubscriberCount("sess-a"); got != 2 {
		t.Fatalf("SubscriberCount(sess-a) = %d, want 2", got)
	}
	if got := local.SubscriberCount(""); got != 3 {
		t.Fatalf("SubscriberCount(\"\") = %d, want 3", got)
	}

	// Empty sessionID should be a safe no-op.
	n.Notify("")

	// Repeated Notify before drain must coalesce without blocking.
	n.Notify("sess-a")
	n.Notify("sess-a")

	for name, ch := range map[string]<-chan struct{}{"chA1": chA1, "chA2": chA2} {
		select {
		case <-ch:
		case <-time.After(200 * time.Millisecond):
			t.Fatalf("expected %s to receive notification", name)
		}
		select {
		case <-ch:
			t.Fatalf("expected %s to coalesce repeated notifications into 1 signal", name)
		default:
		}
	}

	// Unrelated session must not be woken up.
	select {
	case <-chB:
		t.Fatal("sess-b subscriber should not receive sess-a notification")
	default:
	}

	// Unsubscribe must remove subscriber and be idempotent.
	unsubA1()
	unsubA1()
	if got := local.SubscriberCount("sess-a"); got != 1 {
		t.Fatalf("SubscriberCount(sess-a) after unsubA1 = %d, want 1", got)
	}
	unsubA2()
	if got := local.SubscriberCount("sess-a"); got != 0 {
		t.Fatalf("SubscriberCount(sess-a) after unsubA2 = %d, want 0", got)
	}

	// Notifying after unsubscribe must not wake chA1.
	n.Notify("sess-a")
	select {
	case <-chA1:
		t.Fatal("unsubscribed channel should not receive notifications")
	default:
	}
}

func TestLocalNotifierNotifyAll(t *testing.T) {
	local := runtime.NewLocalNotifier()
	chA, unsubA := local.Subscribe("sess-a")
	defer unsubA()
	chB, unsubB := local.Subscribe("sess-b")
	defer unsubB()

	// Pre-fill chA to verify NotifyAll never blocks on full subscriber channels.
	local.Notify("sess-a")
	local.NotifyAll()

	for name, ch := range map[string]<-chan struct{}{"chA": chA, "chB": chB} {
		select {
		case <-ch:
		case <-time.After(200 * time.Millisecond):
			t.Fatalf("expected %s to be woken by NotifyAll", name)
		}
	}
}

func TestLocalNotifierConcurrentAccess(t *testing.T) {
	local := runtime.NewLocalNotifier()
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sid := "sess-concurrent"
			if idx%2 == 1 {
				sid = "sess-other"
			}
			for range 50 {
				ch, unsub := local.Subscribe(sid)
				local.Notify(sid)
				if idx%4 == 0 {
					local.NotifyAll()
				}
				select {
				case <-ch:
				default:
				}
				unsub()
			}
		}(i)
	}
	wg.Wait()
	if got := local.SubscriberCount(""); got != 0 {
		t.Fatalf("expected 0 subscribers after cleanup, got %d", got)
	}
}
