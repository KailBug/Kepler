package runtime

import "sync"

// Notifier fans out lightweight wake-up signals per session so SSE / Connect-RPC
// stream subscribers immediately pull newly committed events from the Store.
//
// Implementations may operate purely in-process (LocalNotifier) or distribute
// wake-ups across multiple keplerd instances (e.g. PostgreSQL LISTEN/NOTIFY or Redis).
type Notifier interface {
	// Subscribe registers a buffered wake-up channel for sessionID and returns an unsubscribe func.
	// The returned unsubscribe func must be safe to call multiple times.
	Subscribe(sessionID string) (<-chan struct{}, func())

	// Notify wakes up all subscribers watching sessionID without blocking.
	Notify(sessionID string)
}

// LocalNotifier is an in-process Notifier implementation backed by buffered channels per session.
type LocalNotifier struct {
	mu   sync.RWMutex
	subs map[string]map[chan struct{}]struct{}
}

var _ Notifier = (*LocalNotifier)(nil)

func NewLocalNotifier() *LocalNotifier {
	return &LocalNotifier{
		subs: make(map[string]map[chan struct{}]struct{}),
	}
}

// Subscribe registers a buffered wake-up channel for sessionID and returns an unsubscribe func.
func (n *LocalNotifier) Subscribe(sessionID string) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	n.mu.Lock()
	set := n.subs[sessionID]
	if set == nil {
		set = make(map[chan struct{}]struct{})
		n.subs[sessionID] = set
	}
	set[ch] = struct{}{}
	n.mu.Unlock()

	unsub := func() {
		n.mu.Lock()
		if set := n.subs[sessionID]; set != nil {
			delete(set, ch)
			if len(set) == 0 {
				delete(n.subs, sessionID)
			}
		}
		n.mu.Unlock()
	}
	return ch, unsub
}

// Notify wakes up all subscribers watching sessionID without blocking.
func (n *LocalNotifier) Notify(sessionID string) {
	if sessionID == "" {
		return
	}
	n.mu.RLock()
	set := n.subs[sessionID]
	for ch := range set {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	n.mu.RUnlock()
}

// NotifyAll wakes up every active subscriber across all sessions without blocking.
// Distributed Notifier implementations can call this after reconnecting so live streams
// perform a catch-up seq pull without missing committed events.
func (n *LocalNotifier) NotifyAll() {
	n.mu.RLock()
	for _, set := range n.subs {
		for ch := range set {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	}
	n.mu.RUnlock()
}

// SubscriberCount returns the number of active subscribers for sessionID,
// or total subscribers across all sessions when sessionID is empty.
func (n *LocalNotifier) SubscriberCount(sessionID string) int {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if sessionID != "" {
		return len(n.subs[sessionID])
	}
	total := 0
	for _, set := range n.subs {
		total += len(set)
	}
	return total
}
