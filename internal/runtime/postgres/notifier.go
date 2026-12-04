package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/KailBug/Kepler/internal/runtime"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultNotifierPingInterval       = 15 * time.Second
	defaultNotifierReconnectBaseDelay = 200 * time.Millisecond
	defaultNotifierReconnectMaxDelay  = 5 * time.Second
	defaultNotifierPublishQueueSize   = 256
)

// NotifierOptions configures the PostgreSQL LISTEN/NOTIFY runtime.Notifier.
type NotifierOptions struct {
	// Channel overrides the PostgreSQL LISTEN/NOTIFY channel (defaults to NotifyChannel).
	Channel string
	// Logger receives lifecycle and reconnect logs (defaults to slog.Default()).
	Logger *slog.Logger
	// SkipPublishOnNotify skips issuing an extra pg_notify from Notifier.Notify.
	// Enable this when paired with postgres.Store, which already emits transactional pg_notify
	// inside every committed session/event mutation.
	SkipPublishOnNotify bool
	// PingInterval controls how often an idle LISTEN connection runs a keepalive Ping.
	PingInterval time.Duration
	// ReconnectBaseDelay is the initial exponential backoff delay after a disconnect.
	ReconnectBaseDelay time.Duration
	// ReconnectMaxDelay caps the reconnect backoff delay.
	ReconnectMaxDelay time.Duration
	// OnReconnect is an optional callback invoked after LISTEN is re-established and NotifyAll completes.
	OnReconnect func()
	// Connect optionally overrides dedicated connection creation (defaults to pgx.ConnectConfig from pool).
	Connect func(ctx context.Context) (*pgx.Conn, error)
}

// Notifier implements runtime.Notifier across multiple keplerd instances using one
// dedicated pgx.Conn running LISTEN on NotifyChannel, dispatching incoming notifications
// to local subscribers and automatically reconnecting with full subscriber catch-up wake-up.
type Notifier struct {
	pool               *pgxpool.Pool
	channel            string
	listenSQL          string
	logger             *slog.Logger
	local              *runtime.LocalNotifier
	skipPublish        bool
	pingInterval       time.Duration
	reconnectBaseDelay time.Duration
	reconnectMaxDelay  time.Duration
	onReconnect        func()
	connectFn          func(ctx context.Context) (*pgx.Conn, error)

	pubCh chan string

	mu      sync.Mutex
	started bool
	stopped bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup

	backendPID     atomic.Uint32
	reconnectCount atomic.Int64
	deliveredCount atomic.Int64
}

var _ runtime.Notifier = (*Notifier)(nil)

// NewNotifier constructs a PostgreSQL LISTEN/NOTIFY Notifier. Call Start(ctx) to open
// the dedicated LISTEN connection and begin dispatching cross-instance wake-ups.
func NewNotifier(pool *pgxpool.Pool, opts NotifierOptions) (*Notifier, error) {
	if pool == nil && opts.Connect == nil {
		return nil, errors.New("postgres notifier requires a non-nil pgxpool.Pool or Connect function")
	}

	channel := strings.TrimSpace(opts.Channel)
	if channel == "" {
		channel = NotifyChannel
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	pingInterval := opts.PingInterval
	if pingInterval <= 0 {
		pingInterval = defaultNotifierPingInterval
	}
	reconnectBase := opts.ReconnectBaseDelay
	if reconnectBase <= 0 {
		reconnectBase = defaultNotifierReconnectBaseDelay
	}
	reconnectMax := opts.ReconnectMaxDelay
	if reconnectMax <= 0 {
		reconnectMax = defaultNotifierReconnectMaxDelay
	}
	if reconnectMax < reconnectBase {
		reconnectMax = reconnectBase
	}

	connectFn := opts.Connect
	if connectFn == nil {
		baseCfg := pool.Config().ConnConfig.Copy()
		connectFn = func(ctx context.Context) (*pgx.Conn, error) {
			return pgx.ConnectConfig(ctx, baseCfg.Copy())
		}
	}

	return &Notifier{
		pool:               pool,
		channel:            channel,
		listenSQL:          "LISTEN " + pgx.Identifier{channel}.Sanitize(),
		logger:             logger,
		local:              runtime.NewLocalNotifier(),
		skipPublish:        opts.SkipPublishOnNotify,
		pingInterval:       pingInterval,
		reconnectBaseDelay: reconnectBase,
		reconnectMaxDelay:  reconnectMax,
		onReconnect:        opts.OnReconnect,
		connectFn:          connectFn,
		pubCh:              make(chan string, defaultNotifierPublishQueueSize),
	}, nil
}

// Start opens the dedicated LISTEN connection before returning so callers immediately
// receive notifications committed after Start completes.
func (n *Notifier) Start(ctx context.Context) error {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return errors.New("postgres notifier has already been stopped")
	}
	if n.started {
		n.mu.Unlock()
		return nil
	}
	n.mu.Unlock()

	conn, err := n.openListener(ctx)
	if err != nil {
		return err
	}

	n.mu.Lock()
	if n.stopped || n.started {
		alreadyStopped := n.stopped
		n.mu.Unlock()
		closeConn(conn)
		if alreadyStopped {
			return errors.New("postgres notifier stopped during start")
		}
		return nil
	}
	runCtx, cancel := context.WithCancel(context.Background())
	n.cancel = cancel
	n.started = true
	n.wg.Add(1)
	go n.listenLoop(runCtx, conn)
	if !n.skipPublish && n.pool != nil {
		n.wg.Add(1)
		go n.publishLoop(runCtx)
	}
	n.mu.Unlock()

	n.logger.Info("postgres notifier listening", "channel", n.channel, "backend_pid", n.backendPID.Load())
	return nil
}

// Stop shuts down the background LISTEN and publish loops and closes the dedicated connection.
func (n *Notifier) Stop(ctx context.Context) error {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return nil
	}
	n.stopped = true
	cancel := n.cancel
	started := n.started
	n.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if !started {
		return nil
	}

	done := make(chan struct{})
	go func() {
		n.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close implements io.Closer by delegating to Stop with a bounded timeout.
func (n *Notifier) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return n.Stop(ctx)
}

// Subscribe registers a buffered wake-up channel for sessionID on this instance.
func (n *Notifier) Subscribe(sessionID string) (<-chan struct{}, func()) {
	return n.local.Subscribe(sessionID)
}

// Notify wakes local subscribers immediately and, unless SkipPublishOnNotify is set,
// enqueues a non-blocking pg_notify broadcast to other instances.
func (n *Notifier) Notify(sessionID string) {
	if sessionID == "" {
		return
	}
	n.local.Notify(sessionID)
	if n.skipPublish || n.pool == nil {
		return
	}
	select {
	case n.pubCh <- sessionID:
	default:
		// Drop rather than block callers when the publish queue is saturated.
	}
}

// Publish synchronously emits a PostgreSQL NOTIFY for sessionID on this notifier's channel.
func (n *Notifier) Publish(ctx context.Context, sessionID string) error {
	if sessionID == "" {
		return nil
	}
	if n.pool == nil {
		return errors.New("postgres notifier pool is nil")
	}
	payload := fmt.Sprintf(`{"sessionId":%q,"lastSeq":0}`, sessionID)
	_, err := n.pool.Exec(ctx, `SELECT pg_notify($1, $2)`, n.channel, payload)
	return err
}

// BackendPID returns the PostgreSQL backend process ID of the active LISTEN connection (0 if disconnected).
func (n *Notifier) BackendPID() uint32 {
	return n.backendPID.Load()
}

// ReconnectCount returns how many times the dedicated LISTEN connection has successfully reconnected.
func (n *Notifier) ReconnectCount() int64 {
	return n.reconnectCount.Load()
}

// DeliveredCount returns how many notifications have been received from PostgreSQL and dispatched locally.
func (n *Notifier) DeliveredCount() int64 {
	return n.deliveredCount.Load()
}

// SubscriberCount returns the number of active local subscribers for sessionID (or total if empty).
func (n *Notifier) SubscriberCount(sessionID string) int {
	return n.local.SubscriberCount(sessionID)
}

func (n *Notifier) openListener(ctx context.Context) (*pgx.Conn, error) {
	conn, err := n.connectFn(ctx)
	if err != nil {
		return nil, fmt.Errorf("connect postgres listener: %w", err)
	}
	if _, err := conn.Exec(ctx, n.listenSQL); err != nil {
		closeConn(conn)
		return nil, fmt.Errorf("execute %s: %w", n.listenSQL, err)
	}
	if pgConn := conn.PgConn(); pgConn != nil {
		n.backendPID.Store(pgConn.PID())
	}
	return conn, nil
}

func (n *Notifier) listenLoop(ctx context.Context, conn *pgx.Conn) {
	defer n.wg.Done()
	defer n.backendPID.Store(0)

	for {
		err := n.serveConn(ctx, conn)
		closeConn(conn)
		n.backendPID.Store(0)

		if ctx.Err() != nil {
			return
		}
		n.logger.Warn("postgres notifier listener disconnected, reconnecting", "channel", n.channel, "error", err)

		nextConn := n.reconnectLoop(ctx)
		if nextConn == nil {
			return
		}
		conn = nextConn
	}
}

func (n *Notifier) serveConn(ctx context.Context, conn *pgx.Conn) error {
	for {
		waitCtx, cancel := context.WithTimeout(ctx, n.pingInterval)
		notif, err := conn.WaitForNotification(waitCtx)
		cancel()

		if err == nil {
			if sessionID, ok := parseNotifyPayload(notif.Payload); ok {
				n.deliveredCount.Add(1)
				n.local.Notify(sessionID)
			} else {
				n.logger.Debug("ignoring malformed postgres notification payload", "channel", n.channel, "payload", notif.Payload)
			}
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, context.DeadlineExceeded) {
			pingTimeout := max(2*time.Second, min(5*time.Second, n.pingInterval))
			pingCtx, pingCancel := context.WithTimeout(ctx, pingTimeout)
			pingErr := conn.Ping(pingCtx)
			pingCancel()
			if pingErr == nil {
				continue
			}
			return fmt.Errorf("keepalive ping failed: %w", pingErr)
		}
		return err
	}
}

func (n *Notifier) reconnectLoop(ctx context.Context) *pgx.Conn {
	delay := n.reconnectBaseDelay
	for {
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}

		dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		conn, err := n.openListener(dialCtx)
		cancel()
		if err == nil {
			n.reconnectCount.Add(1)
			n.logger.Info("postgres notifier reconnected, waking all subscribers for catch-up",
				"channel", n.channel,
				"backend_pid", n.backendPID.Load(),
				"reconnects", n.reconnectCount.Load(),
			)
			// Compensation wake-up: PG NOTIFY does not buffer messages while disconnected,
			// so wake every active stream to re-pull committed events strictly by lastSeq.
			n.local.NotifyAll()
			if n.onReconnect != nil {
				n.onReconnect()
			}
			return conn
		}

		if ctx.Err() != nil {
			return nil
		}
		n.logger.Warn("postgres notifier reconnect attempt failed", "channel", n.channel, "retry_in", delay, "error", err)
		delay *= 2
		if delay > n.reconnectMaxDelay {
			delay = n.reconnectMaxDelay
		}
	}
}

func (n *Notifier) publishLoop(ctx context.Context) {
	defer n.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case sessionID := <-n.pubCh:
			pubCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			err := n.Publish(pubCtx, sessionID)
			cancel()
			if err != nil && ctx.Err() == nil {
				n.logger.Warn("postgres notifier publish failed", "channel", n.channel, "session_id", sessionID, "error", err)
			}
		}
	}
}

func closeConn(conn *pgx.Conn) {
	if conn == nil {
		return
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = conn.Close(closeCtx)
}

type notifyPayloadJSON struct {
	SessionID string `json:"sessionId"`
	LastSeq   int64  `json:"lastSeq"`
}

func parseNotifyPayload(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", false
	}
	if strings.HasPrefix(trimmed, "{") {
		var p notifyPayloadJSON
		if err := json.Unmarshal([]byte(trimmed), &p); err != nil {
			return "", false
		}
		sid := strings.TrimSpace(p.SessionID)
		return sid, sid != ""
	}
	return trimmed, true
}
