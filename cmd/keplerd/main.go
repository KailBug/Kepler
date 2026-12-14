package main

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/KailBug/Kepler/gen/go/kepler/v1/keplerv1connect"
	"github.com/KailBug/Kepler/internal/api"
	"github.com/KailBug/Kepler/internal/config"
	"github.com/KailBug/Kepler/internal/gateway"
	"github.com/KailBug/Kepler/internal/module"
	"github.com/KailBug/Kepler/internal/runtime"
	"github.com/KailBug/Kepler/internal/runtime/memory"
	"github.com/KailBug/Kepler/internal/runtime/postgres"
	sqlitestore "github.com/KailBug/Kepler/internal/runtime/sqlite"
	"github.com/KailBug/Kepler/internal/sqlitedb"
	"github.com/KailBug/Kepler/internal/telemetry"
	"github.com/jackc/pgx/v5/pgxpool"
)

// runtimeModule manages the Durable Runtime store lifecycle and mounts Worker/Session services.
type runtimeModule struct {
	cfg      config.Config
	srv      *api.Server
	logger   *slog.Logger
	pool     *pgxpool.Pool
	sqliteDB *sql.DB
	store    runtime.Store
	notifier runtime.Notifier
	worker   *runtime.WorkerService
	sessions *runtime.SessionService
}

func (m *runtimeModule) Name() string        { return "runtime" }
func (m *runtimeModule) Pool() *pgxpool.Pool { return m.pool }
func (m *runtimeModule) SQLiteDB() *sql.DB   { return m.sqliteDB }
func (m *runtimeModule) ResolveSessionAgent(ctx context.Context, sessionID string) string {
	if m.store == nil || sessionID == "" {
		return ""
	}
	sess, _, err := m.store.GetSession(ctx, sessionID)
	if err != nil {
		return ""
	}
	return sess.AgentID
}

func (m *runtimeModule) Start(ctx context.Context) error {
	storeBackend := strings.ToLower(strings.TrimSpace(m.cfg.StoreBackend))
	if storeBackend == "" {
		storeBackend = config.StoreSQLite
	}
	notifierBackend := strings.ToLower(strings.TrimSpace(m.cfg.NotifierBackend))
	if notifierBackend == "" {
		notifierBackend = config.NotifierLocal
	}
	if err := validateNotifierConfig(storeBackend, notifierBackend); err != nil {
		return err
	}

	switch storeBackend {
	case config.StoreMemory:
		m.store = memory.New()
		m.logger.Info("runtime store initialized", "backend", "memory")
	case config.StoreSQLite:
		sqlitePath := strings.TrimSpace(m.cfg.SQLitePath)
		if sqlitePath == "" {
			sqlitePath = config.DefaultSQLitePath()
		}
		db, err := sqlitedb.Open(ctx, sqlitePath)
		if err != nil {
			return fmt.Errorf("open sqlite: %w", err)
		}
		st := sqlitestore.New(db)
		if err := st.Migrate(ctx); err != nil {
			_ = db.Close()
			return fmt.Errorf("migrate sqlite: %w", err)
		}
		m.sqliteDB = db
		m.store = st
		m.logger.Info("runtime store initialized", "backend", "sqlite", "path", sqlitePath)
	case config.StorePostgres:
		pool, err := pgxpool.New(ctx, m.cfg.DatabaseURL)
		if err != nil {
			return fmt.Errorf("connect postgres: %w", err)
		}
		if err := pool.Ping(ctx); err != nil {
			pool.Close()
			return fmt.Errorf("ping postgres: %w", err)
		}
		pgStore := postgres.New(pool)
		if err := pgStore.Migrate(ctx); err != nil {
			pool.Close()
			return fmt.Errorf("migrate postgres: %w", err)
		}
		m.pool = pool
		m.store = pgStore
		m.logger.Info("runtime store initialized", "backend", "postgres")
	default:
		return fmt.Errorf("unsupported KEPLER_STORE %q (expected sqlite, postgres, or memory)", m.cfg.StoreBackend)
	}

	notifier, err := m.initNotifier(ctx, notifierBackend)
	if err != nil {
		if m.pool != nil {
			m.pool.Close()
			m.pool = nil
		}
		if m.sqliteDB != nil {
			_ = m.sqliteDB.Close()
			m.sqliteDB = nil
		}
		return err
	}
	m.notifier = notifier
	m.logger.Info("runtime notifier initialized", "backend", notifierBackend)

	m.worker = runtime.NewWorkerService(m.store, runtime.WorkerServiceOptions{
		LeaseTTL: m.cfg.LeaseTTL,
		Notifier: m.notifier,
	})
	m.sessions = runtime.NewSessionService(m.store, runtime.SessionServiceOptions{
		Notifier:      m.notifier,
		OnTaskCreated: m.worker.NotifyNewTask,
	})

	keplerv1connect.RegisterWorkerServiceHandler(m.srv.Connect(), m.worker)
	keplerv1connect.RegisterSessionServiceHandler(m.srv.Connect(), m.sessions)
	api.MountSessionRoutes(m.srv.Mux(), api.SessionRoutesOptions{
		Store:            m.store,
		Notifier:         m.notifier,
		OnTaskCreated:    m.worker.NotifyNewTask,
		WorkerStaleAfter: max(30*time.Second, m.cfg.LeaseTTL),
	})
	return nil
}

func validateNotifierConfig(storeBackend, notifierBackend string) error {
	switch notifierBackend {
	case config.NotifierLocal:
		return nil
	case config.NotifierPG:
		if storeBackend != "postgres" {
			return fmt.Errorf("KEPLER_NOTIFIER=%q requires KEPLER_STORE=postgres (got %q)", notifierBackend, storeBackend)
		}
		return nil
	case config.NotifierRedis:
		return fmt.Errorf("KEPLER_NOTIFIER=%q is not implemented yet", notifierBackend)
	default:
		return fmt.Errorf("unsupported KEPLER_NOTIFIER %q (expected local, pg, or redis)", notifierBackend)
	}
}

func (m *runtimeModule) initNotifier(ctx context.Context, notifierBackend string) (runtime.Notifier, error) {
	switch notifierBackend {
	case config.NotifierLocal:
		return runtime.NewLocalNotifier(), nil
	case config.NotifierPG:
		n, err := postgres.NewNotifier(m.pool, postgres.NotifierOptions{
			Logger:              m.logger,
			SkipPublishOnNotify: true, // postgres.Store already emits transactional pg_notify
		})
		if err != nil {
			return nil, err
		}
		if err := n.Start(ctx); err != nil {
			return nil, fmt.Errorf("start postgres notifier: %w", err)
		}
		return n, nil
	default:
		return nil, validateNotifierConfig(m.cfg.StoreBackend, notifierBackend)
	}
}

func (m *runtimeModule) Stop(ctx context.Context) error {
	var stopErr error
	if stopper, ok := m.notifier.(interface{ Stop(context.Context) error }); ok {
		if err := stopper.Stop(ctx); err != nil {
			stopErr = err
		}
	} else if closer, ok := m.notifier.(io.Closer); ok {
		if err := closer.Close(); err != nil {
			stopErr = err
		}
	}
	if m.pool != nil {
		m.pool.Close()
		m.pool = nil
	}
	if m.sqliteDB != nil {
		if err := m.sqliteDB.Close(); err != nil && stopErr == nil {
			stopErr = err
		}
		m.sqliteDB = nil
	}
	return stopErr
}

func buildServer(cfg config.Config, logger *slog.Logger) (*module.Registry, *api.Server, error) {
	reg := module.NewRegistry()
	tel := telemetry.NewModule(telemetry.Options{
		ServiceName:         "keplerd",
		OTLPEndpoint:        cfg.OTLPEndpoint,
		OTLPMetricsEndpoint: cfg.OTLPMetricsEndpoint,
		Logger:              logger,
	})
	srv := api.NewServer(cfg.HTTPAddr, reg.Names, logger)
	srv.SetJaegerUIURL(cfg.JaegerUIURL)
	if cfg.WebDistDir != "" {
		api.MountConsoleStatic(srv.Mux(), cfg.WebDistDir)
	}
	rt := &runtimeModule{cfg: cfg, srv: srv, logger: logger}
	gw := gateway.NewModule(gateway.ModuleOptions{
		Mux:                     srv.Mux(),
		Logger:                  logger,
		InstanceID:              cfg.InstanceID,
		PoolProvider:            rt.Pool,
		SQLiteDBProvider:        rt.SQLiteDB,
		PolicyFile:              cfg.PolicyFile,
		DockerCmd:               cfg.DockerCmd,
		SandboxRuntime:          cfg.SandboxRuntime,
		SandboxImage:            cfg.SandboxImage,
		SandboxPoolEnabled:      cfg.SandboxPoolEnabled,
		SandboxPoolMinIdle:      cfg.SandboxPoolMinIdle,
		SandboxPoolMaxTotal:     cfg.SandboxPoolMaxTotal,
		SandboxPoolMaxIdleAge:   cfg.SandboxPoolMaxIdleAge,
		SandboxPoolReapInterval: cfg.SandboxPoolReapInterval,
		WorkspaceRootDir:        cfg.WorkspaceDir,
		ProxyTargets:            cfg.ProxyTargets,
		IdempotencyTTL:          cfg.IdempotencyTTL,
		SessionAgentResolver:    rt.ResolveSessionAgent,
	})
	srv.SetSandboxPoolStatsProvider(func() any {
		if wp := gw.SandboxPool(); wp != nil {
			return wp.Stats()
		}
		return nil
	})

	for _, mod := range []module.Module{tel, rt, gw, srv} {
		if err := reg.Register(mod); err != nil {
			return nil, nil, fmt.Errorf("register module %q: %w", mod.Name(), err)
		}
	}
	return reg, srv, nil
}

func main() {
	cfg := config.LoadFromEnv()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	reg, _, err := buildServer(cfg, logger)
	if err != nil {
		logger.Error("keplerd assemble failed", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := reg.StartAll(ctx); err != nil {
		logger.Error("keplerd startup failed", "error", err)
		os.Exit(1)
	}
	logger.Info("keplerd started", "modules", reg.Names(), "sandbox_runtime", cfg.SandboxRuntime)

	<-ctx.Done()
	logger.Info("shutting down keplerd...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := reg.StopAll(shutdownCtx); err != nil {
		logger.Error("keplerd shutdown completed with errors", "error", err)
		os.Exit(1)
	}
	logger.Info("keplerd stopped cleanly")
}
