package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/KailBug/Kepler/internal/controlplane"
	"github.com/KailBug/Kepler/internal/sandbox"
	"github.com/KailBug/Kepler/internal/sandbox/docker"
	"github.com/KailBug/Kepler/internal/sandbox/pool"
	"github.com/KailBug/Kepler/internal/workspace"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ModuleOptions configures the pluggable MCP Gateway module for keplerd.
type ModuleOptions struct {
	Mux                     *http.ServeMux
	Logger                  *slog.Logger
	InstanceID              string                    // keplerd node/instance identifier for container labels & orphan reaping
	PoolProvider            func() *pgxpool.Pool      // optional shared PostgreSQL pool
	SQLiteDBProvider        func() *sql.DB            // optional shared embedded SQLite database (nil -> memory if PoolProvider also nil)
	Store                   Store                     // optional explicit Store override
	Sandbox                 sandbox.Provider          // optional SandboxProvider override
	Policy                  controlplane.PolicyEngine // optional explicit PolicyEngine override
	PolicyFile              string                    // optional path to YAML/JSON policy file
	DockerCmd               string                    // e.g. "docker" or "wsl -e docker"
	SandboxRuntime          string                    // "runc" | "runsc"
	SandboxImage            string                    // default "python:3.12-alpine"
	SandboxPoolEnabled      bool                      // enable Warm Pool decorator + Reaper around docker.Provider
	SandboxPoolMinIdle      int                       // target pre-warmed idle containers per Spec bucket
	SandboxPoolMaxTotal     int                       // global cap across idle + in-use + warming + releasing
	SandboxPoolMaxIdleAge   time.Duration             // idle container rotation TTL
	SandboxPoolReapInterval time.Duration             // periodic orphan reaper interval
	Workspaces              *workspace.Manager        // optional explicit session Workspace Manager override
	WorkspaceRootDir        string                    // optional root directory for session workspaces
	ProxyTargets            string                                              // optional JSON array of CredentialBinding
	SessionAgentResolver    func(ctx context.Context, sessionID string) string  // optional authoritative session_id -> agent_id resolver
	IdempotencyTTL          time.Duration                                       // optional override for in_progress lock TTL
	ReapInterval            time.Duration             // optional override for hanging lock reaper interval
}

// Module adapts Gateway into a lifecycle-managed keplerd module (implements module.Module).
type Module struct {
	opts        ModuleOptions
	logger      *slog.Logger
	gateway     *Gateway
	sandboxPool *pool.Provider
	workspaces  *workspace.Manager
	stopReaper  func()
}

func NewModule(opts ModuleOptions) *Module {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Module{
		opts:   opts,
		logger: logger,
	}
}

func (m *Module) Name() string { return "gateway" }

// Gateway exposes the initialized Gateway instance after Start.
func (m *Module) Gateway() *Gateway { return m.gateway }

// SandboxPool exposes the active Warm Pool decorator when SandboxPoolEnabled is true.
func (m *Module) SandboxPool() *pool.Provider { return m.sandboxPool }

// Workspaces exposes the session Workspace Manager when configured.
func (m *Module) Workspaces() *workspace.Manager { return m.workspaces }

func (m *Module) Start(ctx context.Context) error {
	var pgPool *pgxpool.Pool
	if m.opts.PoolProvider != nil {
		pgPool = m.opts.PoolProvider()
	}
	var sqliteDB *sql.DB
	if m.opts.SQLiteDBProvider != nil {
		sqliteDB = m.opts.SQLiteDBProvider()
	}

	store := m.opts.Store
	backend := "custom"
	if store == nil {
		switch {
		case pgPool != nil:
			pgStore := NewPostgresStore(pgPool).WithLeaseTTL(m.opts.IdempotencyTTL)
			if err := pgStore.Migrate(ctx); err != nil {
				return fmt.Errorf("migrate gateway postgres tables: %w", err)
			}
			store = pgStore
			backend = "postgres"
		case sqliteDB != nil:
			sqliteStore := NewSQLiteStore(sqliteDB).WithLeaseTTL(m.opts.IdempotencyTTL)
			if err := sqliteStore.Migrate(ctx); err != nil {
				return fmt.Errorf("migrate gateway sqlite tables: %w", err)
			}
			store = sqliteStore
			backend = "sqlite"
		default:
			store = NewMemoryStore().WithLeaseTTL(m.opts.IdempotencyTTL)
			backend = "memory"
		}
	}

	wsMgr := m.opts.Workspaces
	if wsMgr == nil && strings.TrimSpace(m.opts.WorkspaceRootDir) != "" {
		var wsStore workspace.Store
		switch {
		case pgPool != nil:
			pgWS := workspace.NewPostgresStore(pgPool)
			if err := pgWS.Migrate(ctx); err != nil {
				return fmt.Errorf("migrate workspace postgres table: %w", err)
			}
			wsStore = pgWS
		case sqliteDB != nil:
			sqliteWS := workspace.NewSQLiteStore(sqliteDB)
			if err := sqliteWS.Migrate(ctx); err != nil {
				return fmt.Errorf("migrate workspace sqlite table: %w", err)
			}
			wsStore = sqliteWS
		default:
			wsStore = workspace.NewMemoryStore()
		}
		var err error
		wsMgr, err = workspace.NewManager(wsStore, m.opts.WorkspaceRootDir)
		if err != nil {
			return fmt.Errorf("init workspace manager: %w", err)
		}
	}
	m.workspaces = wsMgr

	spec := sandbox.DefaultSpec(m.opts.SandboxRuntime)
	if m.opts.SandboxImage != "" {
		spec.Image = m.opts.SandboxImage
	}

	sb := m.opts.Sandbox
	if sb == nil {
		var labels map[string]string
		if m.opts.SandboxPoolEnabled {
			labels = sandbox.PoolLabels(m.opts.InstanceID)
		} else if m.opts.InstanceID != "" {
			labels = map[string]string{sandbox.LabelInstance: m.opts.InstanceID}
		}
		dockerProvider := docker.New(docker.Options{
			CommandPrefix:  docker.ParseCommandPrefix(m.opts.DockerCmd),
			DefaultRuntime: m.opts.SandboxRuntime,
			DefaultImage:   m.opts.SandboxImage,
			Labels:         labels,
		})
		if m.opts.SandboxPoolEnabled {
			warmPool, err := pool.New(dockerProvider, pool.Options{
				InstanceID:     m.opts.InstanceID,
				MinIdle:        m.opts.SandboxPoolMinIdle,
				MaxTotal:       m.opts.SandboxPoolMaxTotal,
				MaxIdleAge:     m.opts.SandboxPoolMaxIdleAge,
				ReapInterval:   m.opts.SandboxPoolReapInterval,
				PrewarmSpecs:   []sandbox.Spec{spec},
				DefaultRuntime: spec.Runtime,
				DefaultImage:   spec.Image,
				Logger:         m.logger,
			})
			if err != nil {
				return fmt.Errorf("init sandbox warm pool: %w", err)
			}
			m.sandboxPool = warmPool
			sb = warmPool
		} else {
			sb = dockerProvider
		}
	}

	gw := New(store).WithLogger(m.logger)
	if m.opts.SessionAgentResolver != nil {
		gw.SetSessionAgentResolver(m.opts.SessionAgentResolver)
	}
	policy := m.opts.Policy
	if policy == nil && strings.TrimSpace(m.opts.PolicyFile) != "" {
		loaded, err := controlplane.LoadPolicyFile(m.opts.PolicyFile)
		if err != nil {
			return fmt.Errorf("load gateway policy: %w", err)
		}
		policy = loaded
	}
	if policy != nil {
		gw.SetPolicy(policy)
	}

	if provider, ok := policy.(controlplane.UpstreamPolicyProvider); ok {
		for _, upCfg := range provider.ConfiguredUpstreams() {
			if err := gw.RegisterConfiguredUpstream(upCfg, UpstreamBuildOptions{
				SandboxProvider: sb,
				SandboxSpec:     spec,
				Logger:          m.logger,
			}); err != nil {
				_ = gw.Close(ctx)
				return fmt.Errorf("register upstream %q: %w", upCfg.Name, err)
			}
		}
	}

	if err := gw.Register(NewPythonExecToolWithOptions(PythonExecOptions{
		Provider:   sb,
		Spec:       spec,
		Workspaces: wsMgr,
	})); err != nil {
		return fmt.Errorf("register python_exec tool: %w", err)
	}

	if raw := strings.TrimSpace(m.opts.ProxyTargets); raw != "" {
		var bindings []CredentialBinding
		if err := json.Unmarshal([]byte(raw), &bindings); err != nil {
			return fmt.Errorf("parse KEPLER_PROXY_TARGETS: %w", err)
		}
		if len(bindings) > 0 {
			requireApproval := false
			for _, b := range bindings {
				if b.RequireApproval {
					requireApproval = true
					break
				}
			}
			if err := RegisterCredentialProxyTool(gw, CredentialProxyOptions{
				Bindings:        bindings,
				RequireApproval: requireApproval,
			}); err != nil {
				return fmt.Errorf("register http_proxy tool: %w", err)
			}
		}
	}

	if m.opts.Mux != nil {
		m.opts.Mux.Handle("/mcp", gw.MCPHandler())
		m.opts.Mux.Handle("GET /api/v1/tools", gw.ToolsHandler())
		m.opts.Mux.Handle("GET /api/v1/audit", gw.AuditHandler())
		gw.MountLedgerRoutes(m.opts.Mux)
	}

	m.gateway = gw
	m.stopReaper = gw.StartReaper(context.Background(), m.opts.ReapInterval, m.logger)
	toolNames := make([]string, 0, len(gw.ListTools()))
	for _, t := range gw.ListTools() {
		toolNames = append(toolNames, t.Name)
	}
	m.logger.Info("mcp gateway initialized",
		"store", backend,
		"sandbox_runtime", spec.Runtime,
		"sandbox_pool_enabled", m.sandboxPool != nil,
		"workspace_dir", func() string {
			if wsMgr != nil {
				return wsMgr.RootDir()
			}
			return ""
		}(),
		"tools", toolNames,
	)
	return nil
}

func (m *Module) Stop(ctx context.Context) error {
	if m.stopReaper != nil {
		m.stopReaper()
		m.stopReaper = nil
	}
	var errs []error
	if m.gateway != nil {
		if err := m.gateway.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if m.sandboxPool != nil {
		if err := m.sandboxPool.Close(ctx); err != nil {
			errs = append(errs, err)
		}
		m.sandboxPool = nil
	}
	return errors.Join(errs...)
}
