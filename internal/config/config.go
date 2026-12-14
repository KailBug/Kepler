package config

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	defaultLeaseTTL           = 30 * time.Second
	defaultPoolMinIdle        = 2
	defaultPoolMaxTotal       = 8
	defaultPoolMaxIdleAge     = 10 * time.Minute
	defaultPoolReapInterval   = 30 * time.Second

	StoreSQLite   = "sqlite"
	StorePostgres = "postgres"
	StoreMemory   = "memory"

	NotifierLocal = "local"
	NotifierPG    = "pg"
	NotifierRedis = "redis"
)

// Config holds runtime configuration for keplerd.
type Config struct {
	InstanceID              string
	HTTPAddr                string
	StoreBackend            string // "sqlite" | "postgres" | "memory"
	SQLitePath              string // SQLite database file path or ":memory:" (used when StoreBackend == "sqlite")
	NotifierBackend         string // "local" | "pg" | "redis"
	DatabaseURL             string
	LeaseTTL                time.Duration
	SandboxRuntime          string // "runc" | "runsc"
	SandboxImage            string
	SandboxPoolEnabled      bool
	SandboxPoolMinIdle      int
	SandboxPoolMaxTotal     int
	SandboxPoolMaxIdleAge   time.Duration
	SandboxPoolReapInterval time.Duration
	WorkspaceDir            string
	DockerCmd               string // e.g. "docker" (Linux/WSL2) or "wsl -e docker" (Windows -> WSL2)
	ProxyTargets            string // optional JSON array of gateway.CredentialBinding
	PolicyFile              string // optional path to YAML/JSON tool governance policy
	IdempotencyTTL          time.Duration // optional override for gateway in_progress idempotency lock TTL (0 -> default 2m)
	OTLPEndpoint        string // optional OTLP HTTP endpoint (e.g. "http://127.0.0.1:4318")
	OTLPMetricsEndpoint string // optional OTLP HTTP metrics endpoint (e.g. OTel Collector)
	JaegerUIURL         string // optional Jaeger UI base URL for console trace links
	WebDistDir              string // optional path to built Kepler Console static bundle (default auto-detect web/dist)
	LogLevel                string
}

// LoadFromEnv loads configuration from environment variables with sensible local defaults.
func LoadFromEnv() Config {
	instanceID := strings.TrimSpace(os.Getenv("KEPLER_INSTANCE_ID"))
	if instanceID == "" {
		if h, err := os.Hostname(); err == nil && strings.TrimSpace(h) != "" {
			instanceID = strings.TrimSpace(h)
		} else {
			instanceID = "keplerd-default"
		}
	}
	storeBackend := strings.ToLower(strings.TrimSpace(os.Getenv("KEPLER_STORE")))
	if storeBackend == "" {
		if strings.TrimSpace(os.Getenv("KEPLER_DATABASE_URL")) != "" {
			storeBackend = StorePostgres
		} else {
			storeBackend = StoreSQLite
		}
	}
	return Config{
		InstanceID:              instanceID,
		HTTPAddr:                envOrDefault("KEPLER_HTTP_ADDR", "127.0.0.1:8080"),
		StoreBackend:            storeBackend,
		SQLitePath:              envOrDefault("KEPLER_SQLITE_PATH", DefaultSQLitePath()),
		NotifierBackend:         strings.ToLower(strings.TrimSpace(envOrDefault("KEPLER_NOTIFIER", NotifierLocal))),
		DatabaseURL:             envOrDefault("KEPLER_DATABASE_URL", "postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable"),
		LeaseTTL:                envDurationOrDefault("KEPLER_LEASE_TTL", defaultLeaseTTL),
		SandboxRuntime:          envOrDefault("KEPLER_SANDBOX_RUNTIME", "runc"),
		SandboxImage:            envOrDefault("KEPLER_SANDBOX_IMAGE", "python:3.12-alpine"),
		SandboxPoolEnabled:      envBoolOrDefault("KEPLER_SANDBOX_POOL_ENABLED", false),
		SandboxPoolMinIdle:      envIntOrDefault("KEPLER_SANDBOX_POOL_MIN_IDLE", defaultPoolMinIdle),
		SandboxPoolMaxTotal:     envIntOrDefault("KEPLER_SANDBOX_POOL_MAX_TOTAL", defaultPoolMaxTotal),
		SandboxPoolMaxIdleAge:   envDurationOrDefault("KEPLER_SANDBOX_POOL_MAX_IDLE_AGE", defaultPoolMaxIdleAge),
		SandboxPoolReapInterval: envDurationOrDefault("KEPLER_SANDBOX_POOL_REAP_INTERVAL", defaultPoolReapInterval),
		WorkspaceDir:            envOrDefault("KEPLER_WORKSPACE_DIR", filepath.Join(os.TempDir(), "kepler-workspaces")),
		DockerCmd:               envOrDefault("KEPLER_DOCKER_CMD", "docker"),
		ProxyTargets:            os.Getenv("KEPLER_PROXY_TARGETS"),
		PolicyFile:              os.Getenv("KEPLER_POLICY_FILE"),
		IdempotencyTTL:          envDurationOrDefault("KEPLER_IDEMPOTENCY_TTL", 0),
		OTLPEndpoint:            os.Getenv("KEPLER_OTLP_ENDPOINT"),
		OTLPMetricsEndpoint:     os.Getenv("KEPLER_OTLP_METRICS_ENDPOINT"),
		JaegerUIURL:             envOrDefault("KEPLER_JAEGER_UI_URL", "http://127.0.0.1:16686"),
		WebDistDir:              envOrDefault("KEPLER_WEB_DIST", "web/dist"),
		LogLevel:                envOrDefault("KEPLER_LOG_LEVEL", "info"),
	}
}

// DefaultSQLitePath returns the default local-first SQLite file path (~/.kepler/kepler.db).
func DefaultSQLitePath() string {
	if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		return filepath.Join(home, ".kepler", "kepler.db")
	}
	return filepath.Join(os.TempDir(), "kepler", "kepler.db")
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envDurationOrDefault(key string, fallback time.Duration) time.Duration {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return fallback
}

func envIntOrDefault(key string, fallback int) int {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			return n
		}
	}
	return fallback
}

func envBoolOrDefault(key string, fallback bool) bool {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if b, err := strconv.ParseBool(raw); err == nil {
			return b
		}
	}
	return fallback
}
