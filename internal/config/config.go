package config

import (
	"os"
	"strings"
	"time"
)

const (
	defaultLeaseTTL = 30 * time.Second

	NotifierLocal = "local"
	NotifierPG    = "pg"
	NotifierRedis = "redis"
)

// Config holds runtime configuration for keplerd.
type Config struct {
	HTTPAddr        string
	StoreBackend    string // "postgres" | "memory"
	NotifierBackend string // "local" | "pg" | "redis"
	DatabaseURL     string
	LeaseTTL        time.Duration
	SandboxRuntime  string // "runc" | "runsc"
	SandboxImage    string
	DockerCmd       string // e.g. "docker" (Linux/WSL2) or "wsl -e docker" (Windows -> WSL2)
	ProxyTargets    string // optional JSON array of gateway.CredentialBinding
	PolicyFile      string // optional path to YAML/JSON tool governance policy
	OTLPEndpoint    string // optional OTLP HTTP endpoint (e.g. "http://127.0.0.1:4318")
	JaegerUIURL     string // optional Jaeger UI base URL for console trace links
	WebDistDir      string // optional path to built Kepler Console static bundle (default auto-detect web/dist)
	LogLevel        string
}

// LoadFromEnv loads configuration from environment variables with sensible local defaults.
func LoadFromEnv() Config {
	leaseTTL := defaultLeaseTTL
	if raw := os.Getenv("KEPLER_LEASE_TTL"); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			leaseTTL = d
		}
	}
	return Config{
		HTTPAddr:        envOrDefault("KEPLER_HTTP_ADDR", "127.0.0.1:8080"),
		StoreBackend:    envOrDefault("KEPLER_STORE", "postgres"),
		NotifierBackend: strings.ToLower(strings.TrimSpace(envOrDefault("KEPLER_NOTIFIER", NotifierLocal))),
		DatabaseURL:     envOrDefault("KEPLER_DATABASE_URL", "postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable"),
		LeaseTTL:        leaseTTL,
		SandboxRuntime:  envOrDefault("KEPLER_SANDBOX_RUNTIME", "runc"),
		SandboxImage:    envOrDefault("KEPLER_SANDBOX_IMAGE", "python:3.12-alpine"),
		DockerCmd:       envOrDefault("KEPLER_DOCKER_CMD", "docker"),
		ProxyTargets:    os.Getenv("KEPLER_PROXY_TARGETS"),
		PolicyFile:      os.Getenv("KEPLER_POLICY_FILE"),
		OTLPEndpoint:    os.Getenv("KEPLER_OTLP_ENDPOINT"),
		JaegerUIURL:     envOrDefault("KEPLER_JAEGER_UI_URL", "http://127.0.0.1:16686"),
		WebDistDir:      envOrDefault("KEPLER_WEB_DIST", "web/dist"),
		LogLevel:        envOrDefault("KEPLER_LOG_LEVEL", "info"),
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
