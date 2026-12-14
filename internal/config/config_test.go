package config

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadFromEnvNotifierDefaultAndNormalization(t *testing.T) {
	t.Setenv("KEPLER_NOTIFIER", "")
	cfg := LoadFromEnv()
	if cfg.NotifierBackend != NotifierLocal {
		t.Fatalf("default NotifierBackend = %q, want %q", cfg.NotifierBackend, NotifierLocal)
	}

	for _, tc := range []struct {
		raw  string
		want string
	}{
		{raw: "local", want: NotifierLocal},
		{raw: "pg", want: NotifierPG},
		{raw: "  PG  ", want: NotifierPG},
		{raw: "REDIS", want: NotifierRedis},
	} {
		t.Setenv("KEPLER_NOTIFIER", tc.raw)
		got := LoadFromEnv().NotifierBackend
		if got != tc.want {
			t.Fatalf("KEPLER_NOTIFIER=%q -> %q, want %q", tc.raw, got, tc.want)
		}
	}
}

func TestLoadFromEnvSandboxPoolAndInstance(t *testing.T) {
	t.Setenv("KEPLER_INSTANCE_ID", "node-pool-1")
	t.Setenv("KEPLER_SANDBOX_POOL_ENABLED", "true")
	t.Setenv("KEPLER_SANDBOX_POOL_MIN_IDLE", "3")
	t.Setenv("KEPLER_SANDBOX_POOL_MAX_TOTAL", "12")
	t.Setenv("KEPLER_SANDBOX_POOL_MAX_IDLE_AGE", "5m")
	t.Setenv("KEPLER_SANDBOX_POOL_REAP_INTERVAL", "15s")

	cfg := LoadFromEnv()
	if cfg.InstanceID != "node-pool-1" || !cfg.SandboxPoolEnabled || cfg.SandboxPoolMinIdle != 3 || cfg.SandboxPoolMaxTotal != 12 {
		t.Fatalf("unexpected pool config: %+v", cfg)
	}
	if cfg.SandboxPoolMaxIdleAge != 5*time.Minute || cfg.SandboxPoolReapInterval != 15*time.Second {
		t.Fatalf("unexpected pool durations: maxIdle=%v reap=%v", cfg.SandboxPoolMaxIdleAge, cfg.SandboxPoolReapInterval)
	}
}

func TestLoadFromEnvLocalFirstSQLiteDefaultAndAutoPostgres(t *testing.T) {
	t.Setenv("KEPLER_STORE", "")
	t.Setenv("KEPLER_DATABASE_URL", "")
	t.Setenv("KEPLER_SQLITE_PATH", "")

	cfg := LoadFromEnv()
	if cfg.StoreBackend != StoreSQLite {
		t.Fatalf("default StoreBackend = %q, want %q", cfg.StoreBackend, StoreSQLite)
	}
	if !strings.HasSuffix(filepath.ToSlash(cfg.SQLitePath), "/.kepler/kepler.db") && !strings.HasSuffix(filepath.ToSlash(cfg.SQLitePath), "/kepler/kepler.db") {
		t.Fatalf("unexpected default SQLitePath = %q", cfg.SQLitePath)
	}

	// Setting KEPLER_DATABASE_URL without KEPLER_STORE preserves backwards-compatible postgres selection.
	t.Setenv("KEPLER_DATABASE_URL", "postgres://u:p@127.0.0.1:5432/kepler?sslmode=disable")
	cfgPG := LoadFromEnv()
	if cfgPG.StoreBackend != StorePostgres {
		t.Fatalf("StoreBackend with KEPLER_DATABASE_URL = %q, want %q", cfgPG.StoreBackend, StorePostgres)
	}

	// Explicit KEPLER_STORE and KEPLER_SQLITE_PATH override defaults.
	t.Setenv("KEPLER_STORE", "  SQLITE ")
	t.Setenv("KEPLER_SQLITE_PATH", "/tmp/custom-kepler.db")
	cfgCustom := LoadFromEnv()
	if cfgCustom.StoreBackend != StoreSQLite || cfgCustom.SQLitePath != "/tmp/custom-kepler.db" {
		t.Fatalf("unexpected explicit sqlite config: store=%q path=%q", cfgCustom.StoreBackend, cfgCustom.SQLitePath)
	}
}
