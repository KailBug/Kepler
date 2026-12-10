package migrations

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const migrationAdvisoryLockKey int64 = 7281940112345

// Migration pairs a unique version identifier with an idempotent SQL migration script.
type Migration struct {
	Version string
	SQL     string
}

// Apply executes any unapplied migrations in order under a PostgreSQL advisory lock,
// recording each applied version in `schema_migrations`.
//
// When all requested versions are already recorded, Apply returns immediately after a single
// lock-free SELECT without executing any DDL (avoiding ACCESS EXCLUSIVE lock deadlocks
// during rolling multi-instance restarts under active write load).
func Apply(ctx context.Context, pool *pgxpool.Pool, list []Migration) error {
	if len(list) == 0 {
		return nil
	}

	// Fast lock-free check: if schema_migrations exists and every requested version is recorded, skip DDL.
	if applied, ok := loadAppliedVersions(ctx, pool); ok && allApplied(applied, list) {
		return nil
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire connection for migrations: %w", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrationAdvisoryLockKey); err != nil {
		return fmt.Errorf("acquire migration advisory lock: %w", err)
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _ = conn.Exec(unlockCtx, `SELECT pg_advisory_unlock($1)`, migrationAdvisoryLockKey)
		cancel()
	}()

	if _, err := conn.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version       TEXT PRIMARY KEY,
			applied_at_ms BIGINT NOT NULL
		)
	`); err != nil {
		return fmt.Errorf("ensure schema_migrations table: %w", err)
	}

	applied, err := loadAppliedVersionsConn(ctx, conn)
	if err != nil {
		return fmt.Errorf("query applied migrations: %w", err)
	}

	for _, m := range list {
		if applied[m.Version] {
			continue
		}
		if _, err := conn.Exec(ctx, m.SQL); err != nil {
			return fmt.Errorf("apply migration %q: %w", m.Version, err)
		}
		if _, err := conn.Exec(ctx, `
			INSERT INTO schema_migrations (version, applied_at_ms)
			VALUES ($1, $2)
			ON CONFLICT (version) DO NOTHING
		`, m.Version, time.Now().UnixMilli()); err != nil {
			return fmt.Errorf("record migration %q: %w", m.Version, err)
		}
		applied[m.Version] = true
	}
	return nil
}

func loadAppliedVersions(ctx context.Context, pool *pgxpool.Pool) (map[string]bool, bool) {
	rows, err := pool.Query(ctx, `SELECT version FROM schema_migrations`)
	if err != nil {
		return nil, false
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, false
		}
		out[v] = true
	}
	if rows.Err() != nil {
		return nil, false
	}
	return out, true
}

func loadAppliedVersionsConn(ctx context.Context, conn *pgxpool.Conn) (map[string]bool, error) {
	rows, err := conn.Query(ctx, `SELECT version FROM schema_migrations`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out[v] = true
	}
	return out, rows.Err()
}

func allApplied(applied map[string]bool, list []Migration) bool {
	for _, m := range list {
		if !applied[m.Version] {
			return false
		}
	}
	return true
}
