package sqlitedb

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	_ "modernc.org/sqlite"
)

// Open opens and configures an embedded SQLite database for Kepler local-first persistence.
//
// Pass ":memory:" (or an empty string, which defaults to ":memory:") for an isolated in-memory
// database, or a filesystem path (parent directories are created automatically).
//
// The connection pool is configured with MaxOpenConns=1 plus WAL / foreign_keys / busy_timeout
// PRAGMAs so concurrent in-process goroutines serialize cleanly without SQLITE_BUSY upgrade
// deadlocks and in-memory databases always share a single connection.
func Open(ctx context.Context, path string) (*sql.DB, error) {
	dsn := strings.TrimSpace(path)
	if dsn == "" {
		dsn = ":memory:"
	}

	isMemory := dsn == ":memory:" || strings.Contains(strings.ToLower(dsn), "mode=memory")
	if !isMemory && !strings.HasPrefix(dsn, "file:") {
		dir := filepath.Dir(dsn)
		if dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, fmt.Errorf("create sqlite directory %q: %w", dir, err)
			}
		}
	}

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %q: %w", dsn, err)
	}

	// Single connection serializes write transactions cleanly in-process and keeps :memory: consistent.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite %q: %w", dsn, err)
	}

	pragmas := []string{
		`PRAGMA foreign_keys = ON`,
		`PRAGMA busy_timeout = 5000`,
	}
	if !isMemory {
		pragmas = append(pragmas,
			`PRAGMA journal_mode = WAL`,
			`PRAGMA synchronous = NORMAL`,
		)
	}
	for _, p := range pragmas {
		if _, err := db.ExecContext(ctx, p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("configure sqlite (%s): %w", p, err)
		}
	}

	return db, nil
}

// IsUniqueConstraint reports whether err is a SQLite UNIQUE / PRIMARY KEY constraint violation.
func IsUniqueConstraint(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint failed") ||
		strings.Contains(msg, "primary key constraint failed") ||
		strings.Contains(msg, "constraint failed: unique")
}
