package migrations

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"
	"time"
)

// SQLiteRuntimeSQL is the SQLite schema for Kepler Durable Runtime (sessions / events / tasks / workers).
//
//go:embed sqlite_001_runtime.sql
var SQLiteRuntimeSQL string

// SQLiteGatewaySQL is the SQLite schema for MCP Gateway idempotency and audit logs.
//
//go:embed sqlite_002_gateway.sql
var SQLiteGatewaySQL string

// SQLiteWorkspaceSQL is the SQLite schema for sandbox workspaces.
//
//go:embed sqlite_003_workspace.sql
var SQLiteWorkspaceSQL string

// SQLiteSideEffectLedgerSQL upgrades SQLite tool_idempotency to the Side-Effect Staging Ledger schema.
//
//go:embed sqlite_004_side_effect_ledger.sql
var SQLiteSideEffectLedgerSQL string

// SQLiteAll returns all embedded SQLite migrations in execution order.
func SQLiteAll() []Migration {
	return []Migration{
		{Version: "sqlite_001_runtime", SQL: SQLiteRuntimeSQL},
		{Version: "sqlite_002_gateway", SQL: SQLiteGatewaySQL},
		{Version: "sqlite_003_workspace", SQL: SQLiteWorkspaceSQL},
		{Version: "sqlite_004_side_effect_ledger", SQL: SQLiteSideEffectLedgerSQL},
	}
}

// ApplySQLite executes any unapplied SQLite migrations idempotently and records them in `schema_migrations`.
func ApplySQLite(ctx context.Context, db *sql.DB, list []Migration) error {
	if len(list) == 0 {
		return nil
	}

	if applied, ok := loadSQLiteAppliedVersions(ctx, db); ok && allApplied(applied, list) {
		return nil
	}

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version       TEXT PRIMARY KEY,
			applied_at_ms INTEGER NOT NULL
		)
	`); err != nil {
		return fmt.Errorf("ensure sqlite schema_migrations table: %w", err)
	}

	applied, ok := loadSQLiteAppliedVersions(ctx, db)
	if !ok {
		return fmt.Errorf("query sqlite schema_migrations failed")
	}

	for _, m := range list {
		if applied[m.Version] {
			continue
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("begin sqlite migration %q: %w", m.Version, err)
		}
		if _, err := tx.ExecContext(ctx, m.SQL); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("apply sqlite migration %q: %w", m.Version, err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms)
			VALUES (?, ?)
		`, m.Version, time.Now().UnixMilli()); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("record sqlite migration %q: %w", m.Version, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit sqlite migration %q: %w", m.Version, err)
		}
		applied[m.Version] = true
	}
	return nil
}

func loadSQLiteAppliedVersions(ctx context.Context, db *sql.DB) (map[string]bool, bool) {
	rows, err := db.QueryContext(ctx, `SELECT version FROM schema_migrations`)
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
