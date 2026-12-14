package migrations_test

import (
	"strings"
	"testing"

	"github.com/KailBug/Kepler/migrations"
)

func TestEmbeddedMigrations(t *testing.T) {
	all := migrations.All()
	if len(all) != 6 {
		t.Fatalf("expected 6 migrations, got %d", len(all))
	}
	for i, sql := range all {
		if strings.TrimSpace(sql) == "" {
			t.Fatalf("migration[%d] is empty", i)
		}
	}
	if !strings.Contains(migrations.TaskRetrySQL, "max_attempts") ||
		!strings.Contains(migrations.TaskRetrySQL, "lease_expires_at_ms") {
		t.Fatalf("TaskRetrySQL missing expected columns: %s", migrations.TaskRetrySQL)
	}
	if !strings.Contains(migrations.WorkspaceSQL, "CREATE TABLE IF NOT EXISTS workspaces") ||
		!strings.Contains(migrations.WorkspaceSQL, "host_path") ||
		!strings.Contains(migrations.WorkspaceSQL, "size_bytes") {
		t.Fatalf("WorkspaceSQL missing expected schema: %s", migrations.WorkspaceSQL)
	}
	if !strings.Contains(migrations.RBACAuditSQL, "tenant_id") ||
		!strings.Contains(migrations.RBACAuditSQL, "agent_id") {
		t.Fatalf("RBACAuditSQL missing expected columns: %s", migrations.RBACAuditSQL)
	}

	sqliteAll := migrations.SQLiteAll()
	if len(sqliteAll) != 3 {
		t.Fatalf("expected 3 sqlite migrations, got %d", len(sqliteAll))
	}
	for i, m := range sqliteAll {
		if strings.TrimSpace(m.Version) == "" || strings.TrimSpace(m.SQL) == "" {
			t.Fatalf("sqlite migration[%d] is empty: %+v", i, m)
		}
	}
}
