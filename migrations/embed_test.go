package migrations_test

import (
	"strings"
	"testing"

	"github.com/KailBug/Kepler/migrations"
)

func TestEmbeddedMigrations(t *testing.T) {
	all := migrations.All()
	if len(all) != 5 {
		t.Fatalf("expected 5 migrations, got %d", len(all))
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
}
