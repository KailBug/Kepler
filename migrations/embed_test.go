package migrations_test

import (
	"strings"
	"testing"

	"github.com/KailBug/Kepler/migrations"
)

func TestEmbeddedMigrations(t *testing.T) {
	all := migrations.All()
	if len(all) != 4 {
		t.Fatalf("expected 4 migrations, got %d", len(all))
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
}
