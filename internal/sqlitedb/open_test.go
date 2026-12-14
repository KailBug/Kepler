package sqlitedb_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/KailBug/Kepler/internal/sqlitedb"
)

func TestOpenMemoryAndFilePragmas(t *testing.T) {
	ctx := context.Background()

	// 1. In-memory DB: foreign_keys must be ON.
	memDB, err := sqlitedb.Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("Open(:memory:): %v", err)
	}
	defer memDB.Close()

	var fk int
	if err := memDB.QueryRowContext(ctx, `PRAGMA foreign_keys`).Scan(&fk); err != nil || fk != 1 {
		t.Fatalf("memory PRAGMA foreign_keys = %d (err=%v), want 1", fk, err)
	}

	// 2. File-backed DB: auto-creates nested directories, enables WAL + foreign_keys.
	dbPath := filepath.Join(t.TempDir(), "a", "b", "kepler.db")
	fileDB, err := sqlitedb.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open(%q): %v", dbPath, err)
	}
	defer fileDB.Close()

	if _, err := os.Stat(dbPath); err != nil {
		t.Fatalf("expected sqlite file %q to exist: %v", dbPath, err)
	}
	var journalMode string
	if err := fileDB.QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&journalMode); err != nil || !strings.EqualFold(journalMode, "wal") {
		t.Fatalf("file PRAGMA journal_mode = %q (err=%v), want wal", journalMode, err)
	}
	if err := fileDB.QueryRowContext(ctx, `PRAGMA foreign_keys`).Scan(&fk); err != nil || fk != 1 {
		t.Fatalf("file PRAGMA foreign_keys = %d (err=%v), want 1", fk, err)
	}

	// 3. Unique constraint detection helper.
	if _, err := fileDB.ExecContext(ctx, `CREATE TABLE uniq_test (id TEXT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := fileDB.ExecContext(ctx, `INSERT INTO uniq_test (id) VALUES ('k1')`); err != nil {
		t.Fatalf("INSERT(1): %v", err)
	}
	_, dupErr := fileDB.ExecContext(ctx, `INSERT INTO uniq_test (id) VALUES ('k1')`)
	if !sqlitedb.IsUniqueConstraint(dupErr) {
		t.Fatalf("expected IsUniqueConstraint=true, got err=%v", dupErr)
	}
	if sqlitedb.IsUniqueConstraint(nil) || sqlitedb.IsUniqueConstraint(errors.New("some other error")) {
		t.Fatal("IsUniqueConstraint returned true for non-constraint errors")
	}
}
