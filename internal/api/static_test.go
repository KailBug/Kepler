package api

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMountConsoleStatic(t *testing.T) {
	dir := t.TempDir()
	assetsDir := filepath.Join(dir, "assets")
	if err := os.MkdirAll(assetsDir, 0o755); err != nil {
		t.Fatalf("mkdir assets: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.html"), []byte("<!doctype html><div id=\"root\">kepler-console</div>"), 0o644); err != nil {
		t.Fatalf("write index.html: %v", err)
	}
	if err := os.WriteFile(filepath.Join(assetsDir, "app.js"), []byte("console.log('kepler')"), 0o644); err != nil {
		t.Fatalf("write app.js: %v", err)
	}

	mux := http.NewServeMux()
	// Verify coexistence with both method-qualified and methodless routes (e.g. /mcp, Connect-RPC) without ServeMux panic.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("mcp-ok"))
	})
	mux.HandleFunc("/kepler.v1.WorkerService/AcquireTask", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("rpc-ok"))
	})

	MountConsoleStatic(mux, dir)

	cases := []struct {
		name       string
		method     string
		path       string
		wantStatus int
		wantSubstr string
	}{
		{"root serves index.html", http.MethodGet, "/", http.StatusOK, "kepler-console"},
		{"asset serves static file", http.MethodGet, "/assets/app.js", http.StatusOK, "console.log('kepler')"},
		{"spa fallback serves index.html", http.MethodGet, "/sessions/123", http.StatusOK, "kepler-console"},
		{"unknown api path returns 404", http.MethodGet, "/api/unknown", http.StatusNotFound, ""},
		{"unknown rpc path returns 404", http.MethodGet, "/kepler.v1.Unknown/Call", http.StatusNotFound, ""},
		{"non-get spa path returns 405", http.MethodPost, "/sessions/123", http.StatusMethodNotAllowed, ""},
		{"healthz stays intact", http.MethodGet, "/healthz", http.StatusOK, `"status":"ok"`},
		{"methodless /mcp stays intact", http.MethodPost, "/mcp", http.StatusAccepted, "mcp-ok"},
		{"methodless connect route stays intact", http.MethodPost, "/kepler.v1.WorkerService/AcquireTask", http.StatusOK, "rpc-ok"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("%s %s: status=%d want=%d body=%q", tc.method, tc.path, rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantSubstr != "" && !strings.Contains(rec.Body.String(), tc.wantSubstr) {
				t.Fatalf("%s %s: body=%q does not contain %q", tc.method, tc.path, rec.Body.String(), tc.wantSubstr)
			}
		})
	}
}

func TestMountConsoleStaticMissingDirIsNoOp(t *testing.T) {
	mux := http.NewServeMux()
	MountConsoleStatic(mux, filepath.Join(t.TempDir(), "does-not-exist"))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 when dist missing, got %d", rec.Code)
	}
}
