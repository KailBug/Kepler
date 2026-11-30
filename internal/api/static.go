package api

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

// MountConsoleStatic serves a Vite/React SPA bundle from distDir for all non-API/MCP/RPC routes.
func MountConsoleStatic(mux *http.ServeMux, distDir string) {
	absRoot, err := filepath.Abs(distDir)
	if err != nil {
		return
	}
	indexPath := filepath.Join(absRoot, "index.html")
	if _, err := os.Stat(indexPath); err != nil {
		return
	}

	fileServer := http.FileServer(http.Dir(absRoot))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if strings.HasPrefix(p, "/api/") || strings.HasPrefix(p, "/mcp") || strings.HasPrefix(p, "/kepler.v1.") || p == "/healthz" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		clean := filepath.Clean(strings.TrimPrefix(p, "/"))
		candidate := filepath.Join(absRoot, clean)
		if candidate != absRoot && !strings.HasPrefix(candidate, absRoot+string(filepath.Separator)) {
			http.NotFound(w, r)
			return
		}
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			fileServer.ServeHTTP(w, r)
			return
		}
		http.ServeFile(w, r, indexPath)
	})
}
