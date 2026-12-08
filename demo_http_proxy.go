//go:build ignore

// demo_http_proxy.go — Local demo upstream server for Kepler MCP Gateway `http_proxy` (demo only)
//
// Purpose:
//   Together with keplerd's KEPLER_PROXY_TARGETS env var, lets you try locally with zero dependencies:
//     1. Gateway-side credential injection (Agent and sandbox never see plaintext secrets)
//     2. HITL manual approval for sensitive tools (require_approval -> approve/reject in Console)
//     3. Automatic response & audit log redaction ([REDACTED]) and Idempotency-Key forwarding
//
// Usage:
//   go run demo_http_proxy.go
//   go run demo_http_proxy.go -addr 127.0.0.1:19090 -secret kepler-demo-secret-9527

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:19090", "listen address for the demo upstream server")
	targetName := flag.String("target", "demo_billing", "logical target name used in KEPLER_PROXY_TARGETS")
	secret := flag.String("secret", "kepler-demo-secret-9527", "expected Bearer token injected by Kepler MCP Gateway")
	flag.Parse()

	expectedAuth := "Bearer " + *secret
	var totalHits atomic.Int64
	var chargeHits atomic.Int64

	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status": "ok",
			"demo":   "kepler-http-proxy-upstream",
		})
	})

	checkAuth := func(w http.ResponseWriter, r *http.Request) bool {
		got := r.Header.Get("Authorization")
		if got != expectedAuth {
			log.Printf("[DENIED] %s %s — missing/invalid Authorization header", r.Method, r.URL.Path)
			writeJSON(w, http.StatusUnauthorized, map[string]any{
				"error": "unauthorized: valid gateway-injected Bearer token required",
			})
			return false
		}
		return true
	}

	mux.HandleFunc("GET /v1/orders", func(w http.ResponseWriter, r *http.Request) {
		if !checkAuth(w, r) {
			return
		}
		hit := totalHits.Add(1)
		idem := r.Header.Get("Idempotency-Key")
		log.Printf("[OK #%d] GET /v1/orders idempotencyKey=%q auth=verified", hit, idem)
		writeJSON(w, http.StatusOK, map[string]any{
			"hitCount":       hit,
			"idempotencyKey": idem,
			// Intentionally echo Authorization to verify that Kepler Gateway redacts plaintext to [REDACTED]
			"receivedAuth": r.Header.Get("Authorization"),
			"orders": []map[string]any{
				{"id": "ord-1001", "item": "Kepler Sandbox Quota", "amount": 99.0, "currency": "CNY", "status": "unpaid"},
				{"id": "ord-1002", "item": "Kepler Runtime Pack", "amount": 199.0, "currency": "CNY", "status": "paid"},
			},
		})
	})

	mux.HandleFunc("POST /v1/charge", func(w http.ResponseWriter, r *http.Request) {
		if !checkAuth(w, r) {
			return
		}
		rawBody, _ := io.ReadAll(io.LimitReader(r.Body, 64*1024))
		var payload map[string]any
		if len(rawBody) > 0 {
			_ = json.Unmarshal(rawBody, &payload)
		}
		hit := totalHits.Add(1)
		charges := chargeHits.Add(1)
		idem := r.Header.Get("Idempotency-Key")
		log.Printf("[CHARGE #%d] POST /v1/charge idempotencyKey=%q body=%s", charges, idem, string(rawBody))
		writeJSON(w, http.StatusOK, map[string]any{
			"charged":        true,
			"chargeCount":    charges,
			"hitCount":       hit,
			"idempotencyKey": idem,
			"receivedAuth":   r.Header.Get("Authorization"),
			"request":        payload,
			"processedAt":    time.Now().Format(time.RFC3339),
		})
	})

	targetsJSON, _ := json.Marshal([]map[string]any{{
		"name":            *targetName,
		"baseUrl":         "http://" + *addr,
		"secret":          *secret,
		"allowedMethods":  []string{"GET", "POST"},
		"requireApproval": true,
	}})

	srv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	fmt.Println("========================================================================")
	fmt.Printf("Kepler http_proxy local demo upstream server started: http://%s\n", *addr)
	fmt.Println("Available endpoints: GET /healthz | GET /v1/orders | POST /v1/charge")
	fmt.Println("------------------------------------------------------------------------")
	fmt.Println("1) Set the environment variable before starting keplerd (PowerShell):")
	fmt.Printf("   $env:KEPLER_PROXY_TARGETS = '%s'\n", string(targetsJSON))
	fmt.Println("   (Bash / Linux):")
	fmt.Printf("   export KEPLER_PROXY_TARGETS='%s'\n", string(targetsJSON))
	fmt.Println("------------------------------------------------------------------------")
	fmt.Println("2) Send a test prompt in Kepler Console (http://127.0.0.1:8080):")
	fmt.Printf("   Please call the http_proxy tool to query /v1/orders on %s and summarize unpaid orders.\n", *targetName)
	fmt.Println("   (Triggers the HITL approval card; after clicking 'Approve & Continue', check output and Gateway & Audit for [REDACTED])")
	fmt.Println("========================================================================")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("demo upstream server error: %v", err)
	}
	log.Println("demo_http_proxy stopped cleanly")
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
