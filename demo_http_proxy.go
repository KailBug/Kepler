//go:build ignore

// demo_http_proxy.go — Kepler MCP Gateway `http_proxy` 本地演示上游服务（纯 Demo 文件）
//
// 用途：
//   配合 keplerd 的 KEPLER_PROXY_TARGETS 环境变量，本地零依赖体验：
//     1. 网关层凭证自动注入（Agent 与沙箱永远接触不到明文密钥）
//     2. 高危工具 HITL 人工审批（require_approval -> 控制台批准/拒绝）
//     3. 返回体与审计日志自动脱敏（[REDACTED]）与幂等键透传（Idempotency-Key）
//
// 运行方式：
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
			// 故意回显 Authorization，用于直观验证 Kepler 网关会将明文替换为 [REDACTED]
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
	fmt.Printf("Kepler http_proxy 本地 Demo 上游服务已启动：http://%s\n", *addr)
	fmt.Println("可用接口：GET /healthz | GET /v1/orders | POST /v1/charge")
	fmt.Println("------------------------------------------------------------------------")
	fmt.Println("1) 启动 keplerd 前设置环境变量（PowerShell）：")
	fmt.Printf("   $env:KEPLER_PROXY_TARGETS = '%s'\n", string(targetsJSON))
	fmt.Println("   （Bash / Linux）：")
	fmt.Printf("   export KEPLER_PROXY_TARGETS='%s'\n", string(targetsJSON))
	fmt.Println("------------------------------------------------------------------------")
	fmt.Println("2) 在 Kepler Console (http://127.0.0.1:8080) 发送测试提示词：")
	fmt.Printf("   请调用 http_proxy 工具查询 %s 的 /v1/orders 订单列表，并汇总未支付订单。\n", *targetName)
	fmt.Println("   （会触发 HITL 审批卡片；点「批准继续」后，可在输出与 Gateway & Audit 看到 [REDACTED] 脱敏效果）")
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
