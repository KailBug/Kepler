package main

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

func TestLoadConfigAndServerLifecycle(t *testing.T) {
	cfg, err := loadConfig([]string{"-addr", "127.0.0.1:0", "-models", "mock-a,mock-b", "-chunk-size", "4"})
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if len(cfg.models) != 2 || cfg.models[0] != "mock-a" || cfg.chunkSize != 4 {
		t.Fatalf("unexpected config: %+v", cfg)
	}

	srv := buildServer(cfg, nil)
	ctx := context.Background()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Stop(stopCtx)
	})

	resp, err := http.Get("http://" + srv.Addr() + "/v1/models")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/models: resp=%v err=%v", resp, err)
	}
	var payload struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatalf("decode /v1/models: %v", err)
	}
	resp.Body.Close()
	if len(payload.Data) != 2 || payload.Data[0].ID != "mock-a" {
		t.Fatalf("unexpected /v1/models payload: %+v", payload)
	}
}
