package main

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadConfigAndServerLifecycle(t *testing.T) {
	scenariosDir := filepath.Join("..", "..", "deploy", "mockllm")
	cfg, err := loadConfig([]string{
		"-addr", "127.0.0.1:0",
		"-models", "mock-a,mock-b",
		"-scenarios", scenariosDir,
		"-chunk-size", "4",
	})
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if len(cfg.models) != 2 || cfg.models[0] != "mock-a" || cfg.chunkSize != 4 || cfg.scenariosPath != scenariosDir {
		t.Fatalf("unexpected config: %+v", cfg)
	}

	srv, err := buildServer(cfg, nil)
	if err != nil {
		t.Fatalf("buildServer: %v", err)
	}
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
	if len(payload.Data) < 5 || payload.Data[0].ID != "mock-a" {
		t.Fatalf("expected custom + scenario models on /v1/models, got: %+v", payload)
	}

	scResp, err := http.Get("http://" + srv.Addr() + "/v1/scenarios")
	if err != nil || scResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/scenarios: resp=%v err=%v", scResp, err)
	}
	var scPayload struct {
		Scenarios []struct {
			Name string `json:"name"`
		} `json:"scenarios"`
	}
	if err := json.NewDecoder(scResp.Body).Decode(&scPayload); err != nil {
		t.Fatalf("decode /v1/scenarios: %v", err)
	}
	scResp.Body.Close()
	if len(scPayload.Scenarios) < 3 {
		t.Fatalf("expected >= 3 scenarios from deploy/mockllm, got %+v", scPayload)
	}
}
