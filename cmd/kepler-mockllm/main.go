package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/KailBug/Kepler/internal/mockllm"
)

type cliConfig struct {
	addr            string
	apiKey          string
	models          []string
	scenariosPath   string
	defaultScenario string
	chunkSize       int
	chunkDelay      time.Duration
}

func loadConfig(args []string) (cliConfig, error) {
	defaultAddr := envOrDefault("KEPLER_MOCKLLM_ADDR", mockllm.DefaultAddr)
	defaultAPIKey := os.Getenv("KEPLER_MOCKLLM_API_KEY")
	defaultModelsRaw := envOrDefault("KEPLER_MOCKLLM_MODELS", strings.Join(mockllm.DefaultModels, ","))
	defaultScenariosPath := strings.TrimSpace(os.Getenv("KEPLER_MOCKLLM_SCENARIOS"))
	defaultScenarioName := strings.TrimSpace(os.Getenv("KEPLER_MOCKLLM_DEFAULT_SCENARIO"))
	defaultChunkSize := mockllm.DefaultChunkSize
	if raw := strings.TrimSpace(os.Getenv("KEPLER_MOCKLLM_CHUNK_SIZE")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			defaultChunkSize = n
		}
	}
	var defaultChunkDelay time.Duration
	if raw := strings.TrimSpace(os.Getenv("KEPLER_MOCKLLM_CHUNK_DELAY")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d >= 0 {
			defaultChunkDelay = d
		}
	}

	fs := flag.NewFlagSet("kepler-mockllm", flag.ContinueOnError)
	var (
		addr            = fs.String("addr", defaultAddr, "HTTP listen address")
		apiKey          = fs.String("api-key", defaultAPIKey, "optional Bearer API key required on /v1/* requests")
		modelsRaw       = fs.String("models", defaultModelsRaw, "comma-separated list of advertised model IDs")
		scenariosPath   = fs.String("scenarios", defaultScenariosPath, "optional YAML/JSON scenario file or directory")
		defaultScenario = fs.String("default-scenario", defaultScenarioName, "optional default scenario name when no header/model matches")
		chunkSize       = fs.Int("chunk-size", defaultChunkSize, "number of runes per SSE delta chunk")
		chunkDelay      = fs.Duration("chunk-delay", defaultChunkDelay, "optional delay between SSE chunks (e.g. 10ms)")
	)
	if err := fs.Parse(args); err != nil {
		return cliConfig{}, err
	}

	var models []string
	for _, part := range strings.Split(*modelsRaw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			models = append(models, trimmed)
		}
	}
	return cliConfig{
		addr:            *addr,
		apiKey:          *apiKey,
		models:          models,
		scenariosPath:   strings.TrimSpace(*scenariosPath),
		defaultScenario: strings.TrimSpace(*defaultScenario),
		chunkSize:       *chunkSize,
		chunkDelay:      *chunkDelay,
	}, nil
}

func buildServer(cfg cliConfig, logger *slog.Logger) (*mockllm.Server, error) {
	var responder mockllm.Responder = mockllm.EchoResponder{
		ChunkSize:  cfg.chunkSize,
		ChunkDelay: cfg.chunkDelay,
	}
	if cfg.scenariosPath != "" {
		scenarios, err := mockllm.LoadScenariosFromPath(cfg.scenariosPath)
		if err != nil {
			return nil, err
		}
		eng, err := mockllm.NewScenarioEngine(mockllm.ScenarioEngineOptions{
			Scenarios:       scenarios,
			DefaultScenario: cfg.defaultScenario,
			Fallback:        responder,
		})
		if err != nil {
			return nil, err
		}
		responder = eng
	}
	return mockllm.NewServer(mockllm.Options{
		Addr:              cfg.addr,
		APIKey:            cfg.apiKey,
		Models:            cfg.models,
		Responder:         responder,
		DefaultChunkSize:  cfg.chunkSize,
		DefaultChunkDelay: cfg.chunkDelay,
		Logger:            logger,
	}), nil
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg, err := loadConfig(os.Args[1:])
	if err != nil {
		logger.Error("invalid flags", "error", err)
		os.Exit(2)
	}

	srv, err := buildServer(cfg, logger)
	if err != nil {
		logger.Error("kepler-mockllm init failed", "error", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := srv.Start(ctx); err != nil {
		logger.Error("kepler-mockllm startup failed", "error", err)
		os.Exit(1)
	}

	<-ctx.Done()
	logger.Info("shutting down kepler-mockllm...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Stop(shutdownCtx); err != nil {
		logger.Error("kepler-mockllm shutdown error", "error", err)
		os.Exit(1)
	}
	logger.Info("kepler-mockllm stopped cleanly")
}
