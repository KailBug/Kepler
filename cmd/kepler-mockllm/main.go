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
	"github.com/KailBug/Kepler/internal/telemetry"
)

type cliConfig struct {
	addr            string
	apiKey          string
	models          []string
	scenariosPath   string
	defaultScenario string
	otlpEndpoint    string
	chunkSize       int
	chunkDelay      time.Duration
	fault           mockllm.FaultConfig
}

func loadConfig(args []string) (cliConfig, error) {
	defaultAddr := envOrDefault("KEPLER_MOCKLLM_ADDR", mockllm.DefaultAddr)
	defaultAPIKey := os.Getenv("KEPLER_MOCKLLM_API_KEY")
	defaultModelsRaw := envOrDefault("KEPLER_MOCKLLM_MODELS", strings.Join(mockllm.DefaultModels, ","))
	defaultScenariosPath := strings.TrimSpace(os.Getenv("KEPLER_MOCKLLM_SCENARIOS"))
	defaultScenarioName := strings.TrimSpace(os.Getenv("KEPLER_MOCKLLM_DEFAULT_SCENARIO"))
	defaultOTLP := envOrDefault("KEPLER_MOCKLLM_OTLP_ENDPOINT", os.Getenv("KEPLER_OTLP_ENDPOINT"))
	defaultChunkSize := envInt("KEPLER_MOCKLLM_CHUNK_SIZE", mockllm.DefaultChunkSize)
	defaultChunkDelay := envDuration("KEPLER_MOCKLLM_CHUNK_DELAY", 0)

	defaultSeed := envInt64("KEPLER_MOCKLLM_SEED", mockllm.DefaultFaultSeed)
	defaultDelay := envDuration("KEPLER_MOCKLLM_DELAY", 0)
	defaultDelayJitter := envDuration("KEPLER_MOCKLLM_DELAY_JITTER", 0)
	defaultRate429 := envFloat("KEPLER_MOCKLLM_RATE_429", 0)
	defaultRetryAfter := envOrDefault("KEPLER_MOCKLLM_RETRY_AFTER", mockllm.DefaultRetryAfter)
	defaultRate5xx := envFloat("KEPLER_MOCKLLM_RATE_5XX", 0)
	defaultStatus5xx := envInt("KEPLER_MOCKLLM_STATUS_5XX", mockllm.Default5xxStatus)
	defaultRateDrop := envFloat("KEPLER_MOCKLLM_RATE_DROP_STREAM", 0)
	defaultDropAfter := envInt("KEPLER_MOCKLLM_DROP_AFTER_CHUNKS", mockllm.DefaultDropAfterChunks)
	defaultRateMalformed := envFloat("KEPLER_MOCKLLM_RATE_MALFORMED_JSON", 0)
	defaultRateTruncate := envFloat("KEPLER_MOCKLLM_RATE_TRUNCATE_ARGS", 0)

	fs := flag.NewFlagSet("kepler-mockllm", flag.ContinueOnError)
	var (
		addr            = fs.String("addr", defaultAddr, "HTTP listen address")
		apiKey          = fs.String("api-key", defaultAPIKey, "optional Bearer API key required on /v1/* requests")
		modelsRaw       = fs.String("models", defaultModelsRaw, "comma-separated list of advertised model IDs")
		scenariosPath   = fs.String("scenarios", defaultScenariosPath, "optional YAML/JSON scenario file or directory")
		defaultScenario = fs.String("default-scenario", defaultScenarioName, "optional default scenario name when no header/model matches")
		otlpEndpoint    = fs.String("otlp-endpoint", defaultOTLP, "optional OTLP HTTP endpoint (e.g. http://127.0.0.1:4318)")
		chunkSize       = fs.Int("chunk-size", defaultChunkSize, "number of runes per SSE delta chunk")
		chunkDelay      = fs.Duration("chunk-delay", defaultChunkDelay, "optional delay between SSE chunks (e.g. 10ms)")
		seed            = fs.Int64("seed", defaultSeed, "deterministic PRNG seed for fault injection")
		delay           = fs.Duration("delay", defaultDelay, "fixed latency injected before each completion")
		delayJitter     = fs.Duration("delay-jitter", defaultDelayJitter, "random latency jitter [0, delay-jitter]")
		rate429         = fs.Float64("rate-429", defaultRate429, "probability [0..1] of injecting HTTP 429")
		retryAfter      = fs.String("retry-after", defaultRetryAfter, "Retry-After header value for injected 429 responses")
		rate5xx         = fs.Float64("rate-5xx", defaultRate5xx, "probability [0..1] of injecting HTTP 5xx")
		status5xx       = fs.Int("status-5xx", defaultStatus5xx, "HTTP status code for injected 5xx errors")
		rateDrop        = fs.Float64("rate-drop-stream", defaultRateDrop, "probability [0..1] of dropping SSE stream mid-flight")
		dropAfter       = fs.Int("drop-after-chunks", defaultDropAfter, "number of SSE chunks flushed before dropping stream")
		rateMalformed   = fs.Float64("rate-malformed-json", defaultRateMalformed, "probability [0..1] of emitting malformed JSON")
		rateTruncate    = fs.Float64("rate-truncate-args", defaultRateTruncate, "probability [0..1] of truncating tool_calls arguments")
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
		otlpEndpoint:    strings.TrimSpace(*otlpEndpoint),
		chunkSize:       *chunkSize,
		chunkDelay:      *chunkDelay,
		fault: mockllm.FaultConfig{
			Seed:                 *seed,
			Delay:                *delay,
			DelayJitter:          *delayJitter,
			Rate429:              *rate429,
			RetryAfter:           *retryAfter,
			Rate5xx:              *rate5xx,
			Status5xx:            *status5xx,
			RateDropStream:       *rateDrop,
			DropAfterChunks:      *dropAfter,
			RateMalformedJSON:    *rateMalformed,
			RateTruncateToolArgs: *rateTruncate,
		},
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
	responder = mockllm.NewFaultInjector(responder, cfg.fault)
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

func envInt(key string, fallback int) int {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			return n
		}
	}
	return fallback
}

func envInt64(key string, fallback int64) int64 {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return n
		}
	}
	return fallback
}

func envFloat(key string, fallback float64) float64 {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			return v
		}
	}
	return fallback
}

func envDuration(key string, fallback time.Duration) time.Duration {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d >= 0 {
			return d
		}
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

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	tel := telemetry.NewModule(telemetry.Options{
		ServiceName:  "kepler-mockllm",
		OTLPEndpoint: cfg.otlpEndpoint,
		Logger:       logger,
	})
	if err := tel.Start(ctx); err != nil {
		logger.Error("telemetry init failed", "error", err)
		os.Exit(1)
	}

	srv, err := buildServer(cfg, logger)
	if err != nil {
		logger.Error("kepler-mockllm init failed", "error", err)
		os.Exit(1)
	}

	if err := srv.Start(ctx); err != nil {
		logger.Error("kepler-mockllm startup failed", "error", err)
		os.Exit(1)
	}
	logger.Info("kepler-mockllm ready", "addr", srv.Addr(), "seed", cfg.fault.Seed, "scenarios", cfg.scenariosPath)

	<-ctx.Done()
	logger.Info("shutting down kepler-mockllm...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Stop(shutdownCtx); err != nil {
		logger.Error("kepler-mockllm shutdown error", "error", err)
		os.Exit(1)
	}
	if err := tel.Stop(shutdownCtx); err != nil {
		logger.Warn("telemetry shutdown error", "error", err)
	}
	logger.Info("kepler-mockllm stopped cleanly")
}
