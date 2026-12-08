# AGENT.md

This file provides project context, command references, and core architectural guardrails for AI coding agents working in the `Kepler` repository. For detailed architectural background and evolution plans, see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

---

## 1. Project Overview & Dual-Repo Boundaries

**Kepler** (`github.com/KailBug/Kepler`) is a production-oriented **Durable Runtime, secure sandbox, and governance foundation for AI Agents**, built as a modular monolith (`keplerd`) in Go (`1.26+`).

- **Dual-repo division of responsibilities**: Paired with the sibling repository `../Kepler-Harness` (TypeScript microkernel execution engine) using the **"Worker leases tasks + Harness runs the loop + Go persists state"** model:
  - **Kepler (this repo, Go)**: Owns control/user-plane APIs, session & event-sourcing persistence (PostgreSQL / Memory), distributed task scheduling via `SKIP LOCKED` + Lease Epoch Fencing, real-time SSE broadcasting, plus the secure sandbox warm pool and MCP Gateway.
  - **Kepler-Harness (TypeScript)**: Runs as stateless Workers pulling `WorkerTask` via Connect-RPC, restoring historical events, and executing the Agent Loop.
- **Protocol Single Source of Truth (SSOT)**: All `.proto` contracts live in `proto/kepler/v1/` in this repo. Go stubs are generated into `gen/go/`, and TypeScript ESM client stubs are generated into `../Kepler-Harness/packages/protocol/src/gen` via `buf.gen.ts.yaml`.
- **Current implementation vs. planned scope**:
  - **Implemented**: Modular lifecycle registry (`internal/module`), Durable Runtime storage contract with `memory`/`postgres` backends (`internal/runtime`), Connect-RPC `WorkerService` & `SessionService`, `@kepler/protocol`-compatible REST + SSE session routes (`internal/api`), sandbox abstraction (`internal/sandbox`).
  - **Planned (do not assume code already exists)**: Docker + gVisor (`runsc`) sandbox implementation and Warm Pool, MCP Gateway, OpenViking context integration, Console frontend (`/web`), OTel/Mock LLM load testing components.

---

## 2. Common Development Commands

### Build & Run Locally

```bash
# Build daemon binary
go build -o bin/keplerd ./cmd/keplerd

# Quick start with zero external dependencies (memory store, listens on 127.0.0.1:8080 by default)
# Bash:
KEPLER_STORE=memory go run ./cmd/keplerd
# PowerShell:
$env:KEPLER_STORE="memory"; go run ./cmd/keplerd
```

### Local Infrastructure (Docker Compose Profiles)

```bash
# Start core persistent dependencies (PostgreSQL 16 + Redis 7)
docker compose -f deploy/compose.yaml --profile core up -d

# Enable observability components on demand (Jaeger OTLP: UI 16686 / gRPC 4317 / HTTP 4318)
docker compose -f deploy/compose.yaml --profile core --profile observability up -d
```

### Testing & Verification

```bash
# Run all unit tests (integration tests requiring external PG are skipped by default)
go test ./...
go test -race ./...

# Run PostgreSQL store contract integration tests (WARNING: executes TRUNCATE CASCADE — never point at a non-test DB!)
# Bash:
KEPLER_TEST_DATABASE_URL="postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable" \
  go test -v ./internal/runtime/postgres
# PowerShell:
$env:KEPLER_TEST_DATABASE_URL="postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable"
go test -v ./internal/runtime/postgres
```

### Protobuf & Connect-RPC Code Generation (Buf v2)

```bash
# Static lint and breaking-change checks
buf lint
buf breaking --against '.git#branch=main'

# Generate Go protobuf and Connect-RPC v2 code (outputs to gen/go/)
buf generate

# Generate cross-repo TypeScript ESM + .d.ts stubs (outputs to ../Kepler-Harness/packages/protocol/src/gen)
buf generate --template buf.gen.ts.yaml
```

---

## 3. Directory Layout & Module Responsibilities

```text
cmd/keplerd/                # Daemon entrypoint: wires Config, module.Registry, runtimeModule, and api.Server
proto/kepler/v1/            # Protobuf contract source (events.proto event model, runtime.proto Worker/Session RPC)
gen/go/kepler/v1/           # Buf-generated Go protobuf and Connect v2 stubs (DO NOT EDIT MANUALLY)
migrations/                 # Initial PostgreSQL schema (001_init.sql, embedded via go:embed and auto-migrated on startup)
deploy/compose.yaml         # Local dev dependency orchestration (core / observability profiles)
internal/
  config/                   # Environment variable configuration loader (KEPLER_HTTP_ADDR / KEPLER_STORE / KEPLER_DATABASE_URL, etc.)
  module/                   # Modular monolith lifecycle manager (ordered StartAll, automatic rollback on failure, reverse StopAll)
  api/                      # HTTP/Connect-RPC transport: /healthz, /api/v1/status, and /api/sessions/* REST+SSE routes
  runtime/                  # Durable Runtime core domain layer:
    store.go                #   Domain models, status enums, sentinel errors, and Store/EventStore interfaces
    worker_service.go       #   Worker-plane Connect-RPC implementation (register, heartbeat, long-poll acquire, renew, append events, finalize)
    session_service.go      #   User-plane Connect-RPC implementation (sessions, send message, HITL approval, stream events)
    proto_conv.go           #   Bidirectional conversion between storage JSONB Event and Protobuf oneof SessionEvent
    broadcaster.go          #   In-process non-blocking per-session notifier (drives real-time SSE & StreamEvents push)
    memory/                 #   In-memory Store implementation (supports WithClock injection for deterministic millisecond unit tests)
    postgres/               #   PostgreSQL Store implementation (pgx/v5 transactions + FOR UPDATE SKIP LOCKED + pg_notify)
    storetest/              #   Shared cross-backend behavioral contract test suite (storetest.Run)
  sandbox/                  # Secure sandbox Provider interface (Acquire / Exec / SyncWorkspace / Release)
```

### Environment Variables Quick Reference (`internal/config/config.go`)

| Variable | Default | Description |
| --- | --- | --- |
| `KEPLER_HTTP_ADDR` | `127.0.0.1:8080` | Shared listen address for HTTP / Connect-RPC / SSE |
| `KEPLER_STORE` | `postgres` | Storage backend: `postgres` or `memory` |
| `KEPLER_DATABASE_URL` | `postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable` | PostgreSQL connection string (runs idempotent `Migrate` automatically on startup) |
| `KEPLER_SANDBOX_RUNTIME` | `runc` | Sandbox container runtime identifier (e.g. `runc` / `runsc`) |
| `KEPLER_LOG_LEVEL` | `info` | Log level |
| `KEPLER_TEST_DATABASE_URL` | _(empty)_ | Test-only; enables `internal/runtime/postgres` integration tests when set |

---

## 4. Core Architectural Invariants & Guardrails (Must Read)

### 4.1 Never Hand-Edit Generated Code & Follow Connect-RPC v2 Signatures

1. **Never manually edit `gen/go/**`**: Any field or RPC change must first update `proto/kepler/v1/*.proto` and run `buf generate`.
2. **Use `connectrpc.com/connect/v2` (not v1)**:
   - This project uses **Connect v2** (`connectrpc.com/connect/v2` + `connecthttp`) and **does not** use v1 generic wrappers (`connect.Request[T]` / `connect.Response[T]`).
   - Handler methods directly accept and return raw Protobuf pointers:
     `func(ctx context.Context, req *keplerv1.FooRequest) (*keplerv1.FooResponse, error)`.
   - Services register onto `*connect.Server` via `keplerv1connect.Register*ServiceHandler(srv.Connect(), impl)`, and `api.Server` mounts them once at startup via `connecthttp.Mount(mux, connectServer)`.
   - **Module startup ordering constraint**: Business modules that register routes onto `srv.Connect()` or `srv.Mux()` (such as `runtimeModule`) must be registered in `module.Registry` before `api.Server`, so all routes are mounted before `api.Server.Start()` calls `MountConnect()`.

### 4.2 Durable Runtime State Machine & Fencing Rules

1. **Append-only event log & strictly monotonic `seq`**:
   - The `events` table is an immutable append-only log guarded by a unique constraint on `(session_id, seq)`.
   - Every write must lock the session row within the same transaction and increment `sessions.last_seq`; if a non-zero `ev.Seq` is supplied and does not match the expected sequence, it must return `runtime.ErrSeqConflict`.
2. **Lease & Epoch Fencing (prevent split-brain / zombie Workers)**:
   - `AcquireTask` claims `pending` or expired-lease (`status = 'leased' AND lease_expires_at_ms <= now`) tasks via `FOR UPDATE SKIP LOCKED`, monotonically increments `lease_epoch`, and issues a new `lease_id`.
   - All Worker write operations (`AppendEvents`, `RenewLease`, `CompleteTask`, `SuspendTask`, `FailTask`) **must strictly validate** that the active task has `status == leased` and matching `lease_id` and `lease_epoch` (`AppendEvents` must also verify the lease is not expired). Any mismatch must return `runtime.ErrStaleEpoch` (mapped to Connect `CodeFailedPrecondition` / HTTP `409 Conflict`), never allowing stale zombie Workers to corrupt state.
3. **Dual-backend semantic parity & contract tests**:
   - Whenever modifying or extending `runtime.Store`, you **must update both** `internal/runtime/memory` and `internal/runtime/postgres` and add contract test cases in `internal/runtime/storetest/suite.go`.
   - When testing lease expiration and failover, use `WithClock` + `advance(duration)` to advance virtual time. **Never use `time.Sleep` in unit tests to wait for real lease expiration.**
4. **Subscribe-before-query pattern for streaming (prevent missed events)**:
   - In both REST SSE (`GET /api/sessions/{id}/events`) and Connect `StreamEvents`, `broadcaster.Subscribe(sessionID)` must be called **before** the initial `Store` snapshot/incremental query so events committed between the snapshot read and entering the stream loop are never lost, while preserving `since` / `Last-Event-ID` / `since_seq` resume support.

### 4.3 Dual-Transport Protocol Parity (Connect-RPC & REST/SSE)

The user plane exposes both Connect-RPC (`SessionService`) and `@kepler/protocol`-aligned HTTP/SSE routes (`internal/api/sessions.go`). When adding or modifying a `SessionEvent` variant, **all three locations must be updated together**:

1. `proto/kepler/v1/events.proto` (update `SessionEvent.payload` `oneof` and re-run `buf generate`).
2. `internal/runtime/proto_conv.go` (update `EventToProto` and `EventFromProto`; note storage `ev.Type` uses kebab-case such as `"user"`, `"assistant"`, `"tool-result"`, `"approval-requested"`, `"approval-resolved"`, `"turn-ended"`, and JSONB fields use camelCase).
3. `internal/api/sessions.go` (ensure `toWireEvent` flattened JSON output remains aligned with frontend `@kepler/protocol`).

---

## 5. Code Style & Commit Conventions

- **Keep dependencies minimal**: Prefer the Go standard library (Go 1.22+ `http.ServeMux` method+path patterns such as `"POST /api/sessions/{id}/messages"` and `r.PathValue`, `log/slog` for logging, `embed` for SQL migrations).
- **Unified error mapping**: Domain layers return sentinel errors from `internal/runtime/store.go` checked with `errors.Is`; transport layers map them uniformly via `mapStoreError` (Connect-RPC) and `writeStoreError` (HTTP REST) rather than hardcoding HTTP/RPC status codes in business logic.
- **Git commit convention**: Follow Conventional Commits `<type>(<scope>): <summary>` (e.g., `feat(runtime): ...`, `fix(api): ...`, `test(runtime): ...`, `build(deps): ...`). Ensure `go test ./...` passes before committing.
