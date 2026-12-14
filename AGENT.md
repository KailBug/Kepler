# AGENT.md

This file provides project context, command references, and core architectural guardrails for AI coding agents working in the `Kepler` repository. For detailed architectural boundaries, ADRs, and milestone plans, see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) and [docs/ROADMAP.md](docs/ROADMAP.md).

---

## 1. Project Positioning & Repository Boundaries

**Kepler** (`github.com/KailBug/Kepler`) is **the Side-Effect Ledger & Transactional Action Plane for AI Coding Agents**, built as a Go (`1.26+`) modular monolith (`keplerd`).

> *Kepler is the Git Staging Area & Exactly-Once Transaction Layer for external side effects.*

- **Harness-Agnostic Target Ecosystem**: Kepler sits **beneath and beside** mainstream AI coding agents (**Claude Code, Codex, DeepSeek Harness (DSH), MiniMax Code, and OpenClaw**) without requiring them to rewrite their agent loops. The primary integration surface is standard **MCP Streamable HTTP (`/mcp`)** and **Credential Proxy (`credproxy`)**.
- **External Side-Effect Boundary**: Kepler governs actions that mutate state outside the local workspace/sandbox and cannot be undone by `git reset` or `LayerFS rewind` (`git push`, PR creation/merge, remote DB writes, cloud/K8s mutations, Slack/email notifications, paid API calls, IAM/secret changes). Read-only external queries pass through without staging friction.
- **Role of `examples/reference-worker` (Reference Worker & Chaos Fixture Only)**: Migrated from the former companion TypeScript repository `Kepler-Harness` in `v0.3.0`, `examples/reference-worker` is strictly a **reference worker & chaos-testing fixture** used to validate Connect-RPC task leasing and drive 50–60 session `SIGKILL` chaos suites. It is **not** a competing coding agent or required runtime (do not expand it into a competing coding agent).
- **Role of `internal/sandbox` Warm Pool**: The built-in gVisor (`runsc`) / `runc` Warm Pool is an **Untrusted MCP / Tool Execution Sandbox Pool** (specifically isolating untrusted third-party/community `stdio` MCP servers and `python_exec`), not a general-purpose cloud code sandbox.
- **Protocol Single Source of Truth (SSOT)**: All `.proto` contracts live in `proto/kepler/v1/`. Go stubs are generated into `gen/go/kepler/v1/`, and TypeScript ESM client stubs for the reference worker are generated into `examples/reference-worker/packages/protocol/src/gen` via `buf.gen.ts.yaml`.

### Implemented (`v0.1.0` + `v0.2.0`) vs. Planned (`v0.3.0+`)

Keep this boundary strict in code, docs, and tests:

- **Implemented (`v0.1.0` + `v0.2.0`)**:
  - Modular monolith lifecycle registry (`internal/module`), env config (`internal/config`), HTTP/Connect-RPC/SSE/SPA transport (`internal/api`).
  - Durable Runtime (`internal/runtime`): Event Sourcing with `memory` and `postgres` backends + shared contract suite (`storetest`), `FOR UPDATE SKIP LOCKED`, `lease_epoch` fencing, retries & DLQ, cross-process `Cancel`, PG `LISTEN/NOTIFY` multi-instance event bus (`P50 = 8.35ms / P99 = 11.04ms`).
  - Zero-Secret Action Boundary (`internal/gateway`, `internal/controlplane`): MCP Streamable HTTP (`/mcp`), upstream Streamable HTTP & local/sandboxed `stdio` MCP aggregation, `tool_idempotency` lock + TTL reaper, `credproxy` (`http_proxy` MCP tool with BaseURL binding, SSRF/IMDS/redirect/path-traversal blocks, and `[REDACTED]` scrubbing), declarative YAML policy (`allow / require_approval / deny`), constant-time token auth & `tenant × agent_id × tool` RBAC, PostgreSQL audit logs (`migrations/001..006`).
  - Untrusted MCP Sandbox Pool & Workspace (`internal/sandbox`, `internal/workspace`): `SandboxProvider`, Docker/gVisor `runsc`/`runc`, multi-`Spec` Warm Pool (gVisor P50 `1151.8ms -> 109.6ms`, 10.5x speedup; `runc` 9.3x), orphan Reaper, Session Workspace lifecycle & symlink-safe `SyncWorkspace`.
  - Verification, Telemetry & Console: `cmd/kepler-mockllm` (`internal/mockllm`), `cmd/keplerctl`, `internal/chaos` 7-invariant verifier (210/210 sessions, 420/420 side effects, 0 duplicates/missing), 36-vector red-team suite (`test/security/`), W3C `traceparent` / OTLP (`internal/telemetry`), and React/Vite Console UI (`web/`).
- **Planned (`v0.3.0+` — do NOT assume code already exists)**:
  - **Stage 2 (`v0.3.0`)**:
    - [x] **Step 1 (Implemented)**: Pure-Go embedded SQLite local-first store (`internal/sqlitedb`, `internal/runtime/sqlite`, `internal/gateway/sqlite.go`, `internal/workspace/sqlite_store.go`, `migrations/sqlite_*.sql`) passing `storetest` and workspace contract suites; default single-binary startup (`KEPLER_STORE=sqlite`, `KEPLER_SQLITE_PATH=~/.kepler/kepler.db`) with auto-`postgres` when `KEPLER_DATABASE_URL` is set.
    - [x] **Step 2 (Implemented)**: Full **Side-Effect Ledger** (`staged -> approved -> executing -> committed / dropped / compensated`) on `tool_idempotency` across `memory` / `sqlite` / `postgres` (`migrations/007_side_effect_ledger.sql`, `migrations/sqlite_004_side_effect_ledger.sql`), MCP annotation (`readOnlyHint`/`destructiveHint`/`openWorldHint`) + HTTP method/domain read-only passthrough vs. conservative write staging classifier (`internal/gateway/classifier.go`, `controlplane.SideEffectPolicy`, `EffectStage`), and `/api/v1/ledger/*` REST API (`internal/gateway/ledger_http.go`).
    - [x] **Step 3 (Implemented)**: `keplerctl review` CLI & interactive TUI (`cmd/keplerctl/review.go`: `list | show | approve | execute | drop | compensate | -i`), batch ledger endpoint (`POST /api/v1/ledger/batch`), and Kepler Console UI `Review` ("Morning Commit") tab (`web/src/ReviewView.tsx`).
    - [x] **Step 4 (Implemented)**: Migrated `Kepler-Harness` into `examples/reference-worker` (`buf.gen.ts.yaml`, `internal/chaos` auto-discovery, E2E scripts, and docs updated).
  - **Stage 3 (`v0.4.0`)**: `kepler connect <claude-code | codex | dsh | minimax-code | openclaw>` onboarding CLI; transparent OS-level `HTTPS_PROXY` credential/egress interception; `dsh-kepler` plugin; optional external `SandboxProvider` adapters (e.g., OpenSandbox).
  - **Stage 4 (`v0.5.0+`)**: 24/7 Autonomous Dev Stack Combo Demo (`LoopX + LayerFS + Claude Code / DSH + Kepler`), multi-channel async HITL notifications (Slack / Lark / Webhook), replayable incident audit exports.

---

## 2. Common Development & Verification Commands

### Build & Run Locally

```bash
# Build core binaries
go build -o bin/keplerd ./cmd/keplerd
go build -o bin/keplerctl ./cmd/keplerctl
go build -o bin/kepler-mockllm ./cmd/kepler-mockllm

# Build Console UI static bundle (served by keplerd from web/dist)
npm --prefix web install
npm --prefix web run build

# Quick start with zero external dependencies (memory store, listens on 127.0.0.1:8080)
# Bash:
KEPLER_STORE=memory go run ./cmd/keplerd
# PowerShell:
$env:KEPLER_STORE="memory"; go run ./cmd/keplerd
```

### Local Infrastructure (Docker Compose Profiles)

```bash
# Start PostgreSQL 16 (core) and Jaeger OTLP (UI 16686 / HTTP 4318)
docker compose -f deploy/compose.yaml --profile core --profile observability up -d

# Optional containerized Mock LLM (:8090)
docker compose -f deploy/compose.yaml --profile mockllm up -d
```

### Testing & Verification

```bash
# 1. Static analysis & full race-detector unit suite (PG integration tests skipped unless env var set)
go vet ./...
go test -race -count=1 ./...

# 2. PostgreSQL 16 integration + dual-keplerd multi-instance E2E
# WARNING: integration tests execute TRUNCATE CASCADE — never point at a non-test DB!
# Bash:
KEPLER_TEST_DATABASE_URL="postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable" \
go test -race -p 1 -count=1 ./internal/runtime/postgres ./internal/gateway ./internal/workspace ./cmd/keplerd \
  -run "TestPostgres|TestMultiInstance"
# PowerShell:
$env:KEPLER_TEST_DATABASE_URL="postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable"
go test -race -p 1 -count=1 ./internal/runtime/postgres ./internal/gateway ./internal/workspace ./cmd/keplerd -run "TestPostgres|TestMultiInstance"

# 3. 36-vector red-team security regression suite (Gateway + runc + gVisor runsc)
KEPLER_SECURITY_DOCKER_CMD=docker KEPLER_SECURITY_RUNTIMES=runc,runsc \
go test -v -count=1 -timeout=5m ./test/security
```

### Protobuf & Connect-RPC Code Generation (Buf v2)

```bash
# Static lint and breaking-change checks
buf lint
buf breaking --against '.git#branch=main'

# Generate Go protobuf and Connect-RPC v2 code (outputs to gen/go/)
buf generate

# Generate cross-repo TypeScript ESM + .d.ts stubs for the reference worker
buf generate --template buf.gen.ts.yaml
```

---

## 3. Directory Layout & Module Responsibilities

```text
cmd/
  keplerd/                  # Main daemon entrypoint, wiring, and dual-instance PG E2E tests
  keplerctl/                # Operator & chaos CLI (status | sessions | chaos run)
  kepler-mockllm/           # Deterministic OpenAI-compatible Mock LLM with seeded fault injection
proto/kepler/v1/            # Protobuf contract SSOT (events.proto, runtime.proto)
gen/go/kepler/v1/           # Buf-generated Go protobuf and Connect v2 stubs (DO NOT EDIT MANUALLY)
migrations/                 # Embedded idempotent PostgreSQL migrations (001..006 + advisory-locked applier)
deploy/                     # Compose profiles, mockllm scenarios, Dockerfile.mockllm, policy.example.yaml
test/security/              # 36-vector automated red-team security regression suite (Gateway + runc + runsc)
web/                        # Kepler Control Plane Console frontend (React + Vite + TypeScript)
examples/
  reference-worker/         # Reference Connect-RPC worker & chaos-testing fixture (former Kepler-Harness)
docs/                       # ARCHITECTURE.md, ROADMAP.md, reports/{warm-pool,security,chaos}.md
internal/
  api/                      # HTTP/Connect-RPC transport, /api/sessions/* REST+SSE, static Console SPA
  chaos/                    # 50+ session chaos orchestrator, seeded fault injector, 7-invariant verifier
  config/                   # Environment variable configuration loader & defaults
  controlplane/             # Declarative YAML policy engine, upstream MCP registry, principal/RBAC auth
  gateway/                  # MCP Streamable HTTP (/mcp), HTTP/stdio upstream proxy, tool_idempotency, credproxy, python_exec, audit
  mockllm/                  # OpenAI SSE/JSON server, YAML scenario engine, fault injector, metrics
  module/                   # Modular monolith lifecycle manager (ordered StartAll, rollback, reverse StopAll)
  runtime/                  # Durable Runtime core domain layer:
    store.go                #   Domain models, status enums, sentinel errors, Store/EventStore interfaces
    worker_service.go       #   Worker-plane Connect-RPC (register, heartbeat, acquire, renew, append, finalize)
    session_service.go      #   User-plane Connect-RPC (sessions, send message, HITL approval, stream events)
    proto_conv.go           #   Bidirectional conversion between JSONB Event and Protobuf oneof SessionEvent
    broadcaster.go          #   In-process + PG LISTEN/NOTIFY event notifier driving real-time SSE & StreamEvents
    memory/                 #   In-memory Store (supports WithClock injection for deterministic millisecond tests)
    postgres/               #   PostgreSQL Store (pgx/v5 transactions + FOR UPDATE SKIP LOCKED + pg_notify)
    sqlite/                 #   Embedded SQLite Store (pure-Go modernc.org/sqlite, WAL, ACID transactions)
    storetest/              #   Shared cross-backend behavioral contract test suite (storetest.Run)
  sqlitedb/                 # Shared embedded SQLite opener (WAL/FK/busy_timeout PRAGMAs, unique constraint helper)
  sandbox/                  # SandboxProvider, Docker/gVisor provider, Warm Pool, Reaper, benchmarks
  telemetry/                # OpenTelemetry TracerProvider & MeterProvider + W3C traceparent propagation
  workspace/                # Session workspace state machine (memory / postgres) & symlink-safe SyncWorkspace
```

### Environment Variables Quick Reference (`internal/config/config.go`)

| Variable | Default (`config.go`) | Description |
| :--- | :--- | :--- |
| `KEPLER_INSTANCE_ID` | Hostname / `keplerd-default` | Unique `keplerd` instance ID (isolates sandbox orphan Reaper sweeps) |
| `KEPLER_HTTP_ADDR` | `127.0.0.1:8080` | Shared listen address for HTTP / Connect-RPC / MCP / Console |
| `KEPLER_STORE` | `sqlite` (or `postgres` when `KEPLER_DATABASE_URL` is set) | Storage backend: `sqlite`, `postgres`, or `memory` |
| `KEPLER_SQLITE_PATH` | `~/.kepler/kepler.db` | Embedded SQLite database file path (or `:memory:`) when `KEPLER_STORE=sqlite` |
| `KEPLER_NOTIFIER` | `local` | Cross-instance SSE notifier: `local` or `pg` (`LISTEN/NOTIFY`) |
| `KEPLER_DATABASE_URL` | `postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable` | PostgreSQL connection string (runs advisory-locked `Migrate` on startup) |
| `KEPLER_LEASE_TTL` | `30s` | Worker task lease timeout |
| `KEPLER_IDEMPOTENCY_TTL` | `2m` (`0` -> `2m`) | Gateway `in_progress` tool idempotency lock TTL |
| `KEPLER_DOCKER_CMD` | `docker` | Docker CLI prefix (set `wsl -e docker` on Windows with WSL2 Docker) |
| `KEPLER_SANDBOX_RUNTIME` | `runc` | OCI container runtime (`runsc` gVisor recommended) |
| `KEPLER_SANDBOX_IMAGE` | `python:3.12-alpine` | Sandbox container image for `python_exec` |
| `KEPLER_SANDBOX_POOL_ENABLED` | `false` | Enable Warm Pool pre-warmed container reuse |
| `KEPLER_SANDBOX_POOL_MIN_IDLE` | `2` | Minimum pre-warmed idle containers per `Spec` bucket |
| `KEPLER_SANDBOX_POOL_MAX_TOTAL` | `8` | Global Warm Pool container cap |
| `KEPLER_WORKSPACE_DIR` | `<os.TempDir>/kepler-workspaces` | Root directory for session-scoped workspaces |
| `KEPLER_POLICY_FILE` | *(empty)* | Path to YAML/JSON tool governance policy, upstreams & RBAC rules |
| `KEPLER_PROXY_TARGETS` | *(empty)* | JSON array of `gateway.CredentialBinding` targets for `credproxy` |
| `KEPLER_OTLP_ENDPOINT` | *(empty)* | OTLP HTTP endpoint for traces (and `KEPLER_OTLP_METRICS_ENDPOINT` for metrics) |
| `KEPLER_JAEGER_UI_URL` | `http://127.0.0.1:16686` | Base URL for Console trace deep links |
| `KEPLER_WEB_DIST` | `web/dist` | Static Console UI directory |
| `KEPLER_LOG_LEVEL` | `info` | Log level |
| `KEPLER_TEST_DATABASE_URL` | *(empty)* | Test-only; enables PostgreSQL integration & multi-instance E2E tests |

---

## 4. Core Architectural Invariants & Guardrails (Must Read)

### 4.1 Never Hand-Edit Generated Code & Follow Connect-RPC v2 Signatures

1. **Never manually edit `gen/go/**`**: Any field or RPC change must first update `proto/kepler/v1/*.proto` and run `buf generate`.
2. **Use `connectrpc.com/connect/v2` (not v1)**:
   - This project uses **Connect v2** (`connectrpc.com/connect/v2` + `connecthttp`) and **does not** use v1 generic wrappers (`connect.Request[T]` / `connect.Response[T]`).
   - Handler methods directly accept and return raw Protobuf pointers:
     `func(ctx context.Context, req *keplerv1.FooRequest) (*keplerv1.FooResponse, error)`.
   - Services register onto `*connect.Server` via `keplerv1connect.Register*ServiceHandler(srv.Connect(), impl)`, and `api.Server` mounts them once at startup via `connecthttp.Mount(mux, connectServer)`.
   - **Module startup ordering constraint**: Business modules that register routes onto `srv.Connect()` or `srv.Mux()` (such as `runtimeModule` and `gateway`) must be registered in `module.Registry` before `api.Server`, so all routes are mounted before `api.Server.Start()` calls `MountConnect()`.

### 4.2 Durable Runtime State Machine & Fencing Rules

1. **Append-only event log & strictly monotonic `seq`**:
   - The `events` table is an immutable append-only log guarded by a unique constraint on `(session_id, seq)`.
   - Every write must lock the session row within the same transaction and increment `sessions.last_seq`; if a non-zero `ev.Seq` is supplied and does not match the expected sequence, it must return `runtime.ErrSeqConflict`.
2. **Lease & Epoch Fencing (prevent split-brain / zombie Workers)**:
   - `AcquireTask` claims `pending` or expired-lease (`status = 'leased' AND lease_expires_at_ms <= now`) tasks via `FOR UPDATE SKIP LOCKED`, monotonically increments `lease_epoch`, and issues a new `lease_id`.
   - All Worker write operations (`AppendEvents`, `RenewLease`, `CompleteTask`, `SuspendTask`, `FailTask`) **must strictly validate** that the active task has `status == leased` and matching `lease_id` and `lease_epoch` (`AppendEvents` must also verify the lease is not expired). Any mismatch must return `runtime.ErrStaleEpoch` (mapped to Connect `CodeFailedPrecondition` / HTTP `409 Conflict`), never allowing stale zombie Workers to corrupt state.
3. **Multi-backend semantic parity & contract tests**:
   - Whenever modifying or extending `runtime.Store`, you **must update every implemented backend** (`internal/runtime/memory`, `internal/runtime/postgres`, and future `sqlite` in `v0.3.0`) and add contract test cases in `internal/runtime/storetest/suite.go`.
   - When testing lease expiration and failover, use `WithClock` + `advance(duration)` to advance virtual time. **Never use `time.Sleep` in unit tests to wait for real lease expiration.**
4. **Subscribe-before-query pattern for streaming (prevent missed events)**:
   - In both REST SSE (`GET /api/sessions/{id}/events`) and Connect `StreamEvents`, `broadcaster.Subscribe(sessionID)` must be called **before** the initial `Store` snapshot/incremental query so events committed between the snapshot read and entering the stream loop are never lost, while preserving `since` / `Last-Event-ID` / `since_seq` resume support.

### 4.3 Dual-Transport Protocol Parity (Connect-RPC & REST/SSE)

The user plane exposes both Connect-RPC (`SessionService`) and `@kepler/protocol`-aligned HTTP/SSE routes (`internal/api/sessions.go`). When adding or modifying a `SessionEvent` variant, **all three locations must be updated together**:

1. `proto/kepler/v1/events.proto` (update `SessionEvent.payload` `oneof` and re-run `buf generate`).
2. `internal/runtime/proto_conv.go` (update `EventToProto` and `EventFromProto`; note storage `ev.Type` uses kebab-case such as `"user"`, `"assistant"`, `"tool-result"`, `"approval-requested"`, `"approval-resolved"`, `"turn-ended"`, and JSONB fields use camelCase).
3. `internal/api/sessions.go` (ensure `toWireEvent` flattened JSON output remains aligned with frontend `@kepler/protocol`).

### 4.4 Zero-Secret Action Boundary & Sandbox Security Guardrails

1. **Zero plaintext secret leakage**: Every credential bound in `credproxy` or upstream MCP configs must be registered with `gw.AddSecret` so tool outputs, errors, and `tool_audit_logs` are deterministically scrubbed to `[REDACTED]`.
2. **Preserve dual-stage SSRF/IMDS & redirect defenses**: Changes to `internal/gateway/tool_credproxy.go` or `internal/sandbox/` must preserve registration-time + `DialContext` post-DNS IP/IMDS checks, `30x` open-redirect blocking, path-traversal checks (`..` / `%2e%2e`), symlink-safe `SyncWorkspace`, and container isolation flags. Always run `go test -v -count=1 ./test/security` (36 vectors) when modifying gateway or sandbox security boundaries.
3. **Never weaken idempotency fencing**: Gateway side-effect execution must preserve `tool_idempotency` crash-safe locking and TTL takeover semantics so duplicate external writes cannot slip through across retries or crashes.

### 4.5 Strategic Scope & `v0.3.0+` Evolution Guardrails

1. **Respect orthogonal stack boundaries**: Do not build workflow/goal orchestration (LoopX/Temporal), context/RAG databases (OpenViking/PageIndex), local filesystem CoW rollback (LayerFS), general-purpose cloud sandboxes (OpenSandbox/E2B/Modal), or eval platforms (Langfuse) inside Kepler.
2. **Keep `Kepler-Harness` strictly a reference/fixture**: Do not add competing coding-agent features or IDE UX into `Kepler-Harness`. Prioritize standard MCP (`/mcp`), `credproxy`, and `kepler connect` integration surfaces for external coding agents.
3. **Local-First & Side-Effect Ledger (`v0.3.0` design rules)**:
   - Any embedded SQLite backend must pass `internal/runtime/storetest` and maintain transactional parity with PostgreSQL 16 without regressing PG HA semantics.
   - Side-Effect Ledger state transitions (`staged -> approved -> executing -> committed / dropped / compensated`) must default conservative on external writes while keeping read-only external queries frictionless.

---

## 5. Code Style & Commit Conventions

- **Keep dependencies minimal**: Prefer the Go standard library (Go 1.22+ `http.ServeMux` method+path patterns such as `"POST /api/sessions/{id}/messages"` and `r.PathValue`, `log/slog` for logging, `embed` for SQL migrations).
- **Unified error mapping**: Domain layers return sentinel errors from `internal/runtime/store.go` checked with `errors.Is`; transport layers map them uniformly via `mapStoreError` (Connect-RPC) and `writeStoreError` (HTTP REST) rather than hardcoding HTTP/RPC status codes in business logic.
- **Git commit convention**: Follow Conventional Commits `<type>(<scope>): <summary>` (e.g., `feat(runtime): ...`, `fix(api): ...`, `docs(architecture): ...`, `test(runtime): ...`). Ensure `go test ./...` passes before committing.
