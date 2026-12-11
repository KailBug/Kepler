# Kepler

**Durable Action & Sandbox Runtime for AI Agents** (Go core `Kepler` + TypeScript reference kernel `Kepler-Harness`).

Kepler sits at the **Action & Execution Layer** of the modern AI Agent infrastructure stack — orthogonal to context/memory layers (OpenViking), retrieval layers (PageIndex), and observability/eval platforms (Langfuse). It gives any AI Agent **gVisor-isolated execution with sub-110ms warm pool latency**, **zero-plaintext-secret credential proxy & RBAC**, **exactly-once side-effect execution across `SIGKILL` crashes**, **HITL approval suspension**, and **multi-instance PostgreSQL horizontal scaling**.

---

## Verified Engineering Benchmarks (`v0.2.0`)

Every major reliability, performance, and security claim in Kepler is backed by reproducible test suites and published reports:

| Dimension | Headline Result | Report & Suite |
| :--- | :--- | :--- |
| **gVisor Warm Pool Performance** | gVisor `runsc` end-to-end **P50 `1151.8ms -> 109.6ms` (10.5x speedup)**, `runc` **9.3x speedup**, `Acquire P50 = 0ms`, `0` orphan containers after `SIGKILL` restart | [docs/reports/warm-pool.md](docs/reports/warm-pool.md) |
| **Red-Team Security Hardening** | **36 / 36 (100%)** attack vectors blocked across Gateway SSRF/IMDS/Redirect/RBAC (10) + `runc` (13) + gVisor `runsc` (13), `0` leaked secrets, `0` leftover containers | [docs/reports/security.md](docs/reports/security.md) · [test/security](test/security/security_test.go) |
| **50–60 Session Chaos Reliability** | **210 / 210 sessions completed**, **420 / 420 external side effects (`0` duplicates, `0` missing)**, **0 event `seq` gaps**, **0 live dual-lease violations (98 PG samples)**, **100% failover recovery** under simultaneous Worker `SIGKILL`, dual-`keplerd` restart, PG disconnect, and LLM 429/5xx/drop/malformed faults | [docs/reports/chaos.md](docs/reports/chaos.md) · [internal/chaos](internal/chaos/verify.go) |
| **Multi-Instance Horizontal Scale** | Dual `keplerd` instances sharing PostgreSQL 16 (`SKIP LOCKED` + `LISTEN/NOTIFY`): cross-instance SSE latency **P50 = `8.35ms` / P99 = `11.04ms`**, `0` duplicate task claims | [cmd/keplerd/multi_instance_e2e_test.go](cmd/keplerd/multi_instance_e2e_test.go) |

---

## Architecture (`v0.2.0`)

```mermaid
flowchart LR
    UI["Kepler Console (web/dist)\nSessions · Workers · Gateway & Audit"]
    CLI["keplerctl CLI\nstatus · sessions · chaos run"]
    subgraph keplerd["keplerd Cluster (1..N Go Instances)"]
        API["REST + SSE (seq resume) + Static SPA"]
        RT["Durable Runtime\nConnect-RPC · SKIP LOCKED · Lease/Epoch\nRetry/DLQ · Cancel · PG LISTEN/NOTIFY"]
        GW["MCP Security Gateway (/mcp)\nRBAC · YAML Policy · Idempotency Lock\nCredProxy (SSRF/Redaction) · Upstream HTTP/stdio MCP"]
        SB["Sandbox Warm Pool & Workspace\ngVisor runsc / runc · Reaper · SyncWorkspace"]
        TEL["OpenTelemetry (W3C Traces & Metrics)"]
    end
    PG[("PostgreSQL 16\nsessions / events / tasks / workers\ntool_idempotency / tool_audit_logs / workspaces")]
    UP["Upstream MCP Servers\nStreamable HTTP · Managed/Sandboxed stdio"]
    JG["Jaeger / OTLP (:16686 / :4318)"]
    W["1..N Stateless Harness Workers (TS)\nKillable via SIGKILL · Zero-Intrusion Plugins"]

    UI & CLI <-->|"HTTP / SSE"| API
    API --> RT & GW
    RT & GW <--> PG
    GW --> SB & UP
    W <-->|"Connect-RPC (Acquire/Renew/Append)"| RT
    W -->|"MCP Streamable HTTP + Idempotency-Key"| GW
    TEL & W -.->|"OTLP HTTP"| JG
```

### Delivered Capabilities (`v0.1.0` + `v0.2.0`)

| Area | Core Capabilities |
| :--- | :--- |
| **Durable Runtime** | PostgreSQL 16 Event Sourcing with idempotent `(id, seq)` append & `finishTask`, `SELECT ... FOR UPDATE SKIP LOCKED` queue, monotonically increasing `lease_epoch` fencing, task retries & Dead-Letter Queue (`dead_lettered`), cross-process `Cancel` -> `AbortController` + MCP `notifications/cancelled`, PostgreSQL `LISTEN/NOTIFY` cross-instance SSE fan-out (`P99 ~11ms`), `schema_migrations` advisory-locked migrations |
| **MCP Security Gateway** | Official MCP Streamable HTTP (`/mcp`), upstream MCP aggregation for both **Streamable HTTP** and managed/sandboxed **`stdio`** servers (`<upstream>.<tool>` namespacing), constant-time Bearer/`X-Kepler-Token` authentication & `tenant × agent_id × tool` RBAC, `http_proxy` credential isolation with multi-layer SSRF/IMDS/redirect protection and `[REDACTED]` scrubbing, cross-crash `tool_idempotency` lock with TTL reaper, full PostgreSQL audit trail |
| **gVisor Warm Pool & Workspace** | Multi-`Spec` Warm Pool (`MinIdle` async replenishment, `MaxTotal` backpressure, dispose-on-release), startup & periodic orphan container Reaper, Session Workspace lifecycle (`created -> bound -> archived -> deleted`) with symlink-stripping `SyncWorkspace`, OTel pool metrics & `/api/v1/status` visibility |
| **Chaos, Mock LLM & CLI** | Built-in OpenAI-compatible `kepler-mockllm` (YAML scenarios + deterministic seeded fault injector + Prometheus/OTel), `keplerctl` CLI (`status`, `sessions`, `chaos run`), and `internal/chaos` 7-invariant verifier with live PostgreSQL single-lease auditing |
| **Observability & Console** | Unified W3C `traceparent` across Go `keplerd` + TS Workers + upstream MCP + Jaeger flame graphs; single-port React/Vite Console UI hosted at `/` |

---

## Directory Layout

```text
Kepler/
├── cmd/
│   ├── keplerd/              # Main server entrypoint, wiring, and dual-instance PG E2E
│   ├── keplerctl/            # Operator & chaos CLI (status | sessions | chaos run)
│   └── kepler-mockllm/       # Deterministic OpenAI-compatible Mock LLM with fault injection
├── proto/kepler/v1/          # Protobuf single source of truth (events.proto / runtime.proto)
├── gen/go/kepler/v1/         # buf-generated Go Connect-RPC stubs
├── migrations/               # Embedded idempotent PostgreSQL migrations (001..006 + advisory lock applier)
├── internal/
│   ├── api/                  # REST + SSE event streams, static console hosting, HTTP trace extraction
│   ├── chaos/                # 50+ session chaos orchestrator, seeded fault injector, 7-invariant verifier
│   ├── config/               # Environment variable configuration loader & validator
│   ├── controlplane/         # Declarative YAML policy engine, upstream MCP registry, principal/RBAC auth
│   ├── gateway/              # MCP Gateway, HTTP/stdio upstream proxy, idempotency, credproxy, python_exec, audit
│   ├── mockllm/              # OpenAI SSE/JSON server, YAML scenario engine, seeded fault injector, metrics
│   ├── module/               # Lightweight module lifecycle registry
│   ├── runtime/              # Durable Runtime state machine (memory / postgres, PG LISTEN/NOTIFY, shared suite)
│   ├── sandbox/              # SandboxProvider, Docker/gVisor provider, Warm Pool, Reaper, benchmarks
│   ├── telemetry/            # Go OpenTelemetry TracerProvider & MeterProvider + W3C traceparent
│   └── workspace/            # Session workspace state machine (memory / postgres) & path-safe manager
├── test/security/            # 36-vector automated red-team security regression suite (Gateway + runc + runsc)
├── web/                      # Kepler Control Plane frontend (React + Vite + TypeScript)
├── docs/
│   ├── ARCHITECTURE.md       # System architecture, module boundaries, and confirmed ADRs
│   ├── ROADMAP.md            # 4-stage roadmap and completed milestones
│   └── reports/              # Reproducible benchmark reports (warm-pool.md, security.md, chaos.md)
└── deploy/
    ├── compose.yaml          # Local PostgreSQL 16 + Jaeger + Mock LLM (+ optional Redis) compose stack
    ├── Dockerfile.mockllm    # Container image for kepler-mockllm
    ├── mockllm/              # Example YAML scenarios for kepler-mockllm
    └── policy.example.yaml   # Example declarative policy, upstreams, principals, and RBAC rules
```

The companion cognitive runtime node lives in `../Kepler-Harness` (`apps/worker` is the managed worker entrypoint; `packages/{worker,session-remote,tools-mcp,llm-openai,llm-deepseek,telemetry-otel}` are peripheral integration plugins).

---

## Prerequisites

- **Go** `1.22+` (verified on `1.27`)
- **Node.js** `24+` (native TypeScript execution in `Kepler-Harness` and `web/` builds)
- **Docker** + **gVisor (`runsc`)** (falls back to `KEPLER_SANDBOX_RUNTIME=runc` if `runsc` is unavailable)
  - Pre-pull the sandbox image: `docker pull python:3.12-alpine`
  - On Windows, WSL2 native Docker + `runsc` is recommended (`KEPLER_DOCKER_CMD="wsl -e docker"`)

---

## Quick Start

### 1. Start PostgreSQL 16 & Jaeger

```bash
# Linux / macOS
docker compose -f deploy/compose.yaml --profile core --profile observability up -d

# Windows (WSL2 Docker)
wsl -e docker compose -f /mnt/d/Kepler/deploy/compose.yaml --profile core --profile observability up -d
```

### 2. Build Frontend, `keplerd`, and `keplerctl`

```bash
npm --prefix web install
npm --prefix web run build

go build -o bin/keplerd ./cmd/keplerd       # bin/keplerd.exe on Windows
go build -o bin/keplerctl ./cmd/keplerctl   # bin/keplerctl.exe on Windows
```

### 3. Start `keplerd` & Inspect with `keplerctl`

```bash
KEPLER_HTTP_ADDR=127.0.0.1:8080 \
KEPLER_STORE=postgres \
KEPLER_NOTIFIER=pg \
KEPLER_DATABASE_URL="postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable" \
KEPLER_SANDBOX_RUNTIME=runsc \
KEPLER_SANDBOX_POOL_ENABLED=true \
KEPLER_POLICY_FILE=deploy/policy.example.yaml \
KEPLER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
KEPLER_LEASE_TTL=10s \
./bin/keplerd
```

Inspect cluster health, workers, tools, and Warm Pool status:

```bash
./bin/keplerctl status --url http://127.0.0.1:8080
./bin/keplerctl sessions list --url http://127.0.0.1:8080
```

Open **Kepler Console** at `http://127.0.0.1:8080` and **Jaeger UI** at `http://127.0.0.1:16686`.

### 4. Start Stateless Harness Workers

```bash
KEPLER_URL=http://127.0.0.1:8080 \
KEPLER_WORKER_ID=worker-a \
KEPLER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
DEEPSEEK_API_KEY=<your-api-key> \
npm --prefix ../Kepler-Harness run start:worker
```

> **Keyless local testing with `kepler-mockllm`**: run `go run ./cmd/kepler-mockllm` (default `:8090`) and start Workers with `LLM_PROVIDER=mock KEPLER_MOCKLLM_URL=http://127.0.0.1:8090/v1`.

---

## Environment Variables Reference

See [.env.example](.env.example) for the full template.

| Variable | Default | Description |
| :--- | :--- | :--- |
| `KEPLER_INSTANCE_ID` | Auto-generated | Unique `keplerd` instance ID (used for sandbox orphan Reaper isolation) |
| `KEPLER_HTTP_ADDR` | `127.0.0.1:8080` | Listen address for HTTP / Connect-RPC / MCP / Console |
| `KEPLER_STORE` | `postgres` | Storage backend: `postgres` or `memory` |
| `KEPLER_NOTIFIER` | `local` | Cross-instance SSE event fan-out driver: `local` or `pg` (`LISTEN/NOTIFY`) |
| `KEPLER_DATABASE_URL` | `postgres://kepler:...@127.0.0.1:5432/kepler?sslmode=disable` | PostgreSQL connection string |
| `KEPLER_LEASE_TTL` | `30s` | Worker task lease timeout |
| `KEPLER_IDEMPOTENCY_TTL` | `60s` | Gateway `in_progress` tool idempotency lock TTL |
| `KEPLER_DOCKER_CMD` | `docker` | Docker CLI prefix (set `wsl -e docker` on Windows with WSL2 Docker) |
| `KEPLER_SANDBOX_RUNTIME` | `runc` | OCI runtime (`runsc` gVisor recommended) |
| `KEPLER_SANDBOX_IMAGE` | `python:3.12-alpine` | Sandbox image for `python_exec` |
| `KEPLER_SANDBOX_POOL_ENABLED` | `true` | Enable Warm Pool pre-warmed container reuse |
| `KEPLER_SANDBOX_POOL_MIN_IDLE` | `2` | Minimum pre-warmed idle containers per `Spec` bucket |
| `KEPLER_SANDBOX_POOL_MAX_TOTAL` | `8` | Global Warm Pool container cap |
| `KEPLER_WORKSPACE_DIR` | *(temp dir)* | Root directory for session-scoped workspaces |
| `KEPLER_POLICY_FILE` | *(empty)* | Path to YAML/JSON policy, upstreams, principals & RBAC config |
| `KEPLER_PROXY_TARGETS` | *(empty)* | JSON array of credential-isolated `http_proxy` targets |
| `KEPLER_OTLP_ENDPOINT` | *(empty)* | OTLP HTTP endpoint for Traces & Metrics |
| `KEPLER_JAEGER_UI_URL` | `http://127.0.0.1:16686` | Base URL for Console Trace deep links |
| `KEPLER_WEB_DIST` | `web/dist` | Static Console UI directory |

---

## Verification & Chaos Testing

```bash
# 1. Static analysis & full race-detector unit suite
go vet ./...
go test -race -count=1 ./...

# 2. PostgreSQL 16 integration + dual-keplerd multi-instance E2E (serialized per DB)
KEPLER_TEST_DATABASE_URL="postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable" \
go test -race -p 1 -count=1 ./internal/runtime/postgres ./internal/gateway ./internal/workspace ./cmd/keplerd \
  -run "TestPostgres|TestMultiInstance"

# 3. 36-vector security attack regression suite (Gateway + runc + gVisor runsc)
KEPLER_SECURITY_DOCKER_CMD=docker KEPLER_SECURITY_RUNTIMES=runc,runsc \
go test -v -count=1 -timeout=5m ./test/security

# 4. 50-session dual-keplerd + PG 16 chaos suite with 7-invariant verification
./bin/keplerctl chaos run \
  --sessions 50 --concurrency 16 --workers 8 --steps 2 \
  --keplerd-instances 2 --store postgres \
  --database-url "postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable" \
  --seed 42 --kill-worker-interval 1.2s --kill-worker-prob 0.7 \
  --restart-keplerd-interval 3.5s --restart-keplerd-prob 0.7 \
  --pg-disconnect-interval 1.5s --pg-disconnect-prob 0.8 \
  --llm-rate-429 0.08 --llm-rate-malformed 0.03

# 5. Kepler-Harness unit suite (12 suites)
npm --prefix ../Kepler-Harness run test
```
