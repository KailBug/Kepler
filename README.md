# Kepler

Production-oriented **AI Agent Execution & Governance Infrastructure** (Go foundation `Kepler` + TypeScript cognitive kernel `Kepler-Harness`).

Kepler splits AI Agent execution into two cleanly separated planes:

- **Infrastructure Control & Execution Foundation (this repo `Kepler`, Go modular monolith `keplerd`)**: Provides the Durable Runtime persistent state machine (PostgreSQL Event Sourcing + Lease / Epoch Fencing), secure MCP Gateway (tool idempotency against duplicate execution, credential-isolated HTTP proxy, automatic secret redaction, declarative YAML policies, and full audit logging), strongly isolated code execution sandbox (Docker / gVisor `runsc`), end-to-end OpenTelemetry tracing (Jaeger), and a single-port hosted Control Plane Console UI.
- **Stateless Cognitive Runtime Nodes (companion repo `Kepler-Harness`, TypeScript / Cordis)**: Handles LLM orchestration and Agent Loop execution. Connects to `keplerd` via peripheral plugins (`@kepler/worker`, `@kepler/session-remote`, `@kepler/tools-mcp`, `@kepler/telemetry-otel`) over Connect-RPC and Streamable HTTP MCP **without intruding on the Agent kernel**, supporting lossless second-level failover after `kill -9` on any node.

---

## Core Architecture (Month-1)

```mermaid
flowchart LR
    UI["Kepler Console (web/dist)\nSessions / Workers / Gateway & Audit"]
    subgraph keplerd["keplerd (Go Modular Monolith :8080)"]
        API["REST + SSE + Static SPA"]
        RT["Durable Runtime\n(Connect-RPC + Lease/Epoch)"]
        GW["MCP Gateway (/mcp)\nPolicy / Idempotency / CredProxy / Audit"]
        TEL["OpenTelemetry (W3C traceparent)"]
    end
    PG[("PostgreSQL 16\nsessions / events / tasks / workers\ntool_idempotency / tool_audit_logs")]
    SB["Docker / gVisor (runsc)\nNo Net · Read-Only Root FS · Drop Caps · Limits"]
    JG["Jaeger UI (:16686)\nOTLP HTTP (:4318)"]
    W1["Harness Worker A (TS)\nStateless · Killable via SIGKILL"]
    W2["Harness Worker B (TS)\nHot Standby Failover · Epoch+1"]

    UI <-->|"HTTP / SSE (seq resume)"| API
    API --> RT
    RT <--> PG
    GW <--> PG
    GW --> SB
    W1 & W2 <-->|"Connect-RPC (Acquire/Heartbeat/AppendEvent)"| RT
    W1 & W2 -->|"MCP Streamable HTTP + Idempotency-Key"| GW
    TEL & W1 & W2 -.->|"OTLP HTTP"| JG
```

### Month-1 Delivered Capabilities

| Area | Core Capabilities |
| :--- | :--- |
| **Durable Runtime** | PostgreSQL Event Sourcing, write-ahead event persistence, monotonically increasing `lease_epoch` fencing against zombie Worker split-brain, adaptive lease renewal (`ttl / 3`), real multi-process `SIGKILL` failover recovery |
| **MCP Gateway & Governance** | Official MCP Streamable HTTP (`/mcp`), `python_exec` sandbox tool, `http_proxy` credential-isolated proxy (SSRF protection + automatic `[REDACTED]` scrubbing), cross-crash tool idempotency cache (zero duplicate side effects across dual-write gap), declarative YAML policy (`allow / require_approval / deny`), full tool audit logs |
| **Strongly Isolated Sandbox** | Powered by Docker + gVisor `runsc` user-space kernel, enforcing `--network=none`, `--read-only`, `--cap-drop=ALL`, `no-new-privileges`, CPU/memory/PID limits, and automatic container cleanup |
| **End-to-End Observability** | W3C `traceparent` propagated across HTTP -> PostgreSQL Task -> Connect-RPC -> TS Worker (`gen_ai.chat` / `gen_ai.execute_tool`) -> MCP `_meta` -> Go Gateway -> Sandbox Exec, unified under a single `trace_id` in Jaeger |
| **Control Plane Console** | Standalone React + Vite app (`web/`), auto-hosted by `keplerd` at `/`, featuring **Sessions (live chat + HITL approvals + direct Trace link + PG event stream)**, **Workers (online/stale status)**, and **Gateway & Audit** views |

---

## Directory Layout

```text
Kepler/
├── cmd/keplerd/              # keplerd entrypoint and modular wiring (telemetry / runtime / gateway / api)
├── proto/kepler/v1/          # Protobuf single source of truth (events.proto / runtime.proto)
├── gen/go/kepler/v1/         # buf-generated Go Connect-RPC stubs
├── migrations/               # PostgreSQL auto-migrations (001_init / 002_gateway / 003_trace)
├── internal/
│   ├── api/                  # REST + SSE event streams, static console hosting, HTTP trace extraction
│   ├── config/               # Environment variable configuration loader
│   ├── controlplane/         # Declarative YAML/JSON tool governance policy engine
│   ├── gateway/              # MCP Streamable HTTP gateway, idempotency, audit, python_exec & http_proxy
│   ├── module/               # Lightweight module lifecycle registry
│   ├── runtime/              # Durable Runtime state machine (memory / postgres + shared contract suite)
│   ├── sandbox/              # SandboxProvider interface and Docker / gVisor runsc implementation
│   └── telemetry/            # Go OpenTelemetry SDK + W3C traceparent propagation
├── web/                      # Kepler Control Plane frontend (React + Vite + TypeScript)
├── docs/
│   ├── ARCHITECTURE.md       # System architecture, module breakdown, and ADRs
│   └── ROADMAP.md            # Phased roadmap and implementation status
├── deploy/
│   ├── compose.yaml          # Local PostgreSQL 16 + Jaeger (+ optional Redis) compose stack
│   └── policy.example.yaml   # Example declarative tool policy
├── demo_http_proxy.go        # Local demo upstream server for http_proxy (credential injection, HITL, redaction)
└── .env.example              # Full environment variable reference template
```

The companion cognitive runtime node lives in the sibling directory `../Kepler-Harness` (`apps/worker` is the managed worker entrypoint; `packages/{worker,session-remote,tools-mcp,telemetry-otel}` are peripheral integration plugins).

---

## Prerequisites

- **Go** `1.22+` (verified on `1.27`)
- **Node.js** `24+` (for native TypeScript execution in `Kepler-Harness` and building `web/`)
- **Docker** + **gVisor (`runsc`)** (for production-grade sandbox isolation; if `runsc` is unavailable, fall back to `KEPLER_SANDBOX_RUNTIME=runc`)
  - Pre-pull the base image: `docker pull python:3.12-alpine`
  - On Windows, WSL2 native Docker + `runsc` is recommended, driven from Windows `keplerd.exe` via `KEPLER_DOCKER_CMD="wsl -e docker"`

---

## Quick Start

### 1. Start PostgreSQL 16 & Jaeger

Windows (WSL2 Docker):

```powershell
wsl -e docker compose -f /mnt/d/Kepler/deploy/compose.yaml --profile core --profile observability up -d
```

Linux / macOS:

```bash
docker compose -f deploy/compose.yaml --profile core --profile observability up -d
```

Service endpoints once started:
- PostgreSQL: `127.0.0.1:5432` (`kepler / kepler_dev_password / kepler`)
- Jaeger UI: `http://127.0.0.1:16686`
- Jaeger OTLP HTTP: `http://127.0.0.1:4318`

### 2. Build Control Plane Frontend & `keplerd`

```powershell
# Build Kepler Console frontend assets into web/dist
npm --prefix web install
npm --prefix web run build

# Build keplerd binary
go build -o bin\keplerd.exe .\cmd\keplerd   # Use -o bin/keplerd on Linux/macOS
```

### 3. Start `keplerd` (Auto-Hosts Console UI)

PowerShell (Windows + WSL2 gVisor):

```powershell
$env:KEPLER_HTTP_ADDR       = "127.0.0.1:8080"
$env:KEPLER_STORE           = "postgres"
$env:KEPLER_DATABASE_URL    = "postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable"
$env:KEPLER_DOCKER_CMD      = "wsl -e docker"
$env:KEPLER_SANDBOX_RUNTIME = "runsc"
$env:KEPLER_POLICY_FILE     = "deploy\policy.example.yaml"
$env:KEPLER_OTLP_ENDPOINT   = "http://127.0.0.1:4318"
$env:KEPLER_LEASE_TTL       = "10s"

.\bin\keplerd.exe
```

Linux / macOS:

```bash
KEPLER_HTTP_ADDR=127.0.0.1:8080 \
KEPLER_STORE=postgres \
KEPLER_DATABASE_URL="postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable" \
KEPLER_SANDBOX_RUNTIME=runsc \
KEPLER_POLICY_FILE=deploy/policy.example.yaml \
KEPLER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
KEPLER_LEASE_TTL=10s \
./bin/keplerd
```

Once running, open in your browser:
- **Kepler Control Plane**: `http://127.0.0.1:8080`
- **Jaeger Tracing UI**: `http://127.0.0.1:16686`

> For hot-reloading frontend development, you can also run `npm --prefix web run dev` (port `5174`; Vite automatically proxies `/api`, `/mcp`, and `/healthz` to `127.0.0.1:8080`).

### 4. Start 1 to N Stateless Harness Workers

Open one or more terminals in `../Kepler-Harness` (open 2 with distinct `KEPLER_WORKER_ID` values to demonstrate failover):

```powershell
# Terminal 1 (Worker A)
$env:KEPLER_URL           = "http://127.0.0.1:8080"
$env:KEPLER_WORKER_ID     = "worker-a"
$env:KEPLER_OTLP_ENDPOINT = "http://127.0.0.1:4318"
$env:DEEPSEEK_API_KEY     = "<your API Key>"
npm --prefix ..\Kepler-Harness run start:worker

# Terminal 2 (Worker B, hot-standby failover node)
$env:KEPLER_URL           = "http://127.0.0.1:8080"
$env:KEPLER_WORKER_ID     = "worker-b"
$env:KEPLER_OTLP_ENDPOINT = "http://127.0.0.1:4318"
$env:DEEPSEEK_API_KEY     = "<your API Key>"
npm --prefix ..\Kepler-Harness run start:worker
```

---

## Environment Variables Reference

### `keplerd` (see [.env.example](.env.example))

| Variable | Default | Description |
| :--- | :--- | :--- |
| `KEPLER_HTTP_ADDR` | `127.0.0.1:8080` | Listen address for HTTP / Connect-RPC / MCP / Console |
| `KEPLER_STORE` | `postgres` | Storage backend: `postgres` or `memory` |
| `KEPLER_DATABASE_URL` | `postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable` | PostgreSQL connection string |
| `KEPLER_LEASE_TTL` | `30s` | Worker task lease timeout (e.g. `2s` / `10s` / `30s`) |
| `KEPLER_DOCKER_CMD` | `docker` | Docker CLI prefix (set `wsl -e docker` when invoking WSL2 from Windows) |
| `KEPLER_SANDBOX_RUNTIME` | `runc` | OCI runtime (`runsc` gVisor recommended for production/demo) |
| `KEPLER_SANDBOX_IMAGE` | `python:3.12-alpine` | Sandbox image for `python_exec` |
| `KEPLER_POLICY_FILE` | *(empty)* | Path to YAML/JSON tool governance policy file (see `deploy/policy.example.yaml`) |
| `KEPLER_PROXY_TARGETS` | *(empty)* | JSON array of credential proxy targets (injects `Authorization` and auto-redacts outputs & audits) |
| `KEPLER_OTLP_ENDPOINT` | *(empty)* | OTLP HTTP export endpoint (e.g. `http://127.0.0.1:4318`; generates local traceparent only if empty) |
| `KEPLER_JAEGER_UI_URL` | `http://127.0.0.1:16686` | Base URL for Console header and Session Trace deep links |
| `KEPLER_WEB_DIST` | `web/dist` | Static build directory for Console UI |

### `Kepler-Harness` Worker (`apps/worker/src/main.ts`)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `KEPLER_URL` | `http://127.0.0.1:8080` | Target `keplerd` URL |
| `KEPLER_WORKER_ID` | Auto-generated | Unique Worker identifier |
| `KEPLER_CAPABILITIES` | `default` | Comma-separated capability tags |
| `KEPLER_MCP_ENABLED` | `true` | Auto-mount `@kepler/tools-mcp` to discover and register gateway tools |
| `KEPLER_MCP_URL` | `${KEPLER_URL}/mcp` | MCP Streamable HTTP endpoint |
| `KEPLER_OTLP_ENDPOINT` | *(empty)* | OTLP HTTP export endpoint (point to the same Jaeger as `keplerd` for unified flame graphs) |
| `DEEPSEEK_API_KEY` | *(required)* | DeepSeek model API key (also supports `DEEPSEEK_BASE_URL` / `DEEPSEEK_MODEL`) |

---

## Month-1 Live Demo Playbook (5-Minute Walkthrough)

1. **Inspect Cluster & Governance Policy**: Open `http://127.0.0.1:8080`, verify `worker-a` and `worker-b` are `online` in the **Workers** tab, and confirm `python_exec (allow)` and `http_proxy (require_approval)` appear under **Gateway & Audit**.
2. **gVisor Sandbox Execution**: Create a new session in **Sessions** and ask the Agent to run Python calculations and attempt outbound network access or writing to `/etc`; observe `python_exec` producing the expected calculation while network isolation and the read-only root filesystem block escape attempts.
3. **HITL Approval & Credential Redaction**: Start the local mock upstream in another terminal via `go run demo_http_proxy.go`, and start `keplerd` with the printed `KEPLER_PROXY_TARGETS` env var. Send the suggested query/charge prompt in Console; once `http_proxy` triggers, the session suspends in `waiting_approval`. Click **Approve & Continue**, then verify in the reply and **Gateway & Audit** that the real secret was injected only at the gateway and scrubbed to `[REDACTED]` in outputs and audit logs.
4. **Multi-Worker `kill -9` Failover**: Lower `KEPLER_LEASE_TTL=5s`, launch a long task, and forcefully kill `worker-a` mid-execution. Watch `worker-a` turn `stale` in **Workers**, while the session header `epoch` bumps from `1` to `2` and `activeWorkerId` switches to `worker-b`. The task resumes seamlessly to completion, and already-executed tools hit the PG idempotency cache with zero duplicate side effects.
5. **Cross-Language Distributed Trace**: Click `Trace <id> ↗` in the session header to jump to Jaeger and inspect the single `trace_id` linking `keplerd` (HTTP / Task / MCP Gateway / Sandbox) and `kepler-harness-worker` (`gen_ai.chat` / `gen_ai.execute_tool`) spans.

---

## Automated Tests & E2E Verification Matrix

### 1. Go Unit Tests & Real Infrastructure Integration Tests

```powershell
# Pure unit tests (no external dependencies)
go test ./...

# Full integration suite (PostgreSQL 16 + gVisor runsc + Jaeger OTLP)
$env:KEPLER_TEST_DATABASE_URL    = "postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable"
$env:KEPLER_TEST_DOCKER_CMD      = "wsl -e docker"
$env:KEPLER_TEST_SANDBOX_RUNTIME = "runsc"
$env:KEPLER_TEST_OTLP_ENDPOINT   = "http://127.0.0.1:4318"
go test -count=1 ./...
```

### 2. Cross-Repo End-to-End Verification (`../Kepler-Harness`)

Ensure PostgreSQL + Jaeger are running and `bin/keplerd.exe` is built:

```powershell
# 1) Harness kernel and plugin unit tests (11 suites)
npm --prefix ..\Kepler-Harness run test

# 2) W2 cross-language Durable Runtime E2E (PG + keplerd + TS Worker + SSE resume + HITL + stale epoch rejection)
npm --prefix ..\Kepler-Harness run test:e2e

# 3) W3+W4 security & tracing E2E (gVisor runsc escape blocking + cred proxy redaction + audit + idempotency + Jaeger trace)
$env:KEPLER_OTLP_ENDPOINT = "http://127.0.0.1:4318"
npm --prefix ..\Kepler-Harness run test:e2e:w3

# 4) W4 real multi-process Worker SIGKILL failover & Dual-Write-Gap zero-duplicate-charge E2E
npm --prefix ..\Kepler-Harness run test:e2e:failover
```
