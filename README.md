# Kepler

**The Side-Effect Ledger & Transactional Action Plane for AI Coding Agents**

> *Kepler is the Git Staging Area & Exactly-Once Transaction Layer for external side effects.*

Kepler sits **beneath and beside** mainstream AI coding agents — including **Claude Code, Codex, DeepSeek Harness (DSH), MiniMax Code, and OpenClaw** — without requiring them to rewrite their agent loops. Rather than acting as another agent framework or general-purpose cloud code sandbox, Kepler enforces a stateful transactional boundary over **external side effects**: any action that mutates state outside the local workspace or sandbox and cannot be undone by `git reset` or `LayerFS rewind` (such as `git push`, PR creation/merge, remote database writes, cloud/Kubernetes mutations, Slack/email notifications, paid API calls, or IAM/secret changes). Read-only external queries pass through without staging friction.

The primary integration surface is standard **MCP Streamable HTTP (`/mcp`)** and **Credential Proxy (`credproxy`)** — shipped in `v0.2.0` as the BaseURL-bound `http_proxy` MCP tool with 36/36 SSRF/IMDS blocks, and extending in `v0.4.0` (Planned) to transparent `HTTPS_PROXY` egress interception and `kepler connect` CLI onboarding. The TypeScript workspace at [`examples/reference-worker`](examples/reference-worker/README.md) (formerly `../Kepler-Harness`) serves strictly as a **reference worker & chaos-testing fixture**, not a competing coding agent or required runtime.

---

## Why Kepler: The Missing Action Layer

When coding agents run autonomously overnight or switch across harnesses mid-task, local file changes are cheap to rewind — external side effects are not. Teams hit three recurring failure modes:

1. **Plaintext Secret Exposure**: API tokens, cloud credentials, and database secrets injected into agent environments or third-party `stdio` MCP servers are vulnerable to prompt injection, tool output leakage, and SSRF/IMDS exfiltration.
2. **Duplicate External Side Effects Across Failures**: Process crashes (`SIGKILL`), context compaction, network retries, or switching harnesses mid-workflow open the Dual-Write Gap — causing duplicate PRs, duplicate DB mutations, double billing calls, or repeated notifications.
3. **No Unified Staging / HITL Boundary Across Harnesses**: Each coding agent implements ad-hoc permission prompts with no shared durable ledger, no cross-harness policy/RBAC enforcement, and no batch review gate before irreversible writes commit to external systems.

### Orthogonal Agent Infrastructure Stack

Kepler is designed to compose cleanly with category-defining infrastructure peers over standard protocols (MCP, HTTP proxy, OpenTelemetry) rather than replacing them:

| Layer | Category-Defining Peers | Responsibility | Relationship to Kepler |
| :--- | :--- | :--- | :--- |
| **Goal Control Plane & Workflow** | **LoopX**, **Temporal** | Long-horizon goal orchestration and internal workflow state | Complementary: orchestrates *when* steps run; does not govern external side-effect transactions or credential boundaries. |
| **Context & Retrieval** | **OpenViking**, **PageIndex** | Context database, memory, and document indexing (*what the agent knows*) | Orthogonal: attaches as upstream read-only MCP servers behind Kepler without staging friction. |
| **Local Workspace Filesystem** | **LayerFS** | Local workspace CoW branching and instant filesystem rollback | Complementary: handles reversible local files (`LayerFS rewind`); Kepler handles irreversible external state. |
| **General Compute Isolation** | **OpenSandbox**, **E2B**, **Modal** | General-purpose cloud code execution sandboxes (*where untrusted code runs*) | Complementary: Kepler narrows its built-in gVisor warm pool to isolating untrusted third-party MCP/tool servers and plans external `SandboxProvider` adapters (`v0.4.0`). |
| **Observability & Evaluation** | **Langfuse** | Post-hoc traces, evals, and analytics (*what happened after the fact*) | Orthogonal: Kepler exports vendor-neutral W3C `traceparent` / OTLP telemetry. |
| **Stateless MCP & Secret Routing** | **agentgateway**, **Docker MCP Gateway**, **Infisical Agent Vault** | Stateless MCP proxying, containerization, and credential brokering | **Kepler differentiates via stateful transactional semantics**: crash-safe/cross-harness exactly-once execution, HITL suspension, and durable audit (`v0.2.0` Implemented), plus Staging/Dry-Run ledger & human batch-commit gate (`v0.3.0` Planned), with zero-plaintext credential injection and gVisor MCP isolation built in. |

---

## Verified Engineering Benchmarks (`v0.2.0` — Implemented)

Every reliability, performance, and security claim in `v0.2.0` is backed by reproducible test suites and published reports:

| Dimension | Headline Result | Report & Suite |
| :--- | :--- | :--- |
| **Untrusted MCP / Tool gVisor Warm Pool** | gVisor `runsc` end-to-end **P50 `1151.8ms -> 109.6ms` (10.5x speedup)**, `runc` **9.3x speedup**, `Acquire P50 = 0ms`, `0` orphan containers after `SIGKILL` restart | [docs/reports/warm-pool.md](docs/reports/warm-pool.md) |
| **Red-Team Security Hardening** | **36 / 36 (100%)** attack vectors blocked across Gateway SSRF/IMDS/Redirect/RBAC (10) + `runc` (13) + gVisor `runsc` (13), `0` leaked secrets, `0` leftover containers | [docs/reports/security.md](docs/reports/security.md) · [test/security](test/security/security_test.go) |
| **50–60 Session Chaos Reliability** | **210 / 210 sessions completed**, **420 / 420 external side effects (`0` duplicates, `0` missing)**, **0 event `seq` gaps**, **0 live dual-lease violations (98 PG samples)**, **7 chaos invariants**, **100% failover recovery** under simultaneous Worker `SIGKILL`, dual-`keplerd` restart, PG disconnect, and LLM 429/5xx/drop/malformed faults | [docs/reports/chaos.md](docs/reports/chaos.md) · [internal/chaos](internal/chaos/verify.go) |
| **Multi-Instance Horizontal Scale** | Dual `keplerd` instances sharing PostgreSQL 16 (`SKIP LOCKED` + `LISTEN/NOTIFY`): cross-instance SSE latency **P50 = `8.35ms` / P99 = `11.04ms`**, `0` duplicate task claims | [cmd/keplerd/multi_instance_e2e_test.go](cmd/keplerd/multi_instance_e2e_test.go) |

---

## Architecture & Capabilities (`v0.1.0` + `v0.2.0` — Implemented)

```mermaid
flowchart LR
    CA["Mainstream Coding Agents\nClaude Code · Codex · DSH\nMiniMax Code · OpenClaw"]
    UI["Kepler Console (web/dist)\nSessions · Workers · Gateway & Audit"]
    CLI["keplerctl CLI\nstatus · sessions · chaos run"]
    W["Kepler-Harness (TS)\nReference Worker & Chaos Fixture\nKillable via SIGKILL"]

    subgraph keplerd["keplerd Action Plane (1..N Go Instances)"]
        API["REST + SSE (seq resume) + Static SPA"]
        RT["Exactly-Once Engine & Durable Audit\nConnect-RPC · SKIP LOCKED · Lease/Epoch\nRetry/DLQ · Cancel · PG LISTEN/NOTIFY"]
        GW["Zero-Secret Action Boundary (/mcp)\nRBAC · YAML Policy · tool_idempotency Lock\ncredproxy (SSRF/IMDS/Redaction) · Upstream HTTP/stdio MCP"]
        SB["Untrusted MCP / Tool Sandbox Pool\ngVisor runsc / runc Warm Pool · Reaper · SyncWorkspace"]
        TEL["OpenTelemetry (W3C Traces & Metrics)"]
    end

    PG[("PostgreSQL 16\nsessions / events / tasks / workers\ntool_idempotency / tool_audit_logs / workspaces")]
    UP["External Systems & Upstream MCP\nStreamable HTTP · Sandboxed stdio MCP · Bound APIs"]
    JG["Jaeger / OTLP (:16686 / :4318)"]

    CA -->|"MCP Streamable HTTP (/mcp) + Idempotency-Key"| GW
    UI & CLI <-->|"HTTP / SSE"| API
    API --> RT & GW
    RT & GW <--> PG
    GW --> SB & UP
    W <-->|"Connect-RPC (Acquire/Renew/Append)"| RT
    W -->|"MCP Streamable HTTP"| GW
    TEL & W -.->|"OTLP HTTP"| JG
```

### Implemented Capabilities (`v0.1.0` + `v0.2.0`)

| Pillar | Implemented Capabilities |
| :--- | :--- |
| **1. Exactly-Once Side-Effect Engine & Durable Audit** | Cross-crash `tool_idempotency` lock with TTL reaper closing the Dual-Write Gap; PostgreSQL 16 Event Sourcing with idempotent `(session_id, seq)` append; `SELECT ... FOR UPDATE SKIP LOCKED` queue with monotonically increasing `lease_epoch` fencing; task retries & Dead-Letter Queue (`dead_lettered`); HITL approval suspension (`require_approval`); cross-process `Cancel` propagating to `AbortController` and MCP `notifications/cancelled`; PostgreSQL `LISTEN/NOTIFY` cross-instance SSE fan-out (`P99 ~11ms`); advisory-locked `schema_migrations` (`001..006`). |
| **2. Zero-Secret Action Boundary** | Official MCP Streamable HTTP (`/mcp`) gateway aggregating remote **Streamable HTTP** and local/sandboxed **`stdio`** upstream MCP servers (`<upstream>.<tool>` namespacing); constant-time Bearer/`X-Kepler-Token` authentication and `tenant × agent_id × tool` RBAC; declarative YAML policy (`allow / require_approval / deny`); `credproxy` (`http_proxy` tool) keeping secrets gateway-side with BaseURL binding, 36/36 red-team SSRF/IMDS/open-redirect/path-traversal blocks, and automatic `[REDACTED]` scrubbing across responses and PostgreSQL audit logs. |
| **3. Untrusted MCP Sandbox Pool** | Multi-`Spec` gVisor `runsc` / `runc` Warm Pool (`MinIdle` async replenishment, `MaxTotal` backpressure, dispose-on-release) delivering 10.5x lower gVisor latency for isolating untrusted third-party/community `stdio` MCP servers and `python_exec`; startup & periodic orphan container Reaper (`0` leftovers after `SIGKILL`); Session Workspace lifecycle (`created -> bound -> archived -> deleted`) with symlink-stripping `SyncWorkspace`; OTel pool metrics & `/api/v1/status` visibility. |
| **4. Deterministic Chaos & Verification** | Built-in OpenAI-compatible `kepler-mockllm` (YAML scenarios + deterministic seeded fault injector + Prometheus/OTel); `keplerctl` CLI (`status`, `sessions`, `chaos run`); `internal/chaos` 7-invariant verifier with live PostgreSQL single-lease auditing; unified W3C `traceparent` across Go `keplerd`, upstream MCP, reference workers, and Jaeger flame graphs; single-port React/Vite Console UI hosted at `/`. |

### What's Next (`v0.3.0+` Preview — Planned)

The following capabilities are **planned** and **not yet shipped in `v0.2.0`** (see [docs/ROADMAP.md](docs/ROADMAP.md) for the full roadmap):

- **Local-First Single-Binary Mode (`v0.3.0` Step 1 — Implemented)**: Pure-Go embedded SQLite persistence (`modernc.org/sqlite`, zero CGO, WAL mode) covering runtime, gateway idempotency/audit, and workspaces (passing `storetest` + workspace contract suites) for 5-second solo-developer onboarding with zero external database setup (`~/.kepler/kepler.db`), while retaining PostgreSQL 16 for team and multi-instance HA deployments.
- **Side-Effect Staging Ledger & `keplerctl review` (`v0.3.0` Steps 2–3 — Implemented)**: Upgraded `tool_idempotency` into a full staged transaction ledger (`staged -> approved -> executing -> committed / dropped / compensated`) across `memory`, `sqlite`, and `postgres`, with read-only passthrough vs. conservative external write interception (`readOnlyHint`/`destructiveHint`/`openWorldHint` + HTTP method/domain rules), `/api/v1/ledger/*` single & batch APIs, plus `keplerctl review` (CLI + interactive `-i` TUI) and the Kepler Console **Review** ("Morning Commit") tab for batch-committing or dropping overnight agent actions.
- **Mainstream Harness Drop-In Ecosystem (`v0.4.0` Planned)**: `kepler connect <claude-code | codex | dsh | minimax-code | openclaw>` onboarding CLI, transparent `HTTPS_PROXY` credential/egress interception, first-class `dsh-kepler` plugin for DeepSeek Harness, and optional external `SandboxProvider` adapters (e.g., OpenSandbox).
- **Reference Worker Repositioning (`v0.3.0` Step 4 — Implemented)**: Migrated `Kepler-Harness` into `examples/reference-worker` to make its reference/fixture role explicit in the repository layout.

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
├── examples/
│   └── reference-worker/     # Reference Connect-RPC worker & chaos-testing fixture (former Kepler-Harness)
├── docs/
│   ├── ARCHITECTURE.md       # System architecture, module boundaries, and confirmed ADRs
│   ├── ROADMAP.md            # Delivered baseline and v0.3.0 -> v1.0 roadmap
│   └── reports/              # Reproducible benchmark reports (warm-pool.md, security.md, chaos.md)
└── deploy/
    ├── compose.yaml          # Local PostgreSQL 16 + Jaeger + Mock LLM (+ optional Redis) compose stack
    ├── Dockerfile.mockllm    # Container image for kepler-mockllm
    ├── mockllm/              # Example YAML scenarios for kepler-mockllm
    └── policy.example.yaml   # Example declarative policy, upstreams, principals, and RBAC rules
```

> **Reference Worker / Chaos Fixture**: The TypeScript reference worker lives at [`examples/reference-worker`](examples/reference-worker/README.md) (`apps/worker` is the reference worker entrypoint; `packages/{worker,session-remote,tools-mcp,llm-openai,llm-deepseek,telemetry-otel}` are peripheral protocol adapters). It is used to validate Connect-RPC worker contracts and drive multi-worker `SIGKILL` chaos suites. External coding agents connect directly to `keplerd`'s `/mcp` endpoint without needing `examples/reference-worker`.

---

## Prerequisites

- **Go** `1.22+` (module targets `1.26.0`, verified on `1.27`)
- **Node.js** `24+` (`web/` frontend builds and optional `Kepler-Harness` reference worker)
- **Docker** + **gVisor (`runsc`)** (falls back to `KEPLER_SANDBOX_RUNTIME=runc` if `runsc` is unavailable)
  - Pre-pull the sandbox image: `docker pull python:3.12-alpine`
  - On Windows, WSL2 native Docker + `runsc` is recommended (`KEPLER_DOCKER_CMD="wsl -e docker"`)

---

## Quick Start (`v0.2.0`)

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

Point any MCP Streamable HTTP client (such as Claude Code, Codex, DSH, MiniMax Code, or OpenClaw) at `http://127.0.0.1:8080/mcp`, open **Kepler Console** at `http://127.0.0.1:8080`, and inspect distributed traces in **Jaeger UI** at `http://127.0.0.1:16686`.

### 4. (Optional) Start the Reference Worker (`examples/reference-worker`)

Required only if you want to test Connect-RPC durable task leasing or run the multi-worker chaos suite:

```bash
KEPLER_URL=http://127.0.0.1:8080 \
KEPLER_WORKER_ID=worker-a \
KEPLER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
DEEPSEEK_API_KEY=<your-api-key> \
npm --prefix examples/reference-worker run start:worker
```

> **Keyless local testing with `kepler-mockllm`**: run `go run ./cmd/kepler-mockllm` (default `:8090`) and start reference workers with `LLM_PROVIDER=mock KEPLER_MOCKLLM_URL=http://127.0.0.1:8090/v1`.

---

## Environment Variables Reference

See [.env.example](.env.example) for a ready-to-use local template (`internal/config/config.go` is the source of truth for defaults).

| Variable | Default (`config.go`) | Description |
| :--- | :--- | :--- |
| `KEPLER_INSTANCE_ID` | Hostname / `keplerd-default` | Unique `keplerd` instance ID (used for sandbox orphan Reaper isolation) |
| `KEPLER_HTTP_ADDR` | `127.0.0.1:8080` | Listen address for HTTP / Connect-RPC / MCP / Console |
| `KEPLER_STORE` | `sqlite` (or `postgres` if `KEPLER_DATABASE_URL` is set) | Storage backend: `sqlite`, `postgres`, or `memory` |
| `KEPLER_SQLITE_PATH` | `~/.kepler/kepler.db` | Embedded SQLite database file path (or `:memory:`) when `KEPLER_STORE=sqlite` |
| `KEPLER_NOTIFIER` | `local` | Cross-instance SSE event fan-out driver: `local` or `pg` (`LISTEN/NOTIFY`) |
| `KEPLER_DATABASE_URL` | `postgres://kepler:...@127.0.0.1:5432/kepler?sslmode=disable` | PostgreSQL connection string |
| `KEPLER_LEASE_TTL` | `30s` | Worker task lease timeout |
| `KEPLER_IDEMPOTENCY_TTL` | `2m` (`60s` in `.env.example`) | Gateway `in_progress` tool idempotency lock TTL |
| `KEPLER_DOCKER_CMD` | `docker` | Docker CLI prefix (set `wsl -e docker` on Windows with WSL2 Docker) |
| `KEPLER_SANDBOX_RUNTIME` | `runc` | OCI runtime (`runsc` gVisor recommended) |
| `KEPLER_SANDBOX_IMAGE` | `python:3.12-alpine` | Sandbox image for `python_exec` |
| `KEPLER_SANDBOX_POOL_ENABLED` | `false` (`true` in `.env.example`) | Enable Warm Pool pre-warmed container reuse |
| `KEPLER_SANDBOX_POOL_MIN_IDLE` | `2` | Minimum pre-warmed idle containers per `Spec` bucket |
| `KEPLER_SANDBOX_POOL_MAX_TOTAL` | `8` | Global Warm Pool container cap |
| `KEPLER_WORKSPACE_DIR` | `<os.TempDir>/kepler-workspaces` | Root directory for session-scoped workspaces |
| `KEPLER_POLICY_FILE` | *(empty)* | Path to YAML/JSON policy, upstreams, principals & RBAC config |
| `KEPLER_PROXY_TARGETS` | *(empty)* | JSON array of credential-isolated `http_proxy` (`credproxy`) targets |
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

# 5. Reference worker (examples/reference-worker) unit suite (11 suites)
npm --prefix examples/reference-worker run test
```
