# Kepler Reference Worker & Chaos Fixture

> **Role**: Strictly a **reference Connect-RPC worker & chaos-testing fixture** — **NOT** a competing AI coding agent or required runtime.

Mainstream AI coding agents (**Claude Code, Codex, DeepSeek Harness (DSH), MiniMax Code, OpenClaw**) connect directly to `keplerd` over standard **MCP Streamable HTTP (`/mcp`)** and **Credential Proxy (`credproxy`)** without needing this directory.

This TypeScript workspace (migrated from the former companion repository `Kepler-Harness` in `v0.3.0`, with the standalone chat UI and HTTP server removed) exists for two specific engineering purposes:

1. **Cross-Language Protocol Verification**: Validates `proto/kepler/v1/` Connect-RPC task leasing (`AcquireTask` / `RenewLease` / `AppendEvents`), SSE resume, HITL suspension, and W3C `traceparent` propagation.
2. **Chaos Testing Fixture**: Drives multi-worker `SIGKILL` chaos suites via `keplerctl chaos run` (`apps/worker/src/main.ts`).

## Usage

Requires **Node.js 24+** (runs `.ts` files directly via native TypeScript type stripping — no build step needed).

```bash
# Install dependencies
npm --prefix examples/reference-worker ci

# Run the reference worker unit suites
npm --prefix examples/reference-worker run test

# Start a single reference worker against local keplerd (with kepler-mockllm)
KEPLER_URL=http://127.0.0.1:8080 \
KEPLER_WORKER_ID=worker-a \
LLM_PROVIDER=mock \
KEPLER_MOCKLLM_URL=http://127.0.0.1:8090/v1 \
npm --prefix examples/reference-worker run start:worker
```

## Maintenance Invariants

When fixing bugs or syncing protocol updates in this fixture, preserve these invariants (repo-wide rules live in the root [AGENT.md](../../AGENT.md)):

1. **Node 24 Native Type Stripping**: Avoid non-erasable TypeScript syntax (`enum`, parameter properties like `constructor(private x: number)`, runtime `namespace`). Keep explicit `.ts` extensions on internal relative imports and `.js` extensions when importing `packages/protocol/src/gen/*`.
2. **Do Not Hand-Edit Generated Stubs**: `packages/protocol/src/gen/kepler/v1/*` is generated from `proto/kepler/v1/` via `buf generate --template buf.gen.ts.yaml` at the repository root.
3. **Strict Write-Ahead Ordering**: `session.append()` must succeed through `ctx.waterfall('session/persist', ...)` before mutating in-memory logs or triggering side-effecting tool calls.
4. **Idempotent `AgentLoop.resume()` & Fencing Exit**: `resume()` must safely resume from any persisted event boundary (skipping already persisted `tool-result` entries). When `keplerd` returns `Code.FailedPrecondition` (stale lease epoch), the worker must abort its local `AbortController` and exit silently without calling `failTask`.
5. **Clean Cordis Scope Teardown**: Bind all timers, registrations, and polling loops via `ctx.effect(() => cleanup)` so `app.fiber.dispose()` leaves zero leaked resources.
