# Kepler

面向生产环境的 **AI Agent 执行与治理基础设施**（Golang 底座 `Kepler` + TypeScript 认知内核 `Kepler-Harness`）。

Kepler 将 AI Agent 运行拆分为两个边界清晰的平面：

- **基础设施控制与执行底座（本仓库 `Kepler`，Go 模块化单体 `keplerd`）**：负责 Durable Runtime 持久化状态机（PostgreSQL Event Sourcing + Lease / Epoch Fencing）、安全 MCP Gateway（工具幂等防重入、凭证隔离代理、自动脱敏、声明式 YAML 策略与全量审计）、强隔离代码执行沙箱（Docker / gVisor `runsc`）、全链路 OpenTelemetry 追踪（Jaeger），以及单端口托管的控制面 Console UI。
- **无状态认知运行节点（配套仓库 `Kepler-Harness`，TypeScript / Cordis）**：负责 LLM 编排与 Agent Loop 执行。通过外围插件（`@kepler/worker`、`@kepler/session-remote`、`@kepler/tools-mcp`、`@kepler/telemetry-otel`）以 Connect-RPC 与 Streamable HTTP MCP 接入 `keplerd`，**不侵入 Agent 内核**，支持任意节点 `kill -9` 后秒级无损接管。

---

## 核心架构（Month-1）

```mermaid
flowchart LR
    UI["Kepler Console (web/dist)\nSessions / Workers / Gateway & Audit"]
    subgraph keplerd["keplerd (Go 模块化单体 :8080)"]
        API["REST + SSE + Static SPA"]
        RT["Durable Runtime\n(Connect-RPC + Lease/Epoch)"]
        GW["MCP Gateway (/mcp)\nPolicy / Idempotency / CredProxy / Audit"]
        TEL["OpenTelemetry (W3C traceparent)"]
    end
    PG[("PostgreSQL 16\nsessions / events / tasks / workers\ntool_idempotency / tool_audit_logs")]
    SB["Docker / gVisor (runsc)\n断网 · 只读根 FS · 降权 · 资源限额"]
    JG["Jaeger UI (:16686)\nOTLP HTTP (:4318)"]
    W1["Harness Worker A (TS)\n无状态 · 可随时 SIGKILL"]
    W2["Harness Worker B (TS)\n热备接管 · Epoch+1"]

    UI <-->|"HTTP / SSE (seq 断线续传)"| API
    API --> RT
    RT <--> PG
    GW <--> PG
    GW --> SB
    W1 & W2 <-->|"Connect-RPC (Acquire/Heartbeat/AppendEvent)"| RT
    W1 & W2 -->|"MCP Streamable HTTP + Idempotency-Key"| GW
    TEL & W1 & W2 -.->|"OTLP HTTP"| JG
```

### Month-1 已交付能力

| 维度 | 核心能力 |
| :--- | :--- |
| **Durable Runtime** | PostgreSQL Event Sourcing、Write-Ahead 事件先落盘、单调递增 `lease_epoch` 栅栏防僵尸 Worker 脑裂、自适应租约续期（`ttl / 3`）、真实多进程 `SIGKILL` 接管恢复 |
| **MCP Gateway & 安全治理** | 官方 MCP Streamable HTTP（`/mcp`）、`python_exec` 沙箱工具、`http_proxy` 凭证隔离代理（SSRF 防护 + 自动 `[REDACTED]` 脱敏）、跨崩溃工具幂等缓存（Dual-Write Gap 零重复副作用）、声明式 YAML 策略（`allow / require_approval / deny`）、全量工具审计 |
| **强隔离沙箱** | 基于 Docker + gVisor `runsc` 用户态内核，强制 `--network=none`、`--read-only`、`--cap-drop=ALL`、`no-new-privileges`、CPU/内存/PID 限额与容器自动清理 |
| **端到端可观测性** | W3C `traceparent` 跨 HTTP → PostgreSQL Task → Connect-RPC → TS Worker（`gen_ai.chat` / `gen_ai.execute_tool`）→ MCP `_meta` → Go Gateway → Sandbox Exec，单一 `trace_id` 汇聚 Jaeger 火焰图 |
| **控制面 Console** | 独立 React + Vite 应用（`web/`），由 `keplerd` 自动托管在根路径 `/`，提供 **Sessions（实时对话 + HITL 审批 + Trace 直达 + PG 事件流）**、**Workers（online/stale 状态）**、**Gateway & Audit** 三大视图 |

---

## 目录结构

```text
Kepler/
├── cmd/keplerd/              # keplerd 主入口与模块化装配（telemetry / runtime / gateway / api）
├── proto/kepler/v1/          # Protobuf 单一事实源（events.proto / runtime.proto）
├── gen/go/kepler/v1/         # buf 生成的 Go Connect-RPC 桩代码
├── migrations/               # PostgreSQL 自动迁移脚本（001_init / 002_gateway / 003_trace）
├── internal/
│   ├── api/                  # REST + SSE 事件流、静态控制台托管、HTTP trace 提取
│   ├── config/               # 环境变量配置加载
│   ├── controlplane/         # 声明式 YAML/JSON 工具治理策略引擎
│   ├── gateway/              # MCP Streamable HTTP 网关、幂等、审计、python_exec 与 http_proxy
│   ├── module/               # 轻量模块生命周期注册表
│   ├── runtime/              # Durable Runtime 状态机（memory / postgres 实现 + 共用测试套）
│   ├── sandbox/              # SandboxProvider 接口与 Docker / gVisor runsc 实现
│   └── telemetry/            # Go OpenTelemetry SDK + W3C traceparent 传播
├── web/                      # Kepler Control Plane 前端（React + Vite + TypeScript）
├── docs/
│   ├── ARCHITECTURE.md       # 系统总体架构、核心模块拆解与 ADR 决策
│   └── ROADMAP.md            # 分阶段开发路线图与已落地状态清单
├── deploy/
│   ├── compose.yaml          # 本地 PostgreSQL 16 + Jaeger（+ 可选 Redis）编排
│   └── policy.example.yaml   # 声明式工具策略示例
├── demo_http_proxy.go        # http_proxy 本地演示上游服务（体验凭证注入、HITL 审批与脱敏）
└── .env.example              # 完整环境变量参考模板
```

配套认知运行节点位于同级目录 `../Kepler-Harness`（`apps/worker` 为托管模式入口，`packages/{worker,session-remote,tools-mcp,telemetry-otel}` 为外围接入插件）。

---

## 环境前提

- **Go** `1.22+`（本机验证版本 `1.27`）
- **Node.js** `24+`（用于 `Kepler-Harness` 原生 TypeScript 运行与 `web/` 前端构建）
- **Docker** + **gVisor (`runsc`)**（用于生产级沙箱隔离；无 `runsc` 时可临时切回 `KEPLER_SANDBOX_RUNTIME=runc`）
  - 提前拉取基础镜像：`docker pull python:3.12-alpine`
  - Windows 用户推荐使用 WSL2 内原生 Docker + `runsc`，并通过 `KEPLER_DOCKER_CMD="wsl -e docker"` 由 Windows 侧 `keplerd.exe` 直接驱动

---

## 快速启动

### 1. 启动 PostgreSQL 16 与 Jaeger

Windows（WSL2 Docker）：

```powershell
wsl -e docker compose -f /mnt/d/Kepler/deploy/compose.yaml --profile core --profile observability up -d
```

Linux / macOS：

```bash
docker compose -f deploy/compose.yaml --profile core --profile observability up -d
```

启动后服务端口：
- PostgreSQL：`127.0.0.1:5432`（`kepler / kepler_dev_password / kepler`）
- Jaeger UI：`http://127.0.0.1:16686`
- Jaeger OTLP HTTP：`http://127.0.0.1:4318`

### 2. 构建控制面前端与 `keplerd`

```powershell
# 构建 Kepler Console 前端产物到 web/dist
npm --prefix web install
npm --prefix web run build

# 编译 keplerd 二进制
go build -o bin\keplerd.exe .\cmd\keplerd   # Linux/macOS 使用 -o bin/keplerd
```

### 3. 启动 `keplerd`（自动托管 Console UI）

PowerShell（Windows + WSL2 gVisor）：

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

Linux / macOS：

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

启动完成后打开浏览器访问：
- **Kepler Control Plane**：`http://127.0.0.1:8080`
- **Jaeger Tracing UI**：`http://127.0.0.1:16686`

> 开发态热更新调试前端时，也可单独执行 `npm --prefix web run dev`（端口 `5174`，Vite 自动代理 `/api`、`/mcp`、`/healthz` 到 `127.0.0.1:8080`）。

### 4. 启动 1～N 个无状态 Harness Worker

在 `../Kepler-Harness` 目录打开 1 个或多个终端（演示故障转移建议开 2 个，分别设置不同的 `KEPLER_WORKER_ID`）：

```powershell
# 终端 1（Worker A）
$env:KEPLER_URL           = "http://127.0.0.1:8080"
$env:KEPLER_WORKER_ID     = "worker-a"
$env:KEPLER_OTLP_ENDPOINT = "http://127.0.0.1:4318"
$env:DEEPSEEK_API_KEY     = "<你的 API Key>"
npm --prefix ..\Kepler-Harness run start:worker

# 终端 2（Worker B，热备接管节点）
$env:KEPLER_URL           = "http://127.0.0.1:8080"
$env:KEPLER_WORKER_ID     = "worker-b"
$env:KEPLER_OTLP_ENDPOINT = "http://127.0.0.1:4318"
$env:DEEPSEEK_API_KEY     = "<你的 API Key>"
npm --prefix ..\Kepler-Harness run start:worker
```

---

## 环境变量参考

### `keplerd`（见 [.env.example](.env.example)）

| 变量名 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `KEPLER_HTTP_ADDR` | `127.0.0.1:8080` | HTTP / Connect-RPC / MCP / Console 监听地址 |
| `KEPLER_STORE` | `postgres` | 存储后端：`postgres` 或 `memory` |
| `KEPLER_DATABASE_URL` | `postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable` | PostgreSQL 连接串 |
| `KEPLER_LEASE_TTL` | `30s` | Worker 任务租约超时时长（支持 `2s` / `10s` / `30s`） |
| `KEPLER_DOCKER_CMD` | `docker` | Docker CLI 前缀（Windows 调 WSL2 时填 `wsl -e docker`） |
| `KEPLER_SANDBOX_RUNTIME` | `runc` | OCI 运行时（推荐生产/演示使用 `runsc` gVisor） |
| `KEPLER_SANDBOX_IMAGE` | `python:3.12-alpine` | `python_exec` 沙箱镜像 |
| `KEPLER_POLICY_FILE` | *(空)* | YAML/JSON 工具治理策略文件路径（参考 `deploy/policy.example.yaml`） |
| `KEPLER_PROXY_TARGETS` | *(空)* | 凭证代理目标 JSON 数组（注入 `Authorization` 并自动对输出与审计脱敏） |
| `KEPLER_OTLP_ENDPOINT` | *(空)* | OTLP HTTP 上报地址（如 `http://127.0.0.1:4318`；留空仅本地生成 traceparent） |
| `KEPLER_JAEGER_UI_URL` | `http://127.0.0.1:16686` | Console 顶部及 Session Trace 按钮跳转地址 |
| `KEPLER_WEB_DIST` | `web/dist` | Console 静态文件构建目录 |

### `Kepler-Harness` Worker（`apps/worker/src/main.ts`）

| 变量名 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `KEPLER_URL` | `http://127.0.0.1:8080` | 目标 `keplerd` 地址 |
| `KEPLER_WORKER_ID` | 自动生成 | Worker 唯一标识 |
| `KEPLER_CAPABILITIES` | `default` | 逗号分隔的能力标签 |
| `KEPLER_MCP_ENABLED` | `true` | 是否自动挂载 `@kepler/tools-mcp` 发现并注册网关工具 |
| `KEPLER_MCP_URL` | `${KEPLER_URL}/mcp` | MCP Streamable HTTP 端点 |
| `KEPLER_OTLP_ENDPOINT` | *(空)* | OTLP HTTP 导出地址（与 `keplerd` 指向同一 Jaeger 即汇入同一火焰图） |
| `DEEPSEEK_API_KEY` | *(必填)* | DeepSeek 模型密钥（另支持 `DEEPSEEK_BASE_URL` / `DEEPSEEK_MODEL`） |

---

## Month-1 现场演示剧本（5 分钟完整走查）

1. **查看在线集群与治理策略**：打开 `http://127.0.0.1:8080`，确认 **Workers** 页签中 `worker-a`、`worker-b` 均为 `online`，**Gateway & Audit** 页签展示 `python_exec (allow)` 与 `http_proxy (require_approval)`。
2. **gVisor 沙箱隔离执行**：在 **Sessions** 新建会话，要求 Agent 用 Python 计算数据并尝试访问外网或写 `/etc`；观察 `python_exec` 正常产出计算结果，同时断网与只读根文件系统拦截生效。
3. **高危工具 HITL 审批与凭证脱敏**：另开终端运行 `go run demo_http_proxy.go` 启动本地模拟上游服务，并按其打印的 `KEPLER_PROXY_TARGETS` 环境变量启动 `keplerd`；在 Console 发送其提示的查询/扣费指令，触发 `http_proxy` 后会话自动挂起为 `waiting_approval`，点击 **批准继续**，随后在回复与 **Gateway & Audit** 中确认真实密钥仅在网关注入、输出与审计均已自动替换为 `[REDACTED]`。
4. **真多 Worker `kill -9` 宕机接管**：调短 `KEPLER_LEASE_TTL=5s` 后执行长任务，在 `worker-a` 执行途中强杀其进程；观察 **Workers** 视图中 `worker-a` 转为 `stale`，**Sessions** 顶部 `epoch` 从 `1` 升至 `2` 且 `activeWorkerId` 切换为 `worker-b`，任务无损续跑完成且已执行工具命中 PG 幂等缓存（零重复副作用）。
5. **跨语言全链路追踪火焰图**：点击 Session 顶部 `Trace <id> ↗` 直达 Jaeger，查看单条 `trace_id` 下串联 `keplerd`（HTTP / Task / MCP Gateway / Sandbox）与 `kepler-harness-worker`（`gen_ai.chat` / `gen_ai.execute_tool`）的完整父子 Span。

---

## 自动化测试与端到端验收矩阵

### 1. Go 单元测试与真实底座集成测试

```powershell
# 纯单元测试（无需外部依赖）
go test ./...

# 全量真实集成测试（PostgreSQL 16 + gVisor runsc + Jaeger OTLP）
$env:KEPLER_TEST_DATABASE_URL    = "postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable"
$env:KEPLER_TEST_DOCKER_CMD      = "wsl -e docker"
$env:KEPLER_TEST_SANDBOX_RUNTIME = "runsc"
$env:KEPLER_TEST_OTLP_ENDPOINT   = "http://127.0.0.1:4318"
go test -count=1 ./...
```

### 2. 跨仓库端到端验收（`../Kepler-Harness`）

确保 PostgreSQL + Jaeger 已启动且已编译 `bin/keplerd.exe`：

```powershell
# 1) Harness 内核与所有插件单元测试（11 suites）
npm --prefix ..\Kepler-Harness run test

# 2) W2 跨语言 Durable Runtime E2E（PG + keplerd + TS Worker + SSE 续传 + HITL + 僵尸 Epoch 拒绝）
npm --prefix ..\Kepler-Harness run test:e2e

# 3) W3+W4 安全与追踪 E2E（gVisor runsc 沙箱逃逸拦截 + 凭证代理脱敏 + 审计 + 幂等 + Jaeger 跨语言 Trace）
$env:KEPLER_OTLP_ENDPOINT = "http://127.0.0.1:4318"
npm --prefix ..\Kepler-Harness run test:e2e:w3

# 4) W4 真实多进程 Worker SIGKILL 宕机接管与 Dual-Write-Gap 零重复扣费 E2E
npm --prefix ..\Kepler-Harness run test:e2e:failover
```
