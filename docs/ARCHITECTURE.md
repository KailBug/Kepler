# Kepler：面向 AI Agent 的持久化工具执行与安全沙箱内核

> **项目定位**：**Durable Action & Sandbox Runtime for AI Agents** —— 让任何 AI Agent 的代码执行与 MCP 工具调用具备**强隔离（gVisor）、亚百毫秒预热、零明文密钥、跨崩溃恰好执行一次（Exactly-once）、可挂起审批与工作区时光回滚**的生产级底层原语。

> **生态位与边界（Sharp Horizontal Primitive）**：Kepler 拒绝做大包大揽的“全栈拼盘式 Agent 平台”，而是卡位现代开源 Agent 基础设施栈中的 **行动与执行层（Action & Execution Layer）** —— 与 **OpenViking**（上下文/记忆层）、**PageIndex**（检索层）、**Langfuse**（观测与评测层）等横向标准件**正交并列、通过标准协议（MCP / OTLP）互操作**。既支持 Claude Code、Codex、Cursor、LangGraph 等任意外部 Agent **30 秒零改造通过 MCP 接入**，也提供官方轻量级参考执行内核 **`Kepler-Harness`（TypeScript Worker SDK）** 支撑 7×24 小时分布式后台长任务。

---

## 1. 背景与核心痛点 (Why Kepler?)

当 AI Agent 从本地玩具走向真实生产与多工具协同时，**行动与执行层（Action Execution）** 暴露出三大最致命的工程鸿沟：

1. **不可信代码与第三方 MCP 工具在宿主机裸奔**：Agent 生成的代码或社区 `npx / uvx` MCP Server 直接在宿主环境运行，一旦遭遇恶意代码、死循环、Fork 炸弹、供应链投毒或 Prompt 注入，极易导致容器逃逸、内网扫描与整机明文 API Key 泄露；而传统冷启动强隔离沙箱又往往有秒级延迟。
2. **长周期执行易中断且外部副作用无法保证“恰好一次”**：多步工具执行与后台任务随时可能遭遇进程重启、OOM、`kill -9` 或模型 API 429 抖动。缺乏持久化事件溯源、租约栅栏（Fencing）与跨崩溃工具幂等锁时，要么前功尽弃，要么在重试中造成重复扣费、重复写库、重复发通知等灾难性双写故障（Dual-Write Gap）。
3. **执行内核（Harness）与底层基础设施紧耦合**：很多框架把 Agent 推理循环、审批挂起（HITL）、工具鉴权、沙箱生命周期与状态持久化揉死在同一进程内，既无法让外部现成 Agent 低成本复用安全底座，也无法在不入侵推理内核的前提下实现跨节点故障热迁移与时光回滚（Time-Travel Replay）。

---

## 2. 系统总体架构 (Architecture Overview)

系统严格遵循 **外部 Agent 无侵入接入（Harness-Agnostic）** 与 **控制/持久面 vs. 隔离执行面分离** 的设计：

```mermaid
flowchart TB
    subgraph Clients["接入层：任意外部 Agent 或托管 Worker"]
        BYO["外部 BYO MCP Clients\nClaude Code · Codex · Cursor · LangGraph"]
        HW["Kepler-Harness Worker SDK (TypeScript)\n无侵入推理循环 · 事件重放 · HITL 挂起恢复"]
        UI["Kepler Console (React + Vite)\nSessions · Workers · Gateway & Audit · Time-Travel"]
    end

    subgraph Kepler["keplerd 核心底座 (Golang Modular Monolith / Multi-Instance)"]
        API["统一接入面\nREST + SSE (seq 续传) · Connect-RPC · Streamable HTTP /mcp"]
        RT["Durable Runtime (持久化状态机)\nEvent Sourcing · SKIP LOCKED 调度\nLease / Epoch Fencing · Cancel 贯通"]
        GW["MCP Security Gateway (工具治理与安全总闸)\nYAML Policy & RBAC · HITL 审批拦截\n凭证隔离注入 & 域名白名单出网代理\n跨崩溃工具幂等锁 · 全量脱敏审计"]
        SB["Sandbox & Workspace Engine (隔离执行引擎)\nSandboxProvider · gVisor Warm Pool & Reaper\nEngine Socket + kepler-execd 流式执行\nTime-Travel Workspace 快照与回滚"]
    end

    subgraph Storage["存储与隔离运行时"]
        DB[("PostgreSQL 16 (生产集群)\n或 SQLite / Memory (单二进制秒起)")]
        GV["gVisor (runsc) / Docker 隔离池\n受控运行 python_exec 与沙箱化第三方 stdio MCP"]
    end

    subgraph Peers["正交生态协同 (标准协议对接，非内置耦合)"]
        OTEL["Jaeger / Langfuse\n(OpenTelemetry OTLP)"]
        CTX["OpenViking / PageIndex / 业务 MCP\n(作为上游 MCP Server 受控纳管)"]
    end

    UI <-->|"HTTP / SSE"| API
    BYO -->|"MCP Streamable HTTP"| API
    HW <-->|"Connect-RPC + MCP"| API
    API --> RT & GW
    RT <--> DB
    GW <--> DB
    GW --> SB
    SB --> GV
    GW -.->|"受控代理 / 沙箱托管"| CTX
    RT & GW & SB & HW -.->|"W3C traceparent / OTLP"| OTEL
```

### 双仓协同设计 (Dual-Repo Synergy)

- **`Kepler`（本仓库，Golang 核心底座）**：对外主打的独立开源基础设施单品。负责持久化状态机、分布式租约调度、MCP 安全网关、第三方 MCP 沙箱化托管、gVisor Warm Pool 及时间旅行工作区快照。支持单二进制零依赖秒起，也支持基于 PostgreSQL 的多实例水平扩展。
- **`Kepler-Harness`（配套仓库，TypeScript 微内核与官方 Worker SDK）**：对标 Temporal TS Worker SDK 的定位。自身是一个干净解耦的 Agent 推理微内核（可本地独立运行），通过外围插件（`@kepler/worker`、`@kepler/session-remote`、`@kepler/tools-mcp`、`@kepler/telemetry-otel`）零侵入接入 `keplerd`，用于完整验证和展示 **Production Harness × Durable Runtime** 的边界契约设计。

---

## 3. 核心模块拆解 (Core Modules)

### 模块一：Durable Runtime（持久化执行状态机 — 核心深水区一）

借鉴 **Durable Execution（Temporal / Restate）** 思想，确保“执行节点随时可被 `kill -9`，任务进度永不丢失、外部副作用永不重复”：

- **事件溯源状态模型**：定义标准化的 `Session`、`Turn`、`Event`（不可变追加日志）、`Task`（含重试与死信队列）与 `Workspace` 状态机。
- **无锁竞争调度与脑裂防护**：基于 PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED`、自适应心跳续租与单调递增 **`lease_epoch` 栅栏（Fencing）**，彻底阻断僵尸 Worker 假死写回导致的脑裂。
- **跨崩溃幂等与端到端取消**：通过 `tool_idempotency` 表（含悬挂 `in_progress` 锁超时接管）闭合外部副作用已执行但事件未落盘的 Dual-Write Gap；支持用户 `Cancel` 信号跨进程直达 Worker `AbortController` 与 MCP `notifications/cancelled`。
- **可插拔多实例事件广播**：抽象 `runtime.Notifier`，支持单机内存广播与多 `keplerd` 实例共享的 PostgreSQL `LISTEN/NOTIFY`（实测跨实例 SSE P99 `~11ms`，含断线重连补偿）。

### 模块二：MCP Security Gateway（工具安全总闸与沙箱化托管 — 核心深水区二）

为自有工具和第三方 MCP 生态提供零信任安全执行边界：

- **上游 MCP 统一收口与沙箱化托管**：聚合内置工具、远程 Streamable HTTP MCP 与本地 `stdio` MCP Server；支持**将不可信的第三方 `stdio` MCP Server 直接关进 gVisor 沙箱运行**，从根源隔离供应链风险。
- **凭证隔离与域名白名单出网代理（Credential & Egress Proxy）**：API Key、Bearer Token 与委托 OAuth 凭证统一托管在网关层，**Agent、Prompt 与沙箱内部永远接触不到明文密钥**；沙箱默认彻底断网，受控场景仅允许经网关侧域名白名单 + SSRF 防护 + 凭证自动注入安全出网，响应与审计自动执行 `[REDACTED]` 脱敏。
- **细粒度策略、RBAC 与 HITL 审批**：声明式 YAML 策略引擎结合租户/`agentId` 身份实现 `allow / require_approval / deny` 分级治理；高危写操作自动挂起会话等待人工批准，所有调用全量落盘审计日志。

### 模块三：Secure Sandbox, Warm Pool & Time-Travel Workspace（强隔离执行面 — 核心深水区三）

在极致安全隔离的前提下，把代码执行与工作区状态管理压到原生交互级体验：

- **`SandboxProvider` 与 gVisor Warm Pool**：解耦底层容器/微虚机技术，默认基于 **Docker + gVisor (`runsc`)** 用户态内核，叠加 `--network=none`、`--read-only`、`--cap-drop=ALL`、`no-new-privileges`、非 `root` 用户、最小 `seccomp` 与 cgroups/ulimit 配额；多桶 Warm Pool + 孤儿容器自愈 Reaper 将 gVisor 端到端执行延迟从 `1.15s` 压降至 `~110ms`（**10.5x 提速**，`Acquire P50 = 0ms`，强杀重启 `0` 残留）。
- **去 CLI 执行面（Engine Socket & `kepler-execd`）**：由早期 CLI 调用演进为直连 Docker Engine Unix Socket API 与容器内轻量常驻代理 `kepler-execd`，支持实时流式 `stdout/stderr`、毫秒级进程组强杀及 Session 级有状态容器租约。
- **Time-Travel Workspace（事件与文件联动快照回滚）**：将 Session Workspace 的双向增量文件快照与会话事件流序号 `seq` 绑定，支持一键把 Agent 对话上下文与沙箱文件系统同时 **Rewind（时光回滚）** 到任意历史步骤重放或分叉排障。

### 模块四：Reference Harness Kernel, Console & OpenTelemetry（参考内核与全链路观测）

- **解耦微内核（`Kepler-Harness`）**：将 Model Adapter（含通用 OpenAI-Compatible 容错流式适配与 DeepSeek 预设）、Agent Loop、Tool Dispatcher、HITL 挂起恢复与 Telemetry Hooks 正交解耦。
- **供应商中立全链路追踪**：全栈遵循 OpenTelemetry 规范，W3C `traceparent` 贯穿 `HTTP/Console -> PG Task -> Connect-RPC -> TS Worker -> MCP _meta -> Go Gateway -> Sandbox Exec`，单条 `trace_id` 即可在 Jaeger（或任意兼容 OTLP 的外部平台如 Langfuse）完整还原火焰图，同时导出 Warm Pool 与网关核心 OTel Metrics。
- **单端口托管控制台（`web/`）**：内嵌于 `keplerd` 的轻量运维与调试视图，聚焦实时会话审批、Worker 租约/故障接管监控、Warm Pool 水位、工作区快照时间线与网关审计查询。

---

## 4. 技术选型与架构决策 (Tech Stack & ADRs)

| 层级 / 模块 | 确定选型 | 核心决策理由 (Why) |
| :--- | :--- | :--- |
| **核心底座 (`Kepler`)** | **Golang** | 云原生与容器运行时原生语言，高并发调度、网络代理（MCP Gateway）、Engine Socket 通信与单二进制分发体验极佳。 |
| **参考执行内核 (`Kepler-Harness`)** | **TypeScript + Zod** | MCP 官方 SDK 第一梯队生态，流式事件与 Schema 校验自然，同时实战验证跨语言异构 Agent 纳管契约。 |
| **持久化与分布式队列** | **PostgreSQL 16**（生产）/ **SQLite & Memory**（单机秒起） | 生产环境依托 PG 强 ACID、Append-only `events`、`SKIP LOCKED` 与 `LISTEN/NOTIFY` 一站式支撑高可用 Durable Runtime；轻量模式支持单二进制零依赖开箱即用。 |
| **安全沙箱与执行面** | **Docker + gVisor (`runsc`) + Warm Pool + `kepler-execd`** | 无需嵌套 KVM 即可提供用户态内核隔离；叠加自研多桶预热池、Reaper 与容器内轻量执行代理兼顾安全性与百毫秒级响应。 |
| **跨语言与工具协议** | **Connect-RPC (protobuf) + MCP** | `.proto` 单一事实源保证 Go/TS 严格契约；对外暴露标准 MCP Streamable HTTP，让任意第三方 Agent 零改造接入。 |
| **可观测性** | **OpenTelemetry (OTLP Traces & Metrics) + Jaeger** | 开放标准不绑定单一厂商，既能本地一键看 Jaeger 火焰图，也可零代码改动转发至 Langfuse / Prometheus / Grafana。 |
| **控制台与调试前端** | **Vite + React（双端独立，协议同源）** | Harness 前端聚焦 1 对 1 对话；Kepler Console 聚焦 1 对 N 运行时治理、审批、沙箱水位与审计。 |

### 已确认架构决策 (Confirmed ADRs)

1. **ADR-1｜Worker Pull + 状态外置**：采用「Worker 领任务 + Harness 跑循环 + Go 端存状态」模式。Harness 内核零侵入切换独立/托管模式；Go Runtime 统一掌管任务队列、Lease/Epoch 栅栏与事件溯源。
2. **ADR-2｜命令与事件流读写分离**：内部采用 Connect-RPC + protobuf；用户面采用 REST 提交命令与 SSE 订阅事件流（支持 `seq / Last-Event-ID` 断线续传）分离语义。
3. **ADR-3｜协议单一事实源**：所有 `.proto` 定义统一维护于 `Kepler` 主仓库（`proto/kepler/v1/`），`Kepler-Harness` 按需生成客户端桩代码。
4. **ADR-4｜双端前端独立、事件语义同源**：Harness 前端与 Kepler Console 独立构建部署，不强耦合跨仓 UI 组件，共享同一套 `SessionEvent` 与 SSE 续传语义。
5. **ADR-5｜深水区聚焦执行层**：拒绝堆砌低代码页面或拼盘式业务功能，所有研发预算集中投入 **Durable Runtime**、**MCP Security Gateway** 与 **gVisor Sandbox & Time-Travel Workspace** 三大硬核基础设施模块。
6. **ADR-6｜横向单层原语边界（正交互操作，拒绝全家桶膨胀）**：Kepler 不内置上下文数据库（如 OpenViking）、RAG 引擎（如 PageIndex）或评测门禁平台（如 Langfuse），也不强绑单一 Agent 框架；所有外部能力一律通过标准 **MCP**（作为受控上游工具）或 **OpenTelemetry OTLP**（作为遥测导出目标）正交组合。

---

## 5. 本地开发环境与零成本压测方案 (Local Dev & Testing)

项目支持在**单机开发环境（Linux / macOS / Windows WSL2）**零云成本完成全链路开发、安全攻防回归与高并发混沌压测：

1. **原生 Docker + gVisor 沙箱环境**：在 Linux 或开启 `systemd` 的 WSL2 中安装原生 `docker-ce` 与 `runsc`，以轻量镜像（如 `python:3.12-alpine`）实测沙箱隔离、多桶 Warm Pool 与孤儿容器 Reaper。
2. **按需编排（Docker Compose Profiles）**：
   - `core` profile：PostgreSQL 16 状态与审计底座；
   - `observability` profile：Jaeger（UI `:16686` + OTLP HTTP `:4318`）；
   - `mockllm` profile：容器化 `kepler-mockllm` 确定性压测与演示服务。
3. **内置 Mock LLM 混沌与性能压测利器（`cmd/kepler-mockllm`）**：
   - 原生 Go 实现的 OpenAI 兼容流式服务，支持 YAML 剧本驱动多步 Tool Call，以及按固定随机种子确定性注入延迟、429 限流、断流与畸形 JSON。
   - **工程价值**：以 **0 API 费用**在本地复现 50+ 并发长任务随机 `kill -9` 混沌容错测试、免 API Key 开源交互式演示，以及沙箱执行面吞吐基准测试。

---

## 6. 渐进式演进路线 (Roadmap Overview)

完整的历史交付基线与 **未来 7 个月四阶段开发主线** 详见 **[docs/ROADMAP.md](./ROADMAP.md)**：

- **已交付基线（Month-1 & Month-2 W1–W4）**：全链路 MVP（`v0.1.0-month1`）、边界状态机与取消贯通、Go Mock LLM 与通用 OpenAI 适配器、PG `LISTEN/NOTIFY` 多实例水平扩展、gVisor Warm Pool（10.5x 提速）与 Session Workspace 状态机均已落地实测。
- **Stage 1（第 1 个月）**：收官 Month-2（上游 `stdio`/HTTP MCP 代理、租户 RBAC、安全攻防测试集、50+ 并发 `kill -9` 混沌压测报告 `chaos.md`），发布 `v0.2.0`。
- **Stage 2（第 2–3 个月）**：打造两项深水区标志性特性 —— **执行面去 CLI 化 + 事件与工作区联动时光回滚（Time-Travel Workspace）**，以及 **第三方 MCP 沙箱化托管 + 域名白名单出网代理**，发布 `v0.3.0`。
- **Stage 3（第 4–5 个月）**：极致开发者体验与开源破圈 —— 单二进制零依赖秒起、`keplerctl init` 一键接入 Claude Code / Codex / Cursor、免 Key 攻防/容错演示、README 与深度技术长文发布（`v0.4.0` / `v1.0-rc`）。
- **Stage 4（第 6–7 个月）**：社区真实反馈迭代、与 Langfuse / OpenViking 等正交工具的 5 分钟组合配方（Recipes）及 `v1.0.0` 稳定版收敛。
- **远期归档探索**：面向大规模强化学习采样的扩展构想已封存归档于 [docs/Agentic-RL-Rollout-Infra.md](./Agentic-RL-Rollout-Infra.md)，不纳入当前主线。
