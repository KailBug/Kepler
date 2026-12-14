# Kepler：面向 AI Coding Agents 的外部副作用账本与事务化行动平面

> **核心定位**：**The Side-Effect Ledger & Transactional Action Plane for AI Coding Agents**
>
> *Kepler 是外部副作用的 Git 暂存区（Staging Area）与恰好一次（Exactly-Once）事务层。*

Kepler 位于主流 AI Coding Agents —— 包括 **Claude Code、Codex、DeepSeek Harness (DSH)、MiniMax Code、OpenClaw** 的**下方与旁侧**，在不要求任何 Agent 重写自身推理循环的前提下，为所有**外部副作用（External Side Effects）**建立有状态的事务边界、零明文凭证隔离与不可信 MCP 工具沙箱防护。

---

## 1. 系统边界与设计哲学 (Action Plane & Side-Effect Boundary)

### 1.1 什么是“外部副作用”？

当编码 Agent 长时间自主运行（如过夜任务）或跨多套 Harness 协同作业时，本地文件系统与外部世界存在本质不对称：

- **本地文件变更（可廉价撤销）**：工作区代码改动可以通过 `git reset` 或 `LayerFS rewind` 瞬间回滚。
- **外部副作用（不可逆状态变更）**：任何修改本地工作区/沙箱之外状态、无法靠本地文件回退消除的操作 —— 例如 `git push`、PR 创建/合并、远程数据库写入、云/Kubernetes 资源变更、Slack/邮件通知、付费外部 API 调用、IAM/密钥修改。
- **只读外部查询（零摩擦直通）**：对外部系统的只读查询（如检索文档、读取 Issue、拉取上下文）不产生外部状态变更，应无暂存摩擦直接放行。

Kepler 专注守住**不可逆外部副作用边界**，解决三类高频生产故障：
1. **明文密钥暴露**：API Key 与云凭证直接注入 Agent 进程或第三方 `stdio` MCP Server，一旦遭遇 Prompt 注入、输出回显或 SSRF/IMDS 攻击即发生泄露。
2. **崩溃/压缩/切换 Harness 后的副作用双写（Dual-Write Gap）**：进程 `SIGKILL`、上下文压缩、网络超时重试或中途切换 Coding Agent，极易导致重复写库、重复发通知、重复扣费或重复建 PR。
3. **跨 Harness 缺乏统一暂存与审批边界**：不同 Coding Agent 各自维护分散的临时权限提示，缺少跨 Agent 共享的持久化账本、租户级 RBAC 与面向不可逆写操作的批量审查提交闸门。

### 1.2 两项核心叙事与边界减法

1. **`Kepler-Harness` 定位为参考 Worker 与混沌测试夹具（非必选运行时）**：
   - Kepler 的主接入面是标准 **MCP Streamable HTTP (`/mcp`)** 与 **凭证代理 (`credproxy`)**，任何外部 Coding Agent 均可直接接入，无需引入 `Kepler-Harness`。
   - 配套 TypeScript 工作区 `examples/reference-worker`（原 `../Kepler-Harness`，已于 `v0.3.0` 迁入本仓）仅承担 **reference worker & chaos-testing fixture** 角色（用于端到端验证 Connect-RPC 任务租约/事件重放契约，并驱动 50–60 并发 `SIGKILL` 混沌压测），不与主流 Coding Agent 竞争。
2. **gVisor Warm Pool 收敛为不可信 MCP / 工具执行沙箱池（非通用云代码沙箱）**：
   - 内置的多 `Spec` gVisor (`runsc`) / `runc` 预热池聚焦于隔离**不可信的第三方/社区 `stdio` MCP Server** 与高风险工具调用（`python_exec`），不与通用云端代码执行沙箱厂商正面竞争。

### 1.3 正交基础设施生态栈矩阵 (Orthogonal Agent Infra Stack)

| 层级 | 品类代表组件 | 核心职责 | 与 Kepler 的正交关系 |
| :--- | :--- | :--- | :--- |
| **长周期目标与工作流编排** | **LoopX**、**Temporal** | 长周期目标控制面与内部任务状态编排 | **互补**：管理内部流程“何时推进”，不负责外部副作用事务语义与凭证边界。 |
| **上下文与文档检索** | **OpenViking**、**PageIndex** | 上下文数据库与文档索引（*Agent 知道什么*） | **正交**：作为只读上游 MCP Server 挂载在 Kepler 后方，零暂存摩擦放行。 |
| **本地工作区文件系统** | **LayerFS** | 本地工作区 CoW 分支与瞬时回滚 | **互补**：LayerFS 管可回滚的本地文件；Kepler 管不可回滚的外部副作用。 |
| **通用算力隔离** | **OpenSandbox**、**E2B**、**Modal** | 通用多语言云端代码执行沙箱（*不可信代码在哪跑*） | **互补**：Kepler 将内置 gVisor 池聚焦于隔离不可信第三方 MCP 工具，并在 `v0.4.0` 规划外部 `SandboxProvider` 适配。 |
| **事后观测与评测** | **Langfuse** | 事后 Trace 分析与效果评测（*事后发生了什么*） | **正交**：Kepler 输出标准 W3C `traceparent` 与 OTLP Telemetry，无厂商绑定。 |
| **无状态 MCP 路由与密钥库** | **agentgateway**、**Docker MCP Gateway**、**Infisical Agent Vault** | 无状态 MCP 转发、容器化与凭证代发 | **Kepler 核心差异点在于有状态事务语义**：已落地（`v0.2.0`）跨崩溃/跨调用 Exactly-Once 幂等锁、HITL 挂起与全量审计；规划中（`v0.3.0`）Side-Effect Staging/Dry-Run 账本与人工批量提交闸门，并内置零明文凭证注入与 gVisor MCP 隔离防线。 |

---

## 2. 系统总体架构 (Architecture Overview)

系统严格遵循 **Harness 无关接入（Harness-Agnostic）** 与 **事务控制面 vs. 隔离执行面分离** 原则。下图明确区分 **`v0.2.0` 已实现组件** 与 **`v0.3.0+` 规划扩展**：

```mermaid
flowchart TB
    subgraph Clients["接入层：主流 Coding Agents 与控制面"]
        CA["外部 Coding Agents (主接入面)\nClaude Code · Codex · DSH\nMiniMax Code · OpenClaw"]
        UI["Kepler Console (web/dist) & keplerctl\nSessions · Workers · Gateway & Audit"]
        HW["examples/reference-worker (TS)\nReference Worker & Chaos Fixture\n(非必选，仅作契约参考与混沌夹具)"]
    end

    subgraph Kepler["keplerd 行动平面 (Golang Modular Monolith / 1..N 实例)"]
        API["统一接入面 (internal/api)\nMCP Streamable HTTP (/mcp) · REST + SSE (seq 续传) · Connect-RPC"]
        RT["持久化事务引擎 (internal/runtime)\nEvent Sourcing · SKIP LOCKED · Lease/Epoch Fencing\nRetry/DLQ · 跨进程 Cancel · PG LISTEN/NOTIFY"]
        GW["零明文行动边界 (internal/gateway + internal/controlplane)\nYAML Policy & RBAC · HITL 挂起 · tool_idempotency 锁\ncredproxy (http_proxy SSRF/IMDS/脱敏) · 上游 HTTP/stdio MCP\n[v0.3.0 Planned: Side-Effect Staging Ledger & 透明 HTTPS_PROXY]"]
        SB["不可信 MCP / 工具沙箱池 (internal/sandbox + internal/workspace)\nSandboxProvider · gVisor runsc/runc Warm Pool & Reaper\nSession Workspace & 防符号链接逃逸 SyncWorkspace"]
    end

    subgraph Storage["存储与隔离运行时"]
        DB[("PostgreSQL 16 (生产集群 — 已实现)\nMemory (测试 — 已实现)\n[v0.3.0 Planned: Embedded SQLite 本地单二进制]")]
        GV["gVisor (runsc) / Docker 隔离池\n隔离不可信第三方 stdio MCP 与 python_exec"]
    end

    subgraph Peers["正交生态协同 (标准协议对接)"]
        OTEL["Jaeger / Langfuse\n(W3C traceparent / OTLP)"]
        EXT["外部系统与上游 MCP\n只读上下文 (OpenViking/PageIndex) · 外部写目标 API"]
    end

    CA -->|"MCP Streamable HTTP (/mcp)"| API
    UI <-->|"HTTP / SSE"| API
    HW <-->|"Connect-RPC + MCP (参考/压测)"| API
    API --> RT & GW
    RT & GW <--> DB
    GW --> SB
    SB --> GV
    GW -.->|"策略/凭证受控代理"| EXT
    RT & GW & SB & HW -.->|"OTLP HTTP"| OTEL
```

---

## 3. 已实现核心模块拆解 (`v0.1.0` + `v0.2.0` — Implemented)

以下模块均已在当前代码库中落地并通过对应单元、集成、红蓝安全或混沌回归测试：

### 3.1 `internal/runtime` — 持久化状态机与防脑裂调度
- **事件溯源模型**：维护 `sessions / events / tasks / workers` 状态机与不可变追加日志（`(session_id, seq)` 唯一约束），提供 `memory` 与 `postgres` 双后端并通过共享契约套件 `internal/runtime/storetest` 强制语义一致。
- **无锁竞争调度与租约栅栏**：PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED` 队列、自适应租约续期与单调递增 **`lease_epoch` 栅栏（Fencing）**，彻底阻断僵尸 Worker 写回；支持任务重试（`attempts / max_attempts`）与死信队列（`dead_lettered`）。
- **端到端取消与多实例事件广播**：跨进程 `Cancel` 信号直达 Worker `AbortController` 与 MCP `notifications/cancelled`；抽象 `runtime.Notifier` 实现单机广播与跨实例 PostgreSQL `LISTEN/NOTIFY`（含保活、指数退避重连与全量追赶补偿，双 `keplerd` 实测跨实例 SSE **P50 = `8.35ms` / P99 = `11.04ms`**，并发任务抢占 `0` 重复）。

### 3.2 `internal/gateway` — 零明文行动边界与跨崩溃幂等引擎
- **MCP Streamable HTTP (`/mcp`) 与上游聚合**：对外暴露标准 MCP 端点；通过声明式配置聚合远程 **Streamable HTTP** 与本地/容器沙箱化托管 **`stdio`** 上游 MCP Server（`<upstream>.<tool>` 命名空间、崩溃退避重启、`notifications/cancelled` 透传）。
- **跨崩溃工具幂等锁（`tool_idempotency`）**：以幂等键闭合“外部副作用已提交但事件尚未落盘”的 Dual-Write Gap，含悬挂 `in_progress` 锁 TTL 超时接管与后台清理 Reaper（混沌压测实测 **420 / 420 外部副作用零重复、零漏执行**）。
- **凭证隔离代理 `credproxy`（`internal/gateway/tool_credproxy.go`）**：当前以 `http_proxy` MCP 工具形态落地，将逻辑服务名绑定至固定 `BaseURL` 与网关托管密钥；Agent 永不接触明文密钥，内置注册期与自定义 `DialContext`（DNS 解析后）双阶段 SSRF/云 IMDS 封禁、阻断 `30x` 跨源开放重定向与 `..` / `%2e%2e` 路径穿越，且所有注册密钥在工具输出与 PostgreSQL 审计日志（`tool_audit_logs`）中自动执行 `[REDACTED]` 脱敏（[test/security/security_test.go](../test/security/security_test.go) 实测 **36 / 36 拦截**）。

### 3.3 `internal/controlplane` — 声明式策略与细粒度 RBAC
- 声明式 YAML/JSON 策略引擎（`deploy/policy.example.yaml`），支持按规则判定 `allow / require_approval / deny`（触发 HITL 审批挂起）。
- 常量时间 Bearer / `X-Kepler-Token` 鉴权与 `tenant × agent_id × tool` 细粒度 RBAC，配合 `migrations/006_rbac_audit.sql` 记录完整租户与主体审计归属。

### 3.4 `internal/sandbox` & `internal/workspace` — 不可信 MCP 沙箱池与安全工作区
- **`SandboxProvider` 与多 `Spec` gVisor Warm Pool**：默认基于 Docker + gVisor (`runsc`)（可回退 `runc`），强制 `--network=none`、`--read-only`、`--cap-drop=ALL`、`no-new-privileges`、只读工作区拷入 `noexec,nosuid` tmpfs 及内存/CPU/PIDs 配额；多桶 Warm Pool（`MinIdle` 异步预热、`MaxTotal` 背压、用完即焚）将 gVisor `runsc` 端到端 **P50 从 `1151.8ms` 降至 `109.6ms`（10.5x 提速）**，`runc` **9.3x 提速**，`Acquire P50 = 0ms`（见 [reports/warm-pool.md](./reports/warm-pool.md)）。
- **孤儿容器自愈 Reaper**：按 `KEPLER_INSTANCE_ID` 标签隔离，启动与周期性清理崩溃残留容器（强杀重启 `0` 孤儿残留）。
- **Session Workspace 状态机**：实现 `created -> bound -> archived -> deleted` 生命周期（`memory` / `postgres`）与防符号链接逃逸、路径穿越校验的 `SyncWorkspace`。

### 3.5 `internal/chaos` & `internal/mockllm` — 确定性混沌工程与零成本压测
- **`cmd/kepler-mockllm` & `internal/mockllm`**：原生 Go 实现的 OpenAI 兼容流式/JSON 服务，支持 YAML 多步剧本与固定随机种子确定性故障注入（延迟、429、5xx、断流、畸形 JSON）。
- **`internal/chaos` & `cmd/keplerctl`**：内置 50–60 并发会话混沌编排器、PCG 种子故障注入器（随机 `SIGKILL` Worker、双 `keplerd` 重启、PG 断连）与 **7 项形式化不变量校验器**（含运行期 PG 实时单活跃租约采样）。4 组场景累计 **210 / 210 会话完成、420 / 420 外部副作用零重复/零漏执行、98 次实时采样 0 双租约违规、100% 断点恢复**（见 [reports/chaos.md](./reports/chaos.md)）。

### 3.6 `internal/api`、`internal/telemetry` & `web/` — 多协议接入、追踪与控制台
- `internal/api`：同时暴露 Connect-RPC v2（`WorkerService` / `SessionService`）、REST + SSE（`seq` / `Last-Event-ID` 断线续传）、`/mcp` 网关及内嵌静态 SPA 托管。
- `internal/telemetry`：全链路 W3C `traceparent` 贯穿 `HTTP/Console -> PG Task -> Connect-RPC -> Reference Worker -> MCP _meta -> Go Gateway -> Sandbox`，导出 OTLP Traces 与 Warm Pool/网关 Metrics。
- `web/`：单端口 React + Vite Control Plane Console（`Sessions` / `Workers` / `Gateway & Audit`）。

---

## 4. 规划中的架构演进 (`v0.3.0+` — Planned)

> 以下能力处于**规划阶段，尚未在 `v0.2.0` 中实现**，详细排期见 [docs/ROADMAP.md](./ROADMAP.md)。

1. **Local-First 嵌入式 SQLite 后端（`v0.3.0` Planned）**：在现有 `memory` 与 `postgres` 之外新增嵌入式 SQLite 驱动（复用 `storetest` 共享契约套），使个人开发者单二进制 5 秒零依赖启动，团队/生产场景无缝保留 PostgreSQL 16 多实例集群。
2. **Side-Effect Staging Ledger 与 `kepler review`（`v0.3.0` Planned）**：将 `tool_idempotency` 演进为完整的外部副作用暂存账本（`staged -> approved -> executing -> committed / dropped / compensated`），基于 MCP `readOnlyHint`/`destructiveHint` 与 HTTP 方法/域名规则区分只读直通与外部写操作暂存，配合 `kepler review`（CLI/TUI + Console UI）支撑过夜自主运行的“Morning Commit”批量提交工作流。
3. **主流 Harness 零摩擦接入与透明 `HTTPS_PROXY`（`v0.4.0` Planned）**：提供 `kepler connect <claude-code | codex | dsh | minimax-code | openclaw>` CLI、一等 `dsh-kepler` 插件，并将 `credproxy` 从 MCP 工具扩展为透明 `HTTPS_PROXY` 出网拦截/凭证注入代理以覆盖 `git push`/`gh`/`curl`/`kubectl` 等原生 CLI；同时提供可选的外部 `SandboxProvider` 适配器（如对接 OpenSandbox）。
4. **`Kepler-Harness` 目录收编（`v0.3.0` Step 4 — Implemented）**：已迁入 `examples/reference-worker`，使“参考实现 + 混沌夹具”的角色在仓库结构中一目了然。

---

## 5. 技术选型与架构决策记录 (Tech Stack & ADRs)

| 层级 / 模块 | 当前选型（`v0.2.0` 已实现） | 核心决策理由 |
| :--- | :--- | :--- |
| **行动平面核心 (`Kepler`)** | **Golang (`1.26+`)** | 云原生与网络代理生态成熟，高并发调度、MCP 网关、凭证代理与单二进制分发体验极佳。 |
| **参考 Worker (`Kepler-Harness`)** | **TypeScript + Zod** | 验证跨语言 Connect-RPC / MCP 协议契约与多节点 `SIGKILL` 混沌测试夹具。 |
| **持久化与分布式队列** | **PostgreSQL 16** / **Memory**（`v0.3.0` 规划补齐 **SQLite**） | 生产环境依托 PG 强 ACID、Append-only `events`、`SKIP LOCKED` 与 `LISTEN/NOTIFY` 一站式支撑高可用；规划中的 SQLite 消除个人开发者本地起步门槛。 |
| **不可信 MCP 隔离池** | **Docker + gVisor (`runsc`) / `runc` + Warm Pool** | 无需嵌套 KVM 即可提供用户态内核隔离；多桶预热池与 Reaper 在强隔离下达成 ~110ms 端到端响应。 |
| **协议层** | **MCP Streamable HTTP + Connect-RPC v2 (protobuf)** | 对主流 Coding Agent 暴露标准 MCP；内部控制面以 `.proto` 为单一事实源保证严格契约。 |
| **可观测性** | **OpenTelemetry (W3C `traceparent` / OTLP) + Jaeger** | 厂商中立，本地一键查看火焰图，也可零改动对接 Langfuse / Prometheus / Grafana。 |
| **运维控制台 (`web/`)** | **React + Vite + TypeScript** | 单端口内嵌于 `keplerd`，聚焦会话审批、Worker 租约监控、Warm Pool 水位与脱敏审计。 |

### 已确认架构决策 (Confirmed ADRs)

1. **ADR-1｜Worker Pull + 状态外置**：当使用托管参考 Worker 时采用「Worker 拉取租约 + Go 端存状态」模式；Go 端统一掌管队列、Lease/Epoch 栅栏与事件溯源，使无状态 Worker 可随时被 `SIGKILL`。
2. **ADR-2｜命令与事件流读写分离**：内部使用 Connect-RPC v2 + protobuf；用户面使用 REST 提交命令与 SSE 订阅事件流（支持 `seq / Last-Event-ID` 断线续传与 subscribe-before-query 防丢事件）。
3. **ADR-3｜协议单一事实源**：所有 `.proto` 定义统一维护于 `proto/kepler/v1/`，禁止手改 `gen/go/**` 生成代码。
4. **ADR-4｜控制面控制台与 Agent 前端解耦**：Kepler Console 独立构建并由 `keplerd` 单端口托管，聚焦 1 对 N 运行时治理、审批与审计，不耦合具体 Coding Agent 的对话前端。
5. **ADR-5｜深水区聚焦行动平面边界**：拒绝低代码页面与拼盘业务，全部研发预算集中于 **Exactly-Once 外部副作用账本与持久化引擎**、**零明文凭证行动边界** 与 **不可信 MCP 沙箱池**。
6. **ADR-6｜横向正交原语（拒绝全家桶膨胀）**：不内置工作流编排（LoopX/Temporal）、上下文与检索（OpenViking/PageIndex）、本地文件 CoW 回滚（LayerFS）、通用云沙箱（OpenSandbox/E2B/Modal）或评测平台（Langfuse），全部通过标准 MCP / HTTP Proxy / OTLP 正交组合。

---

### ADR-7｜Converging Kepler into a Harness-Agnostic Side-Effect Ledger & Local-First Action Plane

- **Status**：Accepted（战略定位收敛决策，自 `v0.3.0` 起驱动主线演进）
- **Context（背景）**：
  - 随着 Claude Code、Codex、DeepSeek Harness (DSH)、MiniMax Code、OpenClaw 等一线模型原厂与社区 Coding Agent 迅速成熟，开发者不再缺乏“又一个 Agent 推理循环”，也不缺乏通用云代码沙箱或本地 CoW 文件回滚（LayerFS）。
  - 真实工程瓶颈集中在**跨 Harness 自主运行时的外部副作用治理**：明文密钥泄露、崩溃/重试/切换 Agent 引发的双写副作用，以及过夜自主执行后缺少类似 Git Staging Area 的统一暂存与批量审查提交机制。
  - 同时，早期依赖外部 PostgreSQL 16 + 双仓启动的体验抬高了个人开发者的首次试用门槛。
- **Alternatives Considered（评估过的备选方案）**：
  1. **演进为完整自研 Agent Runtime / 竞品 Coding Agent**：把重心放在 `Kepler-Harness` 推理循环与对话体验上。*否决理由*：被迫与顶级模型原厂 Coding Agent 正面竞争，且强耦合会阻挡已有 Agent 用户接入。
  2. **做纯粹的无状态 MCP Proxy / 密钥代理**：仅提供转发与密钥注入。*否决理由*：与 `agentgateway`、Docker MCP Gateway、Infisical Agent Vault 高度同质化，无法解决跨崩溃 Exactly-Once 双写问题，也无法提供持久化 Staging Ledger 与批量人工提交闸门。
  3. **做通用云端代码执行沙箱平台**：把 gVisor Warm Pool 扩建成面向所有语言与工作负载的云沙箱。*否决理由*：与 OpenSandbox / E2B / Modal 正面重叠，稀释 Kepler 在持久化事务与幂等状态机上的核心护城河。
- **Decision（最终决策）**：
  1. 将 Kepler 收敛为 **Harness-Agnostic Side-Effect Ledger & Transactional Action Plane** —— 面向外部副作用的 Git Staging Area 与 Exactly-Once 事务层。
  2. 确立 **MCP Streamable HTTP (`/mcp`)** 与 **Credential Proxy (`credproxy`)** 为第一公民接入面；在 `v0.3.0` 引入嵌入式 **SQLite Local-First 单二进制模式**（保留 PG 16 支撑生产 HA），并将 `tool_idempotency` 升级为完整 **Side-Effect Ledger** + `kepler review` 工作流。
  3. 将 `Kepler-Harness` 明确降级为 **reference worker & chaos-testing fixture**（计划在 `v0.3.0` 迁至 `examples/reference-worker`）。
  4. 将内置 gVisor Warm Pool 收敛为 **Untrusted MCP / Tool Execution Sandbox Pool**，避免与通用沙箱正面重叠，并在 `v0.4.0` 提供外部 `SandboxProvider` 扩展点。
- **Consequences（影响与权衡）**：
  - **正向收益**：产品品类边界极度清晰（一句话可与 LayerFS、LoopX、OpenSandbox、agentgateway 划清界限）；完整复用 `v0.2.0` 已验证的幂等、租约栅栏、SSRF 凭证代理、RBAC 与 gVisor Warm Pool 代码资产；Local-First 模式将个人开发者上手时间压降至秒级。
  - **工程约束**：后续引入 SQLite 存储驱动时必须严格维护与 PostgreSQL 16 的 `storetest` 行为一致性；Side-Effect Ledger 的读写分类规则必须保证默认保守（宁可误暂存写操作，不可放行未授权不可逆变更）同时确保只读外部查询零摩擦。

---

## 6. 本地开发与零成本验证 (Local Dev & Zero-Cost Verification)

项目支持在**单机环境（Linux / macOS / Windows WSL2）**零云 API 成本完成全链路开发、36 项红蓝攻防回归与 50+ 并发混沌压测：

1. **Docker + gVisor (`runsc`) 隔离验证**：在 Linux 或开启 `systemd` 的 WSL2 中使用本地 `docker` + `runsc` 运行 `test/security`（36 项攻击向量）与 `internal/sandbox/bench`。
2. **Docker Compose Profiles (`deploy/compose.yaml`)**：
   - `core`：PostgreSQL 16（状态、幂等锁与审计存储）；
   - `observability`：Jaeger（UI `:16686` / OTLP HTTP `:4318`）；
   - `mockllm`：容器化 `kepler-mockllm` 确定性压测服务。
3. **零 API 费用混沌压测**：通过 `keplerctl chaos run` + `kepler-mockllm` + `Kepler-Harness` 参考 Worker 复现双 `keplerd` 滚动重启、Worker `SIGKILL`、PG 断连与模型故障风暴并验证 7 项形式化不变量。

完整历史交付基线与 `v0.3.0` → `v1.0` 分阶段演进计划见 **[docs/ROADMAP.md](./ROADMAP.md)**。
