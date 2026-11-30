# Kepler： 面向生产环境的 AI Agent 执行与治理基础设施

> **项目定位**：一套面向规模化生产环境的 **Agent 运行时、安全沙箱与全生命周期治理底座**。

> **开发策略**：「1 个极简内核 + 1~2 个硬核基建深水区」。本项目与独立的 **Agent Harness（TypeScript）** 形成双项目联动，天然验证**跨语言、异构 Agent 统一纳管（Managed / BYO）**的工程架构。

## 1. 背景与核心痛点 (Why This Project?)

当 AI Agent 从 Demo 阶段进入真实生产环境时，决定其最终效果与可靠性的已不再仅仅是底层大模型，而是 **Model、Harness、Context、Tool、Data 与 Execution Architecture** 的协同。本项目旨在解决生产级 Agent 落地过程中的五大工程难题：

1. **长周期任务极易中断与丢失状态**：多步推理和外部工具调用耗时可能长达数分钟甚至数小时，进程重启、网络抖动或实例缩容会导致上下文和执行进度全部丢失，且缺乏幂等保障。
2. **执行逻辑与模型/框架高度耦合**：Agent Loop、上下文组装、工具调用、人工审批（HITL）与可观测性混杂在一起，难以灵活切换 ReAct、Planner-Executor 或 Multi-Agent 等执行范式。
3. **上下文窗口与成本约束**：长程任务中 Token 爆炸与信息衰减并存，缺乏系统化的 Context Engineering 与分层记忆管理。
4. **工具执行与权限安全边界缺失**：Agent 执行代码或调用 MCP Server 时缺乏隔离沙箱、细粒度凭证委托（Delegated Auth）与网络/文件访问控制，存在容器逃逸与密钥泄露风险。
5. **非确定性系统的发布与演进困难**：修改 Prompt、模型版本或工具定义后，缺乏统一的 Trace、自动化回归评测与上线门禁（Release Gate），无法形成持续优化的闭环。

## 2. 系统总体架构 (Architecture Overview)

系统采用**控制面（Control Plane）与数据/执行面（Data/Execution Plane）分离**的设计，覆盖从 `Build -> Evaluate -> Gate -> Release -> Run -> Observe -> Evolve` 的完整闭环：

```other
+-------------------------------------------------------------------------+
|                   Agent Control Plane (Golang)                          |
|  [Artifact Registry]  [Lifecycle & Release]  [IAM & Policy]  [Cost/Quota]|
+------------------------------------+------------------------------------+
                                     | (Unified Protocol: gRPC / HTTP / MCP)
+------------------------------------v------------------------------------+
|                      Execution & Runtime Plane                          |
|                                                                         |
|  +-------------------------------+   +-------------------------------+  |
|  |   Harness Kernel (Project A)  |   |   Context & Memory (Pluggable)|  |
|  | - TypeScript + Zod + MCP SDK  |<->| - OpenViking (viking:// VFS)  |  |
|  | - Pluggable Loop (ReAct/Plan) |   | - L0/L1/L2 On-Demand Loading  |  |
|  | - HITL Approval & OTel Hooks  |   | - Grounding & RAG Pipeline    |  |
|  +---------------+---------------+   +-------------------------------+  |
|                  |                                                      |
|  +---------------v---------------+   +-------------------------------+  |
|  | Managed Durable Runtime (Go)  |   | MCP Gateway & Secure Sandbox  |  |
|  | - PostgreSQL Event Sourcing   |<->| - MCP Gateway (Credential Proxy) |
|  | - Session/Turn/Event State    |   | - SandboxProvider Interface   |  |
|  | - Skip-Locked Queue & Replay  |   | - gVisor Pool / OpenSandbox   |  |
|  | - Tool Idempotency & Leasing  |   | - Network/FS ACL & Isolation  |  |
|  +---------------+---------------+   +-------------------------------+  |
+------------------+------------------------------------------------------+
                   | (OpenTelemetry OTLP - GenAI Semantic Conventions)
+------------------v------------------------------------------------------+
|                   Evaluation & Evolution Platform                       |
|  [Jaeger / Langfuse]  [Dataset & Evaluators]  [Release Gate]  [BadCase] |
+-------------------------------------------------------------------------+
```

### 双项目联动设计 (Dual-Repo Synergy)

- **Project A — Agent Harness（TypeScript）**：专注于 AI 原生执行循环、Schema 校验（Zod）、流式输出与多范式编排（ReAct / Plan-and-Execute），可独立运行（内置本地 Web 交互入口），也可作为被托管的执行引擎接入底座。
- **Project B — AgentSphere-Lite（Golang）**：专注于高并发调度、持久化状态机、容器/沙箱隔离池与 MCP 安全网关。通过 **Connect-RPC + protobuf** 协议托管 Project A，实战验证**异构、跨语言 Agent 纳管**能力。
- **联动分工**：采用「**Worker 领任务 + Harness 跑循环 + Go 端存状态**」模式——Harness 作为无状态 Worker 主动拉取任务并执行推理循环，所有持久化事件与租约状态统一由 Go 侧 Runtime 落盘管理；protobuf 协议定义统一存放在 Kepler 仓库。

## 3. 核心模块拆解 (Core Modules)

### 模块一：Harness Kernel（微内核执行引擎 — Project A）

将 Agent 的核心推理循环抽象为模块化、可组合、可扩展的微内核：

- **能力解耦**：将 Model Adapter、Agent Loop、Context Assembly、Tool Dispatcher、HITL Approval（人工审批挂起/恢复）和 Telemetry Hooks 彻底解耦。
- **多范式支持**：通过插件化策略支持 `ReAct`、`Workflow`、`Planner-Executor`、`Multi-Agent` 等不同执行架构，避免被单一框架绑死。
- **模型演进适配**：屏蔽底层不同模型厂商在 Tool Calling、Reasoning Token、Structured Output 上的协议差异。

### 模块二：Managed Runtime（持久化长任务运行时 — 核心深水区一）

借鉴 **Durable Execution（如 Temporal / Restate）** 思想，保证“计算实例可随时被替换，但任务状态与结果永不丢失”：

- **核心状态模型**：定义标准化的 `Session`（会话）、`Turn`（轮次）、`Event`（不可变事件流）、`Deployment` 与 `Workspace` 状态机。
- **事件溯源与轻量调度**：以 PostgreSQL 作为强一致状态底座（Append-only `events` 表 + `JSONB` 载荷），结合 `SELECT ... FOR UPDATE SKIP LOCKED` 与租约（Lease）机制实现轻量级分布式任务调度与 Worker 故障自动接管。
- **断点恢复与幂等执行**：持久化每一步模型输出与工具调用结果，Worker 遭遇 `kill -9` 宕机后可在其他节点无缝 Replay 并继续执行；为具有外部副作用的工具调用提供 `Idempotency Key` 机制，防止重试引发重复写入或扣费。
- **实时事件广播**：通过 Redis Streams（或 PostgreSQL `LISTEN/NOTIFY`）向控制面与前端推送 SSE 实时执行状态。

### 模块三：Context, Memory & Knowledge（上下文与记忆引擎）

解决有限上下文窗口与成本约束下的信息获取与保留问题，**与 Runtime 强一致状态库解耦**：

- **分层按需加载**：接入 **OpenViking** 作为可插拔的上下文数据库后端，基于 `viking://` 虚拟文件系统范式统一组织 Resources、Memory 与 Skills，支持 L0/L1/L2 分层按需加载以降低 Token 消耗。
- **Context Engineering**：实现动态上下文预算分配、历史消息压缩/摘要（Compaction）以及 KV-Cache 友好的 Prompt 组装策略。
- **Grounding 与 Vectorless RAG with PageIndex**：提供可插拔的检索增强接口，确保外部知识注入可溯源、可验证。

### 模块四：MCP Gateway & Secure Sandbox（工具治理与安全沙箱 — 核心深水区二）

为代码执行和外部工具调用建立可隔离、可审计、可治理的安全边界：

- **统一 MCP 网关（MCP Gateway）**：
   - **双传输协议适配**：同时兼容沙箱内运行的本地 `stdio` 模式与远程 `Streamable HTTP / SSE` 模式。
   - **凭证隔离与代理注入（Credential Isolation）**：业务 API Key 与 OAuth Token 统一托管在网关层，**Agent 与沙箱内部永远无法接触明文密钥**，鉴权后由网关代理注入请求头转发，从根源阻断 Prompt 注入导致的密钥泄露。
   - **细粒度治理**：提供 Tool/Skill 注册与版本管理、RBAC 权限控制、高危操作拦截（触发 HITL 挂起审批）与全量审计日志。
- **强隔离沙箱与预热池（Secure Sandbox & Warm Pool）**：
   - **接口抽象**：定义统一的 `SandboxProvider` 接口（`Acquire` / `Exec` / `SyncWorkspace` / `Release`），解耦底层隔离技术。
   - **内核级隔离与平台扩展**：首期采用 **Docker + gVisor (`runsc`)**（本地 WSL2 实测落地 `ptrace` 平台，Linux 宿主机可启用 `systrap` 模式），在无需嵌套 KVM 的环境下提供用户态内核隔离，并强制叠加 `--network=none`、`--read-only`、`--cap-drop=ALL` 与 cgroups 资源配额；后续通过同一 `SandboxProvider` 接口接入 **OpenSandbox**（支持 Kubernetes / Firecracker MicroVM 与 pause/resume 生命周期）及 E2B 等云原生沙箱平台。
   - **预热池优化**：在 Go 侧实现沙箱 Warm Pool（预先维持空闲轻量容器池，按需绑定 Workspace、用完销毁重置），将单次代码执行的冷启动延迟从秒级压低至百毫秒以内。

### 模块五：Agent Control Plane（控制面与异构纳管）

- **统一资产协议**：定义标准的 `Agent Artifact`（声明模型、Prompt、工具依赖、权限策略与运行配置），支持灰度发布、版本回滚与成本限流。
- **异构纳管（Managed / BYO）**：不仅管理平台原生托管的 Agent，还可通过统一网关与接入协议纳管外部自研框架（BYO Agent），在保留业务创新空间的同时实现统一的权限、观测与治理。

### 模块六：Evaluation & Continuous Evolution（评测与持续进化）

- **供应商中立的全链路可观测**：遵循 **OpenTelemetry GenAI Semantic Conventions**，首期通过 OTLP HTTP 导出至本地 **Jaeger**（`keplerd` 与 `kepler-harness-worker` 强制共享同一 W3C `traceparent` / `trace_id`，贯穿 `Harness Loop -> Runtime Checkpoint -> MCP Gateway -> Sandbox Exec`）；后续 Month-3（Phase 4）按需扩展接入 **Langfuse** 作为可选 LLM 观测与评测后端。
- **自动化评测与上线 Gate**：支持数据集管理、规则/LLM-as-a-Judge 评估器与回归对比分析，在模型、Prompt 或工具变更前设置自动化质量门禁。
- **线上闭环**：支持线上流量抽样与 Bad Case 一键回流至评测集，驱动系统持续迭代。

## 4. 技术选型与架构决策 (Tech Stack & ADR)

| **层级 / 模块**                   | **确定选型**                                | **核心决策理由 (Why)**                                                                                           |
| ----------------------------- | --------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| **Infra 底座 (Project B)**      | **Golang**                              | 云原生/Docker/K8s 原生语言，高并发调度、网络代理（MCP Gateway）与分布式状态机开发体验极佳，契合大厂 Infra 技术栈。                                   |
| **Agent Harness (Project A)** | **TypeScript + Zod**                    | MCP 官方 SDK 第一梯队支持，JSON Schema 校验与流式事件处理丝滑，同时与 Go 底座构成跨语言异构纳管闭环。                                            |
| **持久化与事件溯源**                  | **PostgreSQL**                          | 强 ACID 保证状态机与幂等键一致性；`JSONB` + Append-only Event 表 + `SKIP LOCKED` 队列即可支撑生产级 Durable Execution，架构极简无重型组件负担。 |
| **实时事件流**                     | **Redis Streams**（或 PG `LISTEN/NOTIFY`） | 轻量高效，负责 Runtime 向控制面/前端的 SSE 实时状态广播与异步通知。                                                                  |
| **上下文与记忆层**                   | **OpenViking**（可插拔）                     | 专注语义检索与 L0/L1/L2 分层上下文管理，与 PG 负责的执行态持久化职责正交解耦。                                                             |
| **安全沙箱**                      | **Docker + gVisor (`runsc`) / OpenSandbox** | 首期采用 Docker + gVisor 提供用户态内核隔离（本地 WSL2 落地 `ptrace` 平台，Linux 宿主机可启用 `systrap`），Month-2 叠加自研 Warm Pool 压低冷启动延迟；Month-3 通过 `SandboxProvider` 接入 **OpenSandbox**，平滑扩展至多租户 K8s / Firecracker MicroVM。 |
| **跨语言通信协议**                 | **Connect-RPC + protobuf**              | 同时兼容 gRPC 与 HTTP/JSON，Go 与 TypeScript 双端代码生成与流式通信体验一致；`.proto` 契约统一存放在 Kepler 仓库作为唯一事实来源。                           |
| **前端交互与控制台**               | **Vite + React（双端独立，协议同源）**       | Harness 独立前端聚焦单会话对话（1 对 1）；Kepler 控制台聚焦多 Worker/多 Agent 运维、执行追踪与工具审计（1 对 N）。两者独立部署，共用同一套事件流协议语义。 |
| **工具协议**                      | **MCP (Model Context Protocol)**        | 行业标准协议；在其之上自建 MCP Gateway 实现凭证隔离、权限校验与审计。                                                                  |
| **可观测性与评测**                   | **OpenTelemetry (OTLP) + Jaeger（可选 Langfuse）** | 通过 OTel 保持供应商中立；首期已跑通本地 Jaeger 跨语言全链路火焰图，Month-3 可选接入 Langfuse 提供 LLM 专属 Trace 视图与评测集管理。                  |

### 已确认架构决策 (Confirmed ADRs)

1. **Harness 接入方式（Worker Pull + 状态外置）**：采用「**Worker 领任务 + Harness 跑循环 + Go 端存状态**」模式。Harness 保持内核独立，通过插件组合在“独立运行”与“被 Kepler 托管”之间切换；Go Runtime 负责任务队列、租约（Lease / Epoch Fencing）与事件溯源持久化。
2. **控制/执行面协议**：采用 **Connect-RPC + protobuf** 作为 Go 底座与 TS Harness 的通信协议；用户面采用“提交命令”与“订阅 SSE 事件流（支持 `seq` / `Last-Event-ID` 断线续传）”分离的语义。
3. **协议定义归属**：所有 `.proto` 定义统一存放在 **Kepler 主仓库**（`proto/kepler/v1/`），Harness 仓库按需生成客户端类型与桩代码，独立运行时不强依赖 Kepler 服务端。
4. **独立前端与控制台拆分（双端独立，协议同源）**：Harness 前端（`Kepler-Harness/apps/web`）与 Kepler 控制台（`Kepler/web`）均采用 **Vite + React**，但**拆分为两个独立应用、各自在对应仓库独立部署**。Harness 前端聚焦单 Agent 对话视角（1 对 1）；Kepler 控制台聚焦多 Worker/多 Agent 的运行、审批与治理视角（1 对 N），展示 Lease/Epoch、故障接管、沙箱审计与 Trace 等工程态信息。两者不强行共享跨仓库 UI 组件库，而是共享同一套 `SessionEvent` 与 SSE 断线续传协议语义（Kepler 用户面为 Harness 用户面的超集）。
5. **深水区攻坚优先级**：全链路 Demo 打通后，第二阶段深水区研究明确以 **Durable Runtime（持久化长任务运行时）为主、Secure Sandbox（gVisor + Warm Pool）为辅**。

## 5. 本地开发环境与零成本压测方案 (Local Dev & Testing)

本项目专为**单机本地高配环境（WSL2 Linux + 32GB 内存）**进行了轻量化与工程化适配，无需租用昂贵云服务器即可完成全链路开发与高并发压测：

1. **原生 Docker + gVisor 环境**：在 WSL2 内开启 `systemd`，直接安装原生 `docker-ce` 与 `runsc`（避开 Windows Docker Desktop 的额外虚拟化开销），Windows 侧 `keplerd.exe` 可通过 `KEPLER_DOCKER_CMD="wsl -e docker"` 直接驱动，以极简基础镜像（如 `python:3.12-alpine`）验证沙箱隔离与 Warm Pool 性能。
2. **按需编排（Docker Compose Profiles）**：
   - `core` profile（常驻）：PostgreSQL 16，极低资源占用。
   - `observability` profile（按需）：本地 Jaeger（UI `:16686` + OTLP HTTP `:4318`）。
   - `cache` profile（Month-2 按需）：Redis 7（支持 `KEPLER_REDIS_PORT` 覆盖，用于跨实例事件流/缓存）。
   - `memory` profile（Month-3 按需）：按需拉起 OpenViking（以及可选的自托管/Cloud 版 Langfuse）。
3. **内置 Mock / Replay LLM Server（零成本混沌压测利器）**：
   - 在测试套件中使用 Go 实现一个兼容 OpenAI HTTP 协议的 **Mock LLM Server**，支持按剧本精准返回 Tool Call、注入网络延迟、模拟 429 限流或返回畸形 JSON。
   - **工程价值**：以 **0 API 费用**在本地跑通高并发任务压测（如 50+ 并发长任务）、Worker 进程 `kill -9` 混沌测试（验证断点恢复率与工具幂等防重入）以及沙箱预热池吞吐量基准测试。

## 6. 渐进式开发路线图 (Implementation Roadmap)

按四个阶段逐步交付可验证的里程碑（Month-1 已横向打通全链路闭环 Demo；Month-2 聚焦 Durable Runtime 与 Sandbox Warm Pool 深水区；Month-3 完善生态闭环与平台产品化）：

### Phase 1: Minimal Harness Kernel & Mock LLM (MVP)

- [x] **已落地**：在 Project A (`Kepler-Harness`, TS) 中实现解耦的 Agent Loop（`submit` / `resume`）、DeepSeek Model Adapter、Zod Schema 校验、Write-Ahead 事件日志与 HITL 审批挂起机制。
- [x] **已落地**：实现 Project A 独立运行的本地 Web 交互入口（`webserver` + `apps/web`）以及托管模式无头入口（`apps/worker`），不改动内核代码即可在独立模式与 Kepler 托管模式间切换。
- [x] **已落地**：在 Go (`keplerd`) 与 TS (`@kepler/telemetry-otel`) 双端落地 OpenTelemetry (OTLP HTTP) 与 W3C `traceparent` 透传，跑通本地 Jaeger 跨语言单一 `trace_id` 火焰图。
- [ ] （Month-2）在 Project B (Go) 中实现 OpenAI 兼容的 **Mock LLM Server（`cmd/kepler-mockllm`）**，支持按剧本返回多步 Tool Call、注入延迟 / 429 限流 / 断流 / 畸形 JSON，支撑零成本本地高并发确定性压测。

### Phase 2: Durable Runtime (核心亮点一)

- [x] **已落地**：以 `proto/kepler/v1/` 为单一事实源，通过 Connect-RPC + protobuf 打通 Go `keplerd` 与 TS Harness Worker 跨语言协议与代码生成。
- [x] **已落地**：在 PostgreSQL 16 中落地 `sessions / events / tasks / workers` 状态机与 Append-only 事件溯源表结构，提供 `memory` / `postgres` 双存储实现与共用验收测试套。
- [x] **已落地**：实现基于 `SELECT ... FOR UPDATE SKIP LOCKED`、自适应续期租约（Lease）与单调递增 `lease_epoch` 栅栏（Fencing）的分布式调度，以及用户面 SSE 事件流与 `seq / Last-Event-ID` 断线续传。
- [x] **已落地**：实现工具调用 `Idempotency Key`（`tool_idempotency` 表）与真实多进程 OS `SIGKILL` 宕机接管端到端验证（覆盖外部副作用完成后但 `tool-result` 未落盘的 Dual-Write Gap 与多工具中途崩溃场景）。
- [ ] （Month-2）严密化边界状态机：悬挂 `in_progress` 幂等锁超时回收、Task 最大重试次数与死信机制（Dead-Letter）、Cancel 信号贯通 Worker `AbortController`。
- [ ] （Month-2）将单进程内存事件广播升级为可插拔的 **PostgreSQL `LISTEN/NOTIFY` 或 Redis Streams**，支持多 `keplerd` 实例水平扩展。
- [ ] （Month-2）实现混沌压测工具（`cmd/keplerctl chaos`）：在 50+ 并发长任务下随机 `kill -9` Worker 并注入 429/畸形响应，输出**任务 100% 断点恢复、副作用工具 0 次重复执行**的量化压测报告。

### Phase 3: MCP Gateway & gVisor Sandbox Warm Pool (核心亮点二)

- [x] **已落地**：搭建 Go MCP Gateway 模块（`/mcp` Streamable HTTP JSON-RPC 2.0）与 TS `@kepler/tools-mcp`（基于官方 `@modelcontextprotocol/sdk` + Zod）自动发现与注册。
- [x] **已落地**：落地 `http_proxy` 网关层凭证隔离代理（BaseURL 绑定、SSRF 防护、输出与审计自动 `[REDACTED]` 脱敏）、声明式 YAML 治理策略（`allow / require_approval / deny`）与 PostgreSQL 全量审计日志（`/api/v1/audit`）。
- [x] **已落地**：定义 `SandboxProvider` 统一接口，落地 Docker + gVisor (`runsc`) 强隔离沙箱与 `python_exec` 工具，强制 `--network=none`、`--read-only`、`--cap-drop=ALL`、`no-new-privileges` 与资源限额，完成断网与逃逸拦截验收。
- [ ] （Month-2）在 `SandboxProvider` 之上实现 **gVisor Warm Pool（沙箱预热池）**（最小空闲水位、后台补池、`SyncWorkspace` 绑定、用完即焚与泄露容器 Reaper），并输出冷启动 vs. 预热池 P50/P99 耗时对比报告。
- [ ] （Month-2）扩展 MCP Gateway 治理能力：支持代理转发外部 `stdio` / Streamable HTTP MCP Server 上游、按 `agentId`/租户维度的细粒度 RBAC 鉴权，以及系统化安全攻击测试集（外联、逃逸、OOM/Fork 炸弹、密钥探测）。

### Phase 4: Context/Memory, Control Plane & Eval Gate (闭环完善)

- [x] **已落地**：独立构建 Kepler Control Plane 前端应用（`web/`，由 `keplerd` 单端口静态托管），交付 **Sessions（实时对话 + HITL 审批 + Jaeger Trace 直达 + PG 事件流）**、**Workers（online/stale 监控）**、**Gateway & Audit** 三大基础视图。
- [ ] （Month-3）**OpenSandbox 沙箱平台接入**：基于 `SandboxProvider` 抽象实现 **OpenSandbox** 驱动，对接其标准 Sandbox Protocol 与 `execd` 执行面，使 Kepler 可从单机 Docker/gVisor 平滑演进至多租户 Kubernetes 与 Firecracker MicroVM 集群（含 pause/resume 生命周期），支撑平台级产品化部署。
- [ ] （Month-3）**上下文与分层记忆引擎**：通过可插拔接口接入 **OpenViking**（`viking://` VFS 与 L0/L1/L2 按需加载），并支持长程对话历史自动压缩摘要（Compaction）。
- [ ] （Month-3）**控制面资产与异构纳管**：实现 `Agent Artifact` 声明式版本管理（Prompt / Model / Tools / Policy 打包、灰度发布与回滚）、LLM Proxy 统一配额/成本限流，以及外部 BYO Agent 纳管接入示例。
- [ ] （Month-3）**可选 Langfuse 与自动化评测门禁（Release Gate）**：接入 **Langfuse** 作为可选的 LLM 观测与评测后端，补齐 Harness `cli run --json` / 离线回归评测 Pipeline（规则 + LLM-as-a-Judge），支持版本对比与线上 Bad Case 回流。
- [ ] （Month-3）**Kepler Console 2.0 体验精修**：在核心底座与指标定型后，集中升级流式 Token 渲染、Markdown/代码高亮、Trajectory 瀑布时间线、Warm Pool 水位监控与多版本发布管理交互。

