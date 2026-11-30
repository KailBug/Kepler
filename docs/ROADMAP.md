# Kepler 渐进式开发路线图 (Implementation Roadmap)

> 系统总体架构、模块职责与已确认 ADR 见 [ARCHITECTURE.md](./ARCHITECTURE.md)。

按四个阶段逐步交付可验证的里程碑（Month-1 已横向打通全链路闭环 Demo 并发布 `v0.1.0-month1`；Month-2 聚焦 Durable Runtime 与 Sandbox Warm Pool 深水区；Month-3 完善生态闭环与平台产品化）：

---

## Phase 1: Minimal Harness Kernel & Mock LLM (MVP)

- [x] **已落地**：在 Project A (`Kepler-Harness`, TS) 中实现解耦的 Agent Loop（`submit` / `resume`）、DeepSeek Model Adapter、Zod Schema 校验、Write-Ahead 事件日志与 HITL 审批挂起机制。
- [x] **已落地**：实现 Project A 独立运行的本地 Web 交互入口（`webserver` + `apps/web`）以及托管模式无头入口（`apps/worker`），不改动内核代码即可在独立模式与 Kepler 托管模式间切换。
- [x] **已落地**：在 Go (`keplerd`) 与 TS (`@kepler/telemetry-otel`) 双端落地 OpenTelemetry (OTLP HTTP) 与 W3C `traceparent` 透传，跑通本地 Jaeger 跨语言单一 `trace_id` 火焰图。
- [ ] （Month-2）在 Project B (Go) 中实现 OpenAI 兼容的 **Mock LLM Server（`cmd/kepler-mockllm`）**，支持按剧本返回多步 Tool Call、注入延迟 / 429 限流 / 断流 / 畸形 JSON，支撑零成本本地高并发确定性压测。
- [ ] （Month-2 / Month-3）**多厂商模型演进适配**：抽出通用 OpenAI-Compatible 模型适配器（Month-2 配合 Go Mock LLM 落地），并统一屏蔽不同厂商在 Tool Calling、**Reasoning Token（思考过程）**与 **Structured Output（结构化输出）**上的协议差异（Month-3）。
- [ ] （Month-3）**多执行范式插件化支持**：在已落地的 `ReAct` 单循环之外，通过插件化策略支持 `Workflow`、`Planner-Executor`、`Multi-Agent` 等执行架构。

---

## Phase 2: Durable Runtime (核心亮点一)

- [x] **已落地**：以 `proto/kepler/v1/` 为单一事实源，通过 Connect-RPC + protobuf 打通 Go `keplerd` 与 TS Harness Worker 跨语言协议与代码生成。
- [x] **已落地**：在 PostgreSQL 16 中落地 `sessions / events / tasks / workers` 状态机与 Append-only 事件溯源表结构，提供 `memory` / `postgres` 双存储实现与共用验收测试套。
- [x] **已落地**：实现基于 `SELECT ... FOR UPDATE SKIP LOCKED`、自适应续期租约（Lease）与单调递增 `lease_epoch` 栅栏（Fencing）的分布式调度，以及用户面 SSE 事件流与 `seq / Last-Event-ID` 断线续传。
- [x] **已落地**：实现工具调用 `Idempotency Key`（`tool_idempotency` 表）与真实多进程 OS `SIGKILL` 宕机接管端到端验证（覆盖外部副作用完成后但 `tool-result` 未落盘的 Dual-Write Gap 与多工具中途崩溃场景）。
- [ ] （Month-2）严密化边界状态机：悬挂 `in_progress` 幂等锁超时回收、Task 最大重试次数与死信机制（Dead-Letter）、Cancel 信号贯通 Worker `AbortController`。
- [ ] （Month-2）将单进程内存事件广播升级为可插拔的 **PostgreSQL `LISTEN/NOTIFY` 或 Redis Streams**，支持多 `keplerd` 实例水平扩展。
- [ ] （Month-2）实现混沌压测工具（`cmd/keplerctl chaos`）：在 50+ 并发长任务下随机 `kill -9` Worker 并注入 429/畸形响应，输出**任务 100% 断点恢复、副作用工具 0 次重复执行**的量化压测报告。
- [ ] （Month-2 / Month-3）**`Workspace` 与 `Deployment` 状态机扩展**：补充 `Workspace` 持久化工作区元数据与生命周期管理（Month-2 配合 Warm Pool `SyncWorkspace` 落地），以及 `Deployment` 发布部署状态机（Month-3 配合 Agent Artifact 落地）。

---

## Phase 3: MCP Gateway & gVisor Sandbox Warm Pool (核心亮点二)

- [x] **已落地**：搭建 Go MCP Gateway 模块（`/mcp` Streamable HTTP JSON-RPC 2.0）与 TS `@kepler/tools-mcp`（基于官方 `@modelcontextprotocol/sdk` + Zod）自动发现与注册。
- [x] **已落地**：落地 `http_proxy` 网关层凭证隔离代理（BaseURL 绑定、SSRF 防护、输出与审计自动 `[REDACTED]` 脱敏）、声明式 YAML 治理策略（`allow / require_approval / deny`）与 PostgreSQL 全量审计日志（`/api/v1/audit`）。
- [x] **已落地**：定义 `SandboxProvider` 统一接口，落地 Docker + gVisor (`runsc`) 强隔离沙箱与 `python_exec` 工具，强制 `--network=none`、`--read-only`、`--cap-drop=ALL`、`no-new-privileges` 与资源限额，完成断网与逃逸拦截验收。
- [ ] （Month-2）在 `SandboxProvider` 之上实现 **gVisor Warm Pool（沙箱预热池）**（最小空闲水位、后台补池、`SyncWorkspace` 绑定、用完即焚与泄露容器 Reaper），并输出冷启动 vs. 预热池 P50/P99 耗时对比报告。
- [ ] （Month-2）扩展 MCP Gateway 治理能力：支持代理转发外部 `stdio` / Streamable HTTP MCP Server 上游、按 `agentId`/租户维度的细粒度 RBAC 鉴权，以及系统化安全攻击测试集（外联、逃逸、OOM/Fork 炸弹、密钥探测）。
- [ ] （Month-3）**网关平台化治理进阶**：落地 Tool/Skill 动态注册中心与版本管理，并在静态 API Key / Bearer 凭证代理之外扩展 **OAuth Token 委托鉴权与自动刷新（Delegated Auth）**。

---

## Phase 4: Context/Memory, Control Plane & Eval Gate (闭环完善)

- [x] **已落地**：独立构建 Kepler Control Plane 前端应用（`web/`，由 `keplerd` 单端口静态托管），交付 **Sessions（实时对话 + HITL 审批 + Jaeger Trace 直达 + PG 事件流）**、**Workers（online/stale 监控）**、**Gateway & Audit** 三大基础视图。
- [ ] （Month-3）**OpenSandbox 沙箱平台接入**：基于 `SandboxProvider` 抽象实现 **OpenSandbox** 驱动，对接其标准 Sandbox Protocol 与 `execd` 执行面，使 Kepler 可从单机 Docker/gVisor 平滑演进至多租户 Kubernetes 与 Firecracker MicroVM 集群（含 pause/resume 生命周期），支撑平台级产品化部署。
- [ ] （Month-3）**分层按需加载（OpenViking）**：通过可插拔接口接入 **OpenViking** 上下文数据库后端，基于 `viking://` 虚拟文件系统统一组织 Resources、Memory 与 Skills，支持 L0/L1/L2 分层按需加载以降低 Token 消耗。
- [ ] （Month-3）**Context Engineering**：实现动态上下文预算分配、长程历史消息压缩/摘要（Compaction）以及 KV-Cache 友好的 Prompt 组装策略。
- [ ] （Month-3）**Grounding 与 Vectorless RAG with PageIndex**：提供可插拔的检索增强接口，接入基于 PageIndex 的 Vectorless RAG，确保外部知识注入可溯源、可验证。
- [ ] （Month-3）**控制面资产与异构纳管**：实现 `Agent Artifact` 声明式版本管理（Prompt / Model / Tools / Policy 打包、灰度发布与回滚）、LLM Proxy 统一配额/成本限流，以及外部 BYO Agent 纳管接入示例。
- [ ] （Month-3）**可选 Langfuse 与自动化评测门禁（Release Gate）**：接入 **Langfuse** 作为可选的 LLM 观测与评测后端，支持**评测数据集管理（Dataset）**、Harness `cli run --json` / 离线回归评测 Pipeline（规则 + LLM-as-a-Judge）与上线门禁，以及**线上流量抽样（Online Traffic Sampling）**与 Bad Case 一键回流闭环。
- [ ] （Month-3）**Kepler Console 2.0 体验精修**：在核心底座与指标定型后，集中升级流式 Token 渲染、Markdown/代码高亮、Trajectory 瀑布时间线、Warm Pool 水位监控与多版本发布管理交互。
