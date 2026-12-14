# Kepler 渐进式开发路线图 (Implementation Roadmap)

> 系统架构边界、已实现模块拆解与架构决策记录（ADR）见 [ARCHITECTURE.md](./ARCHITECTURE.md)。

Kepler 的战略定位是面向 AI Coding Agents 的 **外部副作用账本与事务化行动平面（The Side-Effect Ledger & Transactional Action Plane for AI Coding Agents）**：

> *Kepler 是外部副作用的 Git 暂存区（Staging Area）与恰好一次（Exactly-Once）事务层。*

Kepler 位于主流 Coding Agent（**Claude Code、Codex、DeepSeek Harness (DSH)、MiniMax Code、OpenClaw**）的**下方与旁侧**，无需重写任何 Agent 推理循环，直接通过标准 **MCP Streamable HTTP (`/mcp`)** 与 **凭证代理 (`credproxy`)** 管控不可通过 `git reset` 或 `LayerFS rewind` 撤销的外部状态变更（如 `git push`、PR 创建/合并、远程数据库写入、云/K8s 变更、Slack/邮件通知、付费 API 调用、IAM/密钥变更）；只读外部查询不经过 Staging 摩擦直接放行。

---

## 一、已交付基线（Implemented Baseline：`v0.1.0` + `v0.2.0`）

### 1. `v0.1.0-month1`：全链路生产闭环 MVP（✅ 已实现）

- [x] **持久化事务底座（`Kepler`）**：以 `proto/kepler/v1/` 为单一事实源打通 Go/TS Connect-RPC；落地 PostgreSQL 16 `sessions / events / tasks / workers` 事件溯源状态机（含 `memory / postgres` 双存储共用契约验收套 `storetest`）、`SELECT ... FOR UPDATE SKIP LOCKED` 队列、自适应租约续期、单调递增 `lease_epoch` 防脑裂栅栏、SSE `seq / Last-Event-ID` 断线续传，以及跨 `SIGKILL` 崩溃的 `tool_idempotency` 工具幂等锁（闭合 Dual-Write Gap）。
- [x] **零明文密钥行动边界与不可信工具沙箱**：落地 `/mcp` Streamable HTTP 网关、`credproxy`（`http_proxy` 凭证隔离代理：BaseURL 绑定、SSRF 拦截、`[REDACTED]` 自动脱敏）、声明式 YAML 治理策略（`allow / require_approval / deny`）、HITL 审批挂起、全量 PostgreSQL 审计日志，以及基于 `SandboxProvider` + Docker/gVisor (`runsc`) 的断网只读隔离沙箱。
- [x] **参考 Worker 与混沌测试夹具（`Kepler-Harness`）**：构建解耦的 TypeScript 参考执行内核与外围协议适配器，用于验证 Connect-RPC 远程任务租约、事件重放与 HITL 挂起恢复契约。
- [x] **跨语言可观测与控制面控制台**：落地 OpenTelemetry W3C `traceparent` 单 `trace_id` Jaeger 火焰图；构建并由 `keplerd` 单端口托管 Control Plane Console（`Sessions` / `Workers` / `Gateway & Audit`）。

### 2. `v0.2.0`（Stage 1 / Month-2 全量 30/30 步 ✅ 已实现）：多实例、Warm Pool、上游 MCP 攻防与混沌验收

- [x] **M2-W1 严密化边界状态机**：落地 Task `attempts / max_attempts` 自动重试与死信队列（`dead_lettered`）、悬挂 `in_progress` 幂等锁超时接管与定期清理，以及用户 `Cancel` 信号跨进程贯通参考 Worker `AbortController` 与 MCP `notifications/cancelled`。
- [x] **M2-W2 Mock LLM 与通用模型容错适配**：在 Go 端实现 OpenAI 兼容的 `cmd/kepler-mockllm`（YAML 剧本引擎、确定性种子故障注入、OTel/Prometheus 暴露与 Compose `mockllm` profile）；在参考 Worker 侧抽出 `@kepler/llm-openai` 通用容错适配器（429/5xx 指数退避、`Retry-After`、畸形 SSE/截断参数防护）。
- [x] **M2-W3 多实例水平扩展**：抽象 `runtime.Notifier`，落地基于 PostgreSQL `LISTEN/NOTIFY` 的跨实例实时事件总线（含空闲保活、指数退避重连与全量追赶补偿）；双 `keplerd` 实例实测跨节点 SSE 延迟 **P50 = `8.35ms` / P99 = `11.04ms`**，并发任务抢占 `0` 重复。
- [x] **M2-W4 不可信 MCP / 工具 gVisor Warm Pool 与 Session Workspace**：落地多 `Spec` 分桶预热池装饰器（`MinIdle` 异步补池、`MaxTotal` 背压、用完即焚）、孤儿容器自愈 Reaper（多实例标签隔离、TTL 轮换、健康驱逐、强杀重启 `0` 残留）、`Workspace` 持久化状态机（`created -> bound -> archived -> deleted`）与防符号链接逃逸的 `SyncWorkspace`，并暴露 OTel Metrics 与 `/api/v1/status` 水位。实测 gVisor `runsc` 端到端 **P50 从 `1151.8ms` 降至 `109.6ms`（10.5x 提速）**，`runc` **9.3x 提速**，`Acquire P50 = 0ms`（详见 [reports/warm-pool.md](./reports/warm-pool.md)）。
- [x] **M2-W5 上游 MCP 代理、RBAC 与 36 项安全攻防矩阵**：支持策略声明聚合外部 **Streamable HTTP** 与本地/容器沙箱托管 **`stdio`** 上游 MCP Server（`<upstream>.<tool>` 命名空间、`notifications/cancelled` 透传、崩溃退避重启与自动密钥脱敏）；落地 `migrations/006_rbac_audit.sql`、常量时间令牌认证与 `tenant × agent_id × tool` 细粒度 RBAC；加固 `credproxy`（`http_proxy`）阻断 `30x` 开放重定向、路径穿越与云 IMDS/DNS Rebinding；自动化安全回归集 [test/security/security_test.go](../test/security/security_test.go) 在网关 + `runc` + gVisor `runsc` 实测 **36 / 36（100%）攻击拦截**，`0` 明文密钥泄露，`0` 残留容器（详见 [reports/security.md](./reports/security.md)）。
- [x] **M2-W6 `keplerctl`、高并发混沌压测与 `v0.2.0` 发布**：实现 `cmd/keplerctl`（`status / sessions / chaos run`）、50+ 并发长任务编排器与 PCG 固定种子故障注入器（Worker `SIGKILL`、双 `keplerd` 滚动重启、PG 断连、Mock LLM 429/5xx/断流/畸形 JSON）及 7 项形式化不变量校验器（含运行期 PG 实时单活跃租约采样）。4 组场景累计 **210 / 210 会话完成、420 / 420 外部副作用零重复/零漏执行、事件 `seq` 100% 连续无洞、98 次实时租约采样 0 违规、断点恢复率 100%**（详见 [reports/chaos.md](./reports/chaos.md)），全仓 `go test -race`、PG 16 集成与双实例 E2E 全绿通过。

---

## 二、收敛后的演进路线（Planned：`v0.3.0` → `v1.0`）

> 以下 `Stage 2` 至 `Stage 4` 均为 **Planned（规划中，尚未在 `v0.2.0` 落地）**。

### Stage 2（`v0.3.0` — Local-First & Side-Effect Ledger Core｜本地优先与副作用账本核心）

将 `v0.2.0` 已验证的分布式幂等/网关内核下沉为个人开发者 5 秒可用的本地单二进制产品，并把 `tool_idempotency` 升级为真正的 **Side-Effect Staging Ledger**：

- [x] **嵌入式 SQLite 本地优先模式（Embedded SQLite Local Mode）**
  - 实现纯 Go（无 CGO、`modernc.org/sqlite`）嵌入式 SQLite 持久化驱动，全量覆盖 `internal/runtime/sqlite`（通过与 `memory` / `postgres` 相同的 `storetest` 契约验收套）、`internal/gateway`（幂等锁 + RBAC 审计）、`internal/workspace`（状态机契约套）与 `migrations/sqlite_*.sql`；默认零外部 DB 依赖单二进制 5 秒启动（`~/.kepler/kepler.db`，设置 `KEPLER_DATABASE_URL` 时自动兼容切换 PostgreSQL 16）。
- [x] **Side-Effect Ledger 完整事务状态机与读写分离拦截**
  - 将 `tool_idempotency` 升级为全生命周期外部副作用账本状态机（`migrations/007_side_effect_ledger.sql` + `migrations/sqlite_004_side_effect_ledger.sql`，`Memory` / `SQLite` / `PostgreSQL` 三后端共用契约验收套）：
    `staged -> approved -> executing -> committed / dropped / compensated`（含悬挂执行锁 Reaper 自动回退至 `approved`、并发单胜者租约栅栏与 `/api/v1/ledger/*` REST API）。
  - 建立只读放行（Read-Only Passthrough）与外部写操作拦截（External Write Interception）判定引擎（`internal/gateway/classifier.go` + `controlplane.SideEffectPolicy`）：综合利用 MCP 工具注解（`readOnlyHint` / `destructiveHint` / `openWorldHint`）与 HTTP 方法/域名策略，只读查询与断网本地沙箱计算零摩擦放行，不可逆外部写操作默认保守进入 `staged` 暂存态，经审批准入后由 Exactly-Once 引擎提交并脱敏审计。
- [x] **`kepler review` 批量审批工作流（"Morning Commit"）**
  - 新增批量操作端点 `POST /api/v1/ledger/batch`（`approve / approve_and_execute / execute / drop / compensate`），在 CLI（`keplerctl review`：`list / show / approve / execute / drop / compensate` 及交互式 TUI `-i`，支持 `--all` 批量提交/丢弃）与 Console UI（`web/src/ReviewView.tsx` 独立 `Review` 标签页：风险徽章、状态筛选、脱敏参数检视、多选批量 Approve & Commit / Drop / Compensate）双入口落地 "Morning Commit" 批量审批工作流，全量经由 Exactly-Once 引擎安全提交。
- [x] **仓库角色显式化：迁移 `Kepler-Harness` 至 `examples/reference-worker`**
  - 已将参考 Worker 与混沌测试夹具迁入 `examples/reference-worker`（同步更新 `buf.gen.ts.yaml`、`internal/chaos` 自动探测路径与 E2E 脚本、`.gitignore` 与文档），从目录层级彻底消除“竞品 Agent 框架”误解，突出标准 MCP + 凭证代理的主接入定位。

---

### Stage 3（`v0.4.0` — Mainstream Harness Drop-In Ecosystem｜主流 Coding Agent 零摩擦接入生态）

围绕主流 Coding Agents 打造开箱即用的零侵入接入层，让跨 Harness 共享同一条外部副作用防线成为默认实践：

- [ ] **`kepler connect` 一键接入 CLI**
  - 实现 `kepler connect <claude-code | codex | dsh | minimax-code | openclaw>`，自动检测目标 Agent 配置路径并注入 MCP Streamable HTTP 端点、凭证代理环境变量与最小可用安全策略，消除手工拼接配置摩擦。
- [ ] **主流 Harness 原生适配与透明 `HTTPS_PROXY` 拦截**
  - 交付面向 **DeepSeek Harness (DSH)** 的一等插件 `dsh-kepler`。
  - 交付面向 **Claude Code、Codex、MiniMax Code、OpenClaw** 的原生 MCP / 凭证代理 / Hook 接入配方。
  - 在现有 `credproxy`（`http_proxy` MCP 工具）基础上，扩展标准透明 `HTTPS_PROXY` 凭证注入与出网拦截能力，覆盖 `git push`、`gh`、`curl`、`kubectl` 等外部写操作 CLI。
- [ ] **可选外部 `SandboxProvider` 后端适配器**
  - 保持内置 gVisor Warm Pool 聚焦于不可信第三方 `stdio` MCP 工具隔离，同时提供可选的外部 `SandboxProvider` 适配器（例如对接 **OpenSandbox**），与通用云端算力沙箱厂商形成互补而非竞争。

---

### Stage 4（`v0.5.0+` → `v1.0` — Showcase & Production Hardening｜全栈组合演示与生产加固）

用可复现的端到端工程样板验证生态位，并收敛团队级生产稳定性与长期兼容性契约：

- [ ] **端到端 24/7 Autonomous Dev Stack Combo Demo**
  - 构建并文档化完整的全栈组合样板：**`LoopX`（长周期目标控制面）+ `LayerFS`（本地 CoW 文件分支与回滚）+ `Claude Code / DSH`（编码代理）+ `Kepler`（外部副作用暂存、零明文凭证与 Exactly-Once 提交）**，在 `README.md` 中提供一键复现配置与 60 秒实录演示。
- [ ] **多渠道异步 HITL 通知与可回放事故审计导出**
  - 支持将 `staged` / `require_approval` 审批请求异步推送至 **Slack / 飞书（Lark）/ Webhook** 并回调放行或丢弃。
  - 支持导出带完整 `trace_id`、脱敏输入输出、策略命中与状态跃迁记录的**可回放事故审计包（Replayable Incident Audit Exports）**。
- [ ] **生产契约冻结与 `v1.0.0` 发布**
  - 结合社区真实生产场景冻结配置 Schema、Side-Effect Ledger 状态语义、Protobuf/MCP 兼容性契约与多节点 HA 部署手册，发布 `v1.0.0`。

---

## 三、明确裁剪边界（Scope Cuts）

为保持 Kepler 作为独立基础设施原语的锋利度与长期可维护性，以下方向**明确不在 Kepler 内核中建设**，而是通过标准协议与正交生态组合：

1. **不做工作流/目标编排引擎**：长周期目标拆解与内部流程编排交由 **LoopX / Temporal**，Kepler 只守住外部副作用的事务与凭证边界。
2. **不做上下文数据库或 RAG 检索引擎**：记忆与文档检索交由 **OpenViking / PageIndex**，作为只读上游 MCP Server 接入 Kepler 零摩擦放行。
3. **不做本地文件系统 CoW 分支与回滚**：本地代码的快照、分支与回退交由 **LayerFS** / `git reset`；Kepler 现有 `internal/workspace` 聚焦于隔离工具执行时的路径安全同步（`SyncWorkspace`），不再额外膨胀为重型本地时间旅行文件系统。
4. **不做通用云端代码执行沙箱**：通用多语言代码沙箱交由 **OpenSandbox / E2B / Modal**；Kepler 内置 gVisor Warm Pool 明确收敛为**不可信第三方 `stdio` MCP / 工具执行隔离池**。
5. **不做观测评测平台或竞品 Coding Agent**：事后分析与评测交由 **Langfuse**（通过标准 OTLP 对接）；`Kepler-Harness` 始终仅作为参考 Worker 与混沌测试夹具，不演进为竞争性编程 Agent。
