# Kepler 渐进式开发路线图 (Implementation Roadmap)

> 系统总体架构、模块边界与已确认 ADR 见 [ARCHITECTURE.md](./ARCHITECTURE.md)。

Kepler 卡位现代开源 Agent 基础设施栈中的 **行动与执行层（Durable Action & Sandbox Runtime for AI Agents）** —— 拒绝做成大包大揽的全栈拼盘平台，而是作为与 **OpenViking**（上下文层）、**PageIndex**（检索层）、**Langfuse**（观测评测层）正交并列的横向底层标准件，同时支撑**外部 Agent 零改造 MCP 接入**与**分布式后台长任务持久化运行**。

---

## 一、已交付基线（Completed Baseline）

### 1. `v0.1.0-month1`：全链路生产闭环 MVP（已完成）

- [x] **解耦微内核与双入口（`Kepler-Harness`）**：实现 Model Adapter、Agent Loop（`submit / resume`）、Zod Schema 校验、Write-Ahead 事件日志与 HITL 审批挂起解耦；无需改动内核即可在本地独立 Web 模式与 Kepler 远程托管 Worker 模式间切换。
- [x] **Durable Runtime 核心底座（`Kepler`）**：以 `proto/kepler/v1/` 为单一事实源打通 Go/TS Connect-RPC；落地 PostgreSQL 16 `sessions / events / tasks / workers` 事件溯源状态机（含 `memory / postgres` 双存储共用验收套）、`SELECT ... FOR UPDATE SKIP LOCKED` 队列、自适应租约续期、单调递增 `lease_epoch` 防脑裂栅栏、SSE `seq / Last-Event-ID` 断线续传，以及跨 `SIGKILL` 崩溃的工具幂等锁（闭合 Dual-Write Gap）。
- [x] **MCP 安全网关与 gVisor 强隔离沙箱**：落地 `/mcp` Streamable HTTP 网关、`http_proxy` 凭证隔离代理（BaseURL 绑定、SSRF 拦截、`[REDACTED]` 自动脱敏）、声明式 YAML 治理策略（`allow / require_approval / deny`）、全量 PostgreSQL 审计日志，以及基于 `SandboxProvider` + Docker/gVisor (`runsc`) 的断网只读 `python_exec` 沙箱。
- [x] **跨语言可观测与控制面三视图**：双端落地 OpenTelemetry W3C `traceparent` 单 `trace_id` Jaeger 火焰图；构建并由 `keplerd` 单端口托管 Control Plane Console（`Sessions` / `Workers` / `Gateway & Audit`）。

### 2. `Month-2（W1–W4）`：状态机边界、多实例与 Warm Pool 深水区（已完成 19/30 步）

- [x] **M2-W1 严密化边界状态机**：落地 Task `attempts / max_attempts` 自动重试与死信（Dead-Letter）、悬挂 `in_progress` 幂等锁超时接管与定期清理，以及用户 `Cancel` 信号跨进程贯通 TS Worker `AbortController` 与 MCP `notifications/cancelled`。
- [x] **M2-W2 Mock LLM 与通用模型容错适配**：在 Go 端实现 OpenAI 兼容的 `cmd/kepler-mockllm`（YAML 剧本引擎、确定性种子故障注入、OTel/Prometheus 暴露与 Compose `mockllm` profile）；在 Harness 侧抽出 `@kepler/llm-openai` 通用容错适配器（429/5xx 指数退避、`Retry-After`、畸形 SSE/截断参数防护）。
- [x] **M2-W3 多实例水平扩展**：抽象 `runtime.Notifier`，落地基于 PostgreSQL `LISTEN/NOTIFY` 的跨实例实时事件总线（含空闲保活、指数退避重连与全量追赶补偿）；双 `keplerd` 实例实测跨节点 SSE 延迟 **P50 = 8.35ms / P99 = 11.04ms**，并发任务抢占 `0` 重复。
- [x] **M2-W4 gVisor Warm Pool 与 Session Workspace**：落地多 `Spec` 分桶预热池装饰器（`MinIdle` 异步补池、`MaxTotal` 背压、用完即焚）、孤儿容器自愈 Reaper（多实例标签隔离、TTL 轮换、健康驱逐、强杀重启 `0` 残留）、`Workspace` 持久化状态机（`created -> bound -> archived -> deleted`）与 `SyncWorkspace` 快照注入，并暴露 OTel Metrics 与 `/api/v1/status` 水位。原生 Linux 实测 gVisor `runsc` 端到端 **P50 从 `1151.8ms` 降至 `109.6ms`（10.5x 提速）**，`runc` **9.3x 提速**（详见 [reports/warm-pool.md](./reports/warm-pool.md)）。

---

## 二、7 个月四阶段主线规划（Confirmed 4-Stage Roadmap）

### Stage 1（第 1 个月）：收官 Month-2 —— 上游 MCP 网关、攻防测试集与混沌压测（`v0.2.0`）

把已在途的 Month-2 后两周硬骨头全部交付，凑齐「性能 + 安全攻防 + 混沌容错」三份可复现量化报告：

- [ ] **M2-W5 上游 MCP 代理、细粒度 RBAC 与安全攻防测试集**
  - 支持在策略配置中声明并代理聚合外部 **Streamable HTTP** 与本地 **`stdio`** 上游 MCP Server（`tools/list` 命名空间聚合、`tools/call` 统一纳入策略、幂等、脱敏、审计与 `traceparent` 链路）。
  - 引入调用方身份（`tenant / agentId`）与细粒度 RBAC 策略匹配，并在审计日志中记录责任主体。
  - 建立自动化安全攻击回归测试集（`test/security/`）：覆盖网络外联探测、挂载/`/proc`/`ptrace` 容器逃逸、OOM 内存炸弹、Fork 炸弹、执行超时、环境变量密钥探测与云元数据 SSRF，确保高危攻击拦截率 **100%**。
- [ ] **M2-W6 50+ 并发混沌压测与 `v0.2.0` 发布**
  - 实现 `cmd/keplerctl` 命令行工具（`status` / `sessions` / `chaos`）。
  - 构建确定性混沌压测编排器（`internal/chaos/`）：拉起多 Harness Worker + `kepler-mockllm`，在 **50+ 并发长任务**下按随机种子注入 Worker `kill -9`、`keplerd` 重启及 LLM 429/断流/畸形响应。
  - 落地自动化不变量校验器并输出 [docs/reports/chaos.md](./reports/chaos.md)：验证 **任务 100% 断点恢复、外部副作用工具 0 次重复执行、会话事件 `seq` 100% 连续无断号**，通过全量 `-race` 回归并打标 `v0.2.0`。

---

### Stage 2（第 2–3 个月）：深水区差异化突破 —— 去 CLI 执行面、时空回滚工作区与沙箱化 MCP 托管（`v0.3.0`）

不做横向功能堆砌，纵向打透两个最具技术辨识度与社区传播记忆点的杀手特性：

- [ ] **执行面去 CLI 化与纵深安全加固（Engine Socket & `kepler-execd`）**
  - 用直连 **Docker Engine Unix Socket API** + 容器内静态编译轻量执行代理 **`kepler-execd`** 替代 `os/exec docker` CLI，消除每次执行的子进程启动开销，原生支持实时流式 `stdout/stderr` 推送、毫秒级进程组信号强杀与容器内资源采样。
  - 支持 **Session-Pinned（有状态会话绑定）** 与 **Ephemeral（单步即焚）** 双租约模式，满足多轮连续编码/调试场景。
  - 补齐容器纵深加固：强制非 `root` UID/GID 运行、自定义最小 `seccomp` 系统调用白名单与 `ulimit`（`nofile / fsize`）配额。
- [ ] **事件流与工作区联动快照回滚（Time-Travel Workspace Checkpoints）**
  - 在安全校验（防符号链接逃逸、路径穿越、文件数与体积配额）下打通 Session Workspace 的双向增量同步与去重快照（Checkpoint）。
  - 将工作区文件快照与会话事件流序号 `seq` 强绑定：当 Agent 改坏代码或执行出错时，支持一键将 **对话事件状态 + 沙箱文件系统** 同时 **Rewind（时光回滚）** 到任意历史步骤 $k$ 重放或分叉。
- [ ] **第三方 MCP 沙箱化托管与域名白名单出网代理（Sandboxed MCP Hosting & Egress Proxy）**
  - 支持一行 YAML 配置将不可信的外部 `npx / uvx / stdio` MCP Server 直接关进 gVisor 沙箱内托管运行，隔离宿主机文件系统与凭证。
  - 实现沙箱受控出网网关：沙箱容器本身无公网直连能力，仅允许经 Gateway 侧 **Domain Allowlist（域名白名单）+ SSRF 拦截 + 托管凭证/委托 OAuth Token 自动注入**访问指定上游服务，彻底解决 MCP 生态供应链投毒与密钥裸奔痛点。

---

### Stage 3（第 4–5 个月）：极致开发者体验（DX）、零门槛接入与开源破圈（`v0.4.0` / `v1.0-rc`）

把硬核内核包装成任何开发者 **30 秒能跑起来、3 分钟能挂进现有工具** 的锋利开源产品：

- [ ] **单二进制零依赖秒起模式**
  - 在生产级 PostgreSQL 存储之外补齐嵌入式轻量持久化驱动（SQLite / Memory），支持下载单个 `keplerd` 二进制即可零外部依赖秒级启动体验，生产部署平滑切换至 PostgreSQL 多实例集群。
- [ ] **主流 Agent / AI IDE 一键接入（BYO Agent CLI）**
  - 扩展 `keplerctl init --client <claude-code|codex|cursor|mcp>` 自动生成客户端 MCP 接入配置与安全策略模板。
  - 提供基于内置 `kepler-mockllm` 的**免 LLM API Key 一键交互式演示**（一条命令直观复现 `kill -9` 秒级热接管、Prompt 注入盗密钥拦截与 Workspace 时光回滚）。
- [ ] **Console 体验精修、开源门面与技术传播**
  - 升级 Kepler Console：补充实时流式输出、沙箱 Warm Pool 水位监控与 Workspace 快照回滚时间线交互。
  - 按顶级开源 Infra 标杆标准重构中英双语 README（生态栈定位图、3 组核心演示 GIF、一键复现 Benchmark 表格），发布系列硬核工程复盘文章（Warm Pool 10.5x、PG `lease_epoch` 混沌容错、沙箱化 MCP 安全边界），并向上游关联开源生态（如 MCP Go SDK / 容器沙箱项目）回馈实质性 PR。

---

### Stage 4（第 6–7 个月）：正交生态配方、社区反馈迭代与 `v1.0.0` 稳定版

保持核心仓库克制、干净、可长期独立维护，通过真实用户反馈收敛生产稳定性：

- [ ] **正交生态 5 分钟组合配方（Integration Recipes，非内置耦合）**
  - 编写轻量互操作示例与文档：如 `Kepler + Langfuse`（基于标准 OTLP 零侵入导出 Trace）、`Kepler + OpenViking / PageIndex`（作为受控上游 MCP Server 组合使用），清晰展示 Kepler 在现代 Agent 技术栈中的标准件定位。
- [ ] **生产契约冻结与 `v1.0.0` 发布**
  - 跟进早期社区用户的真实 Issue 与接入场景，收敛配置 Schema、Protobuf/MCP 兼容性、多节点部署手册与长期安全维护基线，正式发布 `v1.0.0`。

---

## 三、明确裁剪与远期封存项（Scope Cuts & Archived Explorations）

为确保个人长期可维护性与项目边界锋利度，以下方向**明确不纳入当前主线内核**：

1. **已裁剪的全栈拼盘项**：不在 Kepler 仓库内开发或强耦合上下文/记忆数据库（OpenViking）、RAG 检索引擎（PageIndex）、离线评测门禁平台（Langfuse）以及重型低代码 `Agent Artifact` 发布中台——全部通过标准 **MCP** 与 **OpenTelemetry** 协议与外部专业工具正交协同。
2. **已封存的远期探索项**：将 Kepler 底层沙箱与调度能力扩展为大规模分布式强化学习采样平面的设计方案，已归档封存至 [docs/Agentic-RL-Rollout-Infra.md](./Agentic-RL-Rollout-Infra.md)，待核心执行层 `v1.0` 稳定并积累真实用户后再按需评估。
