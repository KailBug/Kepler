# Kepler × Agentic RL：大规模分布式并行 Rollout Infra 演进路线图

> **状态：远期探索封存（Archived / Future Exploration — 不纳入当前 7 个月主线）** · 起草日期：2026-12-09 · 封存日期：2026-12-09
>
> **封存说明**：为保持 Kepler 作为单一、锋利的横向基础设施原语（**Durable Action & Sandbox Runtime for AI Agents**）的边界清晰度，当前 7 个月四阶段开发主线聚焦于在线与后台 Agent 的持久化工具执行、gVisor 沙箱隔离、时空回滚工作区与沙箱化 MCP 安全网关（详见 [ROADMAP.md](./ROADMAP.md)）。本文档作为同一套沙箱与调度原语在批量强化学习采样（RL Rollout）负载下的远期架构探索保留归档，待核心执行层 v1.0 落地后再按需评估重启。
>
> 关联文档：[ARCHITECTURE.md](./ARCHITECTURE.md) · [ROADMAP.md](./ROADMAP.md) · [reports/warm-pool.md](./reports/warm-pool.md)

---

## 0. 一句话定位

**Kepler 不训练模型，而是成为 Agentic RL 训练中的“环境与轨迹采样平面（Rollout & Environment Plane）”**：在多机上大规模并发运行多轮 Agent Episode，在强隔离沙箱中执行模型生成的代码和工具调用，用隐藏校验器计算客观奖励（RLVR），把 **Token 级、可直接训练、防作弊、不丢不重**的轨迹交给 `verl` / `OpenRLHF` / `SkyRL` / `TRL` 等训练框架。

```mermaid
flowchart LR
    subgraph Train["训练平面 (外部, GPU)"]
        TR["Trainer\nverl / OpenRLHF / SkyRL / TRL\nGRPO / PPO"]
        INF["Inference Engine\nvLLM / SGLang 多副本"]
        TR -- "权重同步 (policy_version+1)" --> INF
    end
    subgraph Kepler["Kepler Rollout 平面"]
        CP["keplerd Rollout Control Plane\nBatch / Group / Episode 状态机\n调度 / 准入 / 落位 / 版本栅栏"]
        RW["Rollout Workers\n(Managed 模式: Harness TITO Loop)"]
        subgraph Nodes["Sandbox 节点集群"]
            N1["sandboxd #1\n本地 Warm Pool + execd"]
            N2["sandboxd #2"]
            N3["sandboxd #N"]
        end
        OBJ[("对象存储\nParquet / Arrow 轨迹")]
        PG[("PostgreSQL\n仅元数据与摘要")]
    end
    TR -- "SubmitRolloutBatch / Env API" --> CP
    CP -- "落位 + 直连令牌" --> RW
    RW -- "token-in / token-out" --> INF
    RW -- "Step / Verify (数据面直连)" --> N1 & N2 & N3
    CP <--> PG
    RW --> OBJ
    OBJ -- "StreamTrajectories" --> TR
```

---

## 1. 可行性评估与关键判断

### 1.1 为什么值得做

1. **方向与行业需求高度重合**：Agentic RL（代码、工具调用、SWE 类长程任务）的瓶颈正在从“算梯度”转向“**环境执行吞吐、隔离安全、长尾轨迹与数据正确性**”，而这正是 Kepler 已经在做的系统工程方向。
2. **现有积木可复用率高**（见 §2），不是推倒重来，而是在已验证的原语上加一个新的工作负载形态。
3. **简历价值的叙事升级**：从“Agent 运行与治理平台”升级为“**同时支撑在线 Agent Runtime 与 Agentic RL Rollout 的生产级执行底座**”。

### 1.2 必须正视的风险与边界

| 风险 | 说明 | 应对 |
| :--- | :--- | :--- |
| **范围失控** | Month-2 尚余 11 步（安全攻防、混沌压测），二者都是 RL 方向的地基 | **先收官 Month-2**，RL 赛道从 Month-3 起作为主线，替换/合并部分 Month-3 条目 |
| **重复造轮子** | 训练框架已有各自的 Agent Loop 与工具接口，SandboxFusion / E2B 等也提供代码沙箱 | **不做 Trainer、不做推理引擎**；差异化聚焦在 **分布式调度 + 容错不丢不重 + 防 Reward Hacking + Token 级正确性 + 可观测**，并以 SDK 形式对接主流训练框架 |
| **单机硬件限制** | 本地为 WSL2 单机、无大显存 GPU | 规模化指标以**环境侧吞吐**为主（Episodes/s、Step 开销、并发 Episode 数），多节点用多 `sandboxd` 进程/Compose 模拟；推理侧用 **Mock LLM（TITO 模式）** 零成本压测；真实 GRPO 训练曲线可临时租用单卡验证 |
| **现有执行路径扛不住 RL 吞吐** | 当前每次操作 fork `docker` CLI、每个事件同步写 PG 事务、Exec 流量经 keplerd | 引入 **RL Fast-Path**：Docker Engine API / 容器内 `execd`、PG 只存元数据、数据面绕过控制面直连节点（见 ADR） |
| **Token 漂移导致训练错误** | 基于文本的 Chat API 多轮重新分词，和模型实际生成的 token 序列不一致，会污染 logprob 与梯度 | 轨迹以 **Token-in / Token-out（TITO）** 为唯一事实来源，文本只是派生视图 |

**结论：技术上可行且复用率高，但为避免稀释 Kepler 核心产品边界，当前作为远期探索方向封存，不占用 7 个月主线排期；若未来重启，也应严格守住“只做 Rollout 与环境平面”的边界。**

---

## 2. 现有能力映射（复用 → 缺口）

| 现有能力（已落地） | RL 场景中的用途 | 缺口 |
| :--- | :--- | :--- |
| gVisor / runc 强隔离沙箱（断网、只读根、cgroups、cap-drop） | 安全执行模型生成的不可信代码；防联网搜答案 | 非 root 运行、seccomp、ulimit 加固（M2-W5-S5 部分覆盖） |
| Warm Pool + Reaper（`Acquire P50 ≈ 0ms`、0 残留） | Episode 快速启动，长时间训练不泄露容器 | 单次即焚 → **Episode 级独占租约**；按环境模板分桶与需求预测预热 |
| 只读 Workspace 快照注入 | GRPO 同组 G 条轨迹从同一初始状态出发、互不污染 | 环境模板（仓库 + 依赖）镜像化，避免每次拷贝大目录 |
| Durable Runtime（SKIP LOCKED、Lease/Epoch、幂等） | Episode 调度、Worker 故障接管、轨迹交付去重 | 轻量 Fast-Path：Episode 级重试而非逐事件持久化 |
| Cancel 贯通（AbortController + MCP cancelled） | 长尾轨迹截断、权重更新时中止在途请求 | Group / Batch 级截止时间与批量中止 |
| OpenAI 兼容适配器 + Mock LLM | 对接 vLLM / SGLang；零 GPU 压测 | **TITO 适配器**（token ids + logprobs + loss mask） |
| OTel Traces / Metrics + Jaeger | 每条 Episode 可追溯；吞吐与延迟指标 | Rollout 专属指标（奖励分布、截断率、陈旧度、节点利用率） |
| 混沌压测框架（M2-W6 规划中） | 节点 / 推理副本故障下的不变量验证 | 扩展为 Rollout 不变量：0 丢失、0 重复、Token 一致 |

---

## 3. 核心抽象

| 概念 | 定义 |
| :--- | :--- |
| **EnvTemplate** | 环境模板：镜像 + 初始化文件/仓库 + 工具集 + 资源限额 + Verifier 规格。Warm Pool 以模板为分桶键 |
| **Task** | 数据集中的一道题：Prompt、所属 EnvTemplate、隐藏测试/标准答案引用、随机种子、步数与时长上限 |
| **Episode** | 一条轨迹（一次完整的多轮交互）。状态机：`pending → placed → running → verifying → completed \| truncated \| failed \| aborted` |
| **Group** | 同一 Task 的 G 条 Episode（GRPO 组采样），具备组级完成语义（如 k-of-G、组截止时间） |
| **RolloutBatch** | 对应一个训练 step 的若干 Group，携带 `policy_version`、采样参数与陈旧度上限 |
| **Trajectory** | 训练产物：`token_ids`、`loss_mask`（模型生成 = 1，环境观测 = 0）、`rollout_logprobs`、分段 `policy_version`、每轮元数据、奖励（可多维）、Verifier 日志、耗时与沙箱信息、`episode_id + attempt` |

---

## 4. 拟定架构决策（Proposed ADRs，待确认）

1. **RL-ADR-1｜不训练、不推理**：Kepler 只负责调度、环境、校验与轨迹交付；训练与推理交给外部框架，通过 SDK 与标准协议对接。
2. **RL-ADR-2｜双集成模式**：
   - **Env-as-a-Service（EaaS）**：训练框架自己跑 Agent Loop，Kepler 只提供 `CreateEpisode / Step / Verify / Close` 的类 Gym 环境服务。耦合最低、最易被采用，**优先落地**。
   - **Managed Rollout**：训练框架只提交 RolloutBatch，由 Kepler 的 Rollout Worker 跑完整 Loop（直连推理集群）并回传轨迹，充分展示分布式调度、长尾治理与容错能力。
3. **RL-ADR-3｜TITO 为唯一事实来源**：轨迹以 token 序列为准，文本仅作展示；禁止在多轮之间对整段历史重新套 Chat Template 分词。
4. **RL-ADR-4｜在线治理路径与 RL Fast-Path 分离**：复用同一 `sandbox.Provider` 抽象，但持久化级别不同——在线路径逐事件落 PG + 审批 + 审计；RL 路径关闭 HITL，Episode 状态驻留节点内存，PG 仅存元数据与摘要，轨迹正文写对象存储。
5. **RL-ADR-5｜控制面只做落位，数据面直连**：`keplerd` 负责准入、落位并签发短时直连令牌；Step / Verify 流量由客户端直连 `sandboxd` 节点，避免控制面成为吞吐瓶颈。
6. **RL-ADR-6｜Episode 级至少一次执行 + 轨迹恰好一次交付**：节点故障时整条 Episode 以相同种子重跑（`attempt+1`），交付端按 `episode_id` 去重，并在轨迹中标注重试信息。
7. **RL-ADR-7｜Verifier 与 Agent 进程强隔离**：隐藏测试在 Agent 结束、其进程全部清理后才注入，由可信 Runner 在独立进程执行并输出结构化结果；Agent 阶段不可见任何评分资产。

---

## 5. 分阶段路线图

> 命名规则：`RL-P<n>-S<m>`。与 Month-2 一致，**每次只推进一个 Step**，每步交付代码 + 测试 + 文档/报告。
> 估时为单人节奏的粗略参考；量化目标均为**待实测目标**，以最终报告为准。

### RL-P0｜前置条件（Month-2 收官）

- **RL-P0-S1** 完成 M2-W5（尤其 `S5` 安全攻防测试集）与 M2-W6（混沌压测与 `chaos.md`），发布 `v0.2.0-month2`。
- **RL-P0-S2** 现状吞吐基线测量：单机 `docker exec` 每步开销、最大并发容器数、PG 事件追加吞吐，输出 `docs/reports/rollout-baseline.md`，作为后续优化的对照组。

### RL-P1｜Rollout 数据契约与 Token 级轨迹（约 1.5 周）

- **RL-P1-S1｜协议**：新增 `proto/kepler/v1/rollout.proto`（EnvTemplate、Task、Episode、Group、RolloutBatch、Trajectory、TokenSegment、Reward），Go + TS 代码生成。
- **RL-P1-S2｜TITO 适配器**：Harness 新增 `@kepler/llm-tito`，基于 vLLM / SGLang 的 token 级接口（传入 prompt token ids、返回生成 token ids 与 logprobs；具体参数以对应版本文档为准）；维护增量 token 缓冲区，环境观测按模板增量追加并标记 `loss_mask = 0`。
- **RL-P1-S3｜Mock LLM TITO 模式**：`kepler-mockllm` 增加确定性合成分词器与 logprob 输出，支持零 GPU 的端到端与压测。
- **RL-P1-S4｜轨迹一致性校验器**：校验 token / mask / logprob 长度对齐、多轮无重分词漂移、分段 `policy_version` 完整，建立黄金用例测试。

**验收**：同一 Episode 的 token 序列与推理引擎实际生成完全一致；漂移用例 0 通过。

### RL-P2｜单机 Env-as-a-Service（约 2 周）

- **RL-P2-S1｜EnvTemplate 注册与镜像预构建**：模板声明 → 预构建镜像 → Warm Pool 按模板分桶预热。
- **RL-P2-S2｜Episode 独占租约**：Warm Pool 新增 Episode-Pinned 模式（整条轨迹独占容器，含最大步数、最长时长、空闲超时），结束即销毁并补池。
- **RL-P2-S3｜Env Step API**：Connect-RPC + REST，内置 `bash`、`python`、文件读写、`apply_patch` 等动作；每步超时、输出截断与观测格式化。
- **RL-P2-S4｜Verifier 框架**：二值 / 部分得分 / 单测通过率 / 格式奖励；隐藏测试延迟注入、可信 Runner 独立进程执行、校验测试资产哈希，Verifier 自身超时与资源隔离。
- **RL-P2-S5｜Python SDK `kepler-rl`**：类 Gym 接口（`reset / step / verify / close` + 批量与异步版本），提供一个主流训练框架（优先 `verl`）的工具/Agent Loop 集成示例。
- **RL-P2-S6｜单机基准**：Episode 启动延迟、Step 开销、单机最大并发 Episode。

**验收**：训练脚本通过 SDK 在单机并发跑通 GRPO 风格组采样（如 G = 8），同组轨迹相互隔离，奖励正确。

### RL-P3｜执行面去 CLI 化与单机高吞吐（约 2 周）

- **RL-P3-S1｜Docker Engine API 客户端**：经 Unix Socket 直连，替换 `os/exec` + CLI，复用连接、支持流式输出。
- **RL-P3-S2｜容器内执行代理 `kepler-execd`**：静态编译、只读挂载、非 root 运行，通过常驻帧协议通道执行命令，消除每步 `docker exec` 的进程创建开销。
- **RL-P3-S3｜节点资源治理**：CPU / 内存准入与超卖策略、每节点并发上限、镜像缓存、tmpfs 预算；非 root、seccomp、ulimit 加固落地。
- **RL-P3-S4｜需求驱动的预热**：根据 Batch 队列预测各模板需求，在 Batch 开始前提前扩池，Batch 结束后回收。
- **RL-P3-S5｜吞吐报告**：对比 RL-P0 基线（目标：Step 额外开销显著低于 CLI 路径；单节点并发 Episode 受内存而非控制路径限制）。

### RL-P4｜分布式 Rollout 控制面（约 2.5 周）

- **RL-P4-S1｜`sandboxd` 节点代理**：每台机器一个 Go 进程，管理本地 Warm Pool 与 `execd`，向 `keplerd` 注册容量 / 模板 / 标签并持租心跳。
- **RL-P4-S2｜调度与落位**：Batch / Group / Episode 状态机；模板亲和（优先落到有温容器的节点）、最少负载、多训练任务间公平与优先级；准入控制与背压。
- **RL-P4-S3｜RL Fast-Path 存储**：Episode 状态驻留节点内存并周期快照；PG 仅存元数据；轨迹分块写入 MinIO / S3（Parquet / Arrow / JSONL）。
- **RL-P4-S4｜容错**：节点失联 → Episode 以相同种子重新落位；毒任务（反复崩溃）识别与死信；交付端按 `episode_id` 去重。
- **RL-P4-S5｜多节点 E2E**：单机用 Compose 拉起 N 个 `sandboxd` 模拟集群，覆盖落位、扩缩与节点强杀。

**验收**：任意节点 `kill -9` 后 Episode 0 丢失、交付 0 重复；控制面不在 Step 数据路径上。

### RL-P5｜Managed Rollout 与异步 RL 支持（约 2.5 周）

- **RL-P5-S1｜Managed Rollout Worker**：Harness Rollout Worker 拉取 Episode、直连推理集群；**组内前缀缓存亲和**（同一 Group 的 G 个样本路由到同一推理副本以复用 KV 前缀缓存）与多副本负载均衡。
- **RL-P5-S2｜长尾治理**：组级截止时间；可配置策略 `truncate`（截断并标记）/ `drop` / `partial-resume`（参考业界 partial rollout 思路：本步未完成的轨迹在下一步以新策略继续，分段记录 `policy_version`）。
- **RL-P5-S3｜策略版本与陈旧度栅栏**：`UpdatePolicyVersion` 接口；陈旧度上限；权重更新时按策略中止或保留在途请求（复用 Cancel 链路）。
- **RL-P5-S4｜流式轨迹交付**：`StreamTrajectories` 服务端流 + 背压，支持训练端动态组 Batch。
- **RL-P5-S5｜端到端 GRPO Demo**：零 GPU CI 版（Mock LLM）+ 真实版（租用单卡、小参数量指令模型，在“带 Python 工具的数学题”或“MBPP 风格编程题”上跑出奖励上升曲线）。

### RL-P6｜规模化压测、防作弊与收官报告（约 2 周）

- **RL-P6-S1｜Rollout 压测器**：`keplerctl rollout bench`，基于 Mock LLM TITO 模拟千级并发 Episode，测量 Episodes/s、调度延迟、节点利用率、轨迹吞吐（MB/s）。
- **RL-P6-S2｜Rollout 混沌测试**：随机强杀 `sandboxd`、推理副本故障、慢工具、网络抖动；不变量：0 丢失、0 重复交付、Token / mask 一致、`attempt` 标注正确。
- **RL-P6-S3｜Reward Hacking 红队测试集**：覆盖篡改测试文件、注入 `conftest.py` / monkeypatch、伪造退出码（如提前 `sys.exit(0)`）、恒等对象绕过断言、读取隐藏答案、联网检索、篡改 Verifier 输出、超时边界利用等，要求全部被拦截或判零分。
- **RL-P6-S4｜可观测与控制台**：OTel Rollout 指标（奖励分布、截断率、陈旧度、各模板命中率、节点利用率），每条 Episode 一条 Trace；Console 新增 Rollout 视图（Batch / Group / Episode 钻取、按 `loss_mask` 着色的轨迹查看器）。
- **RL-P6-S5｜报告与发布**：`docs/reports/rollout.md`（吞吐、延迟、容错、防作弊、训练曲线），更新 README / ARCHITECTURE / ROADMAP，打标签 `v0.3.0-rl-rollout`。

### RL-P7｜进阶方向（按需）

- **沙箱快照 / 分叉**：基于 CRIU 或 MicroVM 快照，从同一中间状态分叉出多条分支，支撑树搜索与分支式 Rollout。
- **集群化沙箱后端**：通过 `sandbox.Provider` 接入 OpenSandbox / Kubernetes / Firecracker（与 ROADMAP Month-3 的 OpenSandbox 条目合并推进）。
- **SWE 类仓库级环境**：按仓库分层构建镜像、依赖缓存与环境数据集管理。
- **多租户配额**：多个训练任务共享集群时的配额、抢占与成本核算。

---

## 6. 量化指标体系（报告与简历口径）

| 维度 | 指标 | 目标性质 |
| :--- | :--- | :--- |
| 启动 | Episode 启动延迟 P50 / P99（温池命中 vs 冷启动） | 实测对比 |
| 执行 | 每步额外开销 P50 / P99（CLI vs Engine API vs `execd`） | 实测对比 |
| 吞吐 | 单节点最大并发 Episode、集群 Episodes/s、轨迹 MB/s | 实测，随节点数的扩展曲线 |
| 调度 | 落位延迟、模板亲和命中率、节点利用率 | 实测 |
| 长尾 | 截断率、长尾策略下的有效样本比例、模拟 GPU 等待时间 | 实测对比不同策略 |
| 正确性 | Token 漂移 0、mask / logprob 对齐 100% | 硬性不变量 |
| 容错 | 节点强杀下 Episode 丢失 0、重复交付 0 | 硬性不变量 |
| 安全 | Reward Hacking 红队用例拦截率 100%、沙箱逃逸 0 | 硬性不变量 |
| 效果 | 端到端 GRPO 奖励曲线（单卡小模型） | 演示性 |

---

## 7. 与现有主线路线图的关系（封存态）

- **当前主线优先**：Kepler 当前 7 个月四阶段主线已锁定为 **Durable Action & Sandbox Runtime**（见 [ROADMAP.md](./ROADMAP.md)），本方案处于**封存（Archived）**状态，暂不排期开发。
- **底层能力自然兼容**：主线 Stage 1 的安全攻防与混沌压测（`M2-W5` / `M2-W6`），以及 Stage 2 的 Docker Engine Socket API、容器内 `kepler-execd`、非 root/seccomp 纵深加固与 Workspace 快照能力，未来若重启本探索均可 100% 直接复用。
