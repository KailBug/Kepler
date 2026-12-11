# Kepler 高并发混沌容错与不变量验证报告（M2-W6-S4）

> 生成日期：2026-12-11 · 对应里程碑：`M2-W6`（50+ 并发混沌压测与不变量验收 · `v0.2.0`）
>
> 压测入口与校验代码：[cmd/keplerctl/main.go](../../cmd/keplerctl/main.go) · [internal/chaos/orchestrator.go](../../internal/chaos/orchestrator.go) · [internal/chaos/inject.go](../../internal/chaos/inject.go) · [internal/chaos/verify.go](../../internal/chaos/verify.go)

## 1. 结论摘要

为验证 Kepler 在**多实例水平扩展 + 真实进程崩溃 + 数据库断连 + 不可靠模型上游**复合故障下的强一致性承诺，本报告使用 `keplerctl chaos run` 对 **双 `keplerd` 实例 + 8 个无状态 `Kepler-Harness` Node Worker + 真实 PostgreSQL 16 + 嵌入式 `kepler-mockllm` + 独立副作用计数上游** 的全真实链路执行了 **4 组场景、累计 210 个并发长任务会话、420 次外部副作用工具调用** 的混沌压测。

- **7 项形式化不变量全通过（28 / 28 PASS）**：4 组场景下所有会话均达成 **100% 终态完成（210 / 210）**，**0 失败、0 死信、0 超时**。
- **外部副作用严格零重复、零漏执行**：独立外部计数上游实测 **420 / 420 次精确命中（`duplicates = 0`、`missing = 0`）**，跨 `SIGKILL`、跨 `keplerd` 重启与跨 PG 断连均完整闭合 Dual-Write Gap。
- **单活跃租约与事件流强连续**：在运行期对 PostgreSQL 进行 **98 次实时巡检采样**，双活跃租约违规数为 **0**；210 个会话的事件流 `seq` **100% 从 `1..N` 严格连续无断号/重复**；压测结束后数据库 `in_progress` 幂等锁残留为 **0**。
- **断点恢复率 100.00%**：所有在 `SIGKILL` 风暴中被强杀中断的任务均在租约过期后自动提升 `lease_epoch` 并在备用 Worker 上无损续跑至完成。

---

## 2. 压测拓扑与 7 项形式化不变量

```mermaid
flowchart LR
    CLI["keplerctl chaos run\n并发提交 50–60 会话 + 实时不变量采样"]
    INJ["确定性故障注入器 (PCG Seed)\nSIGKILL Worker · 重启 keplerd · 断开 PG"]
    LB["内置故障切换轮询代理 (Failover LB)"]
    K1["keplerd-1 (Go)\nRuntime + MCP Gateway + PG NOTIFY"]
    K2["keplerd-2 (Go)\nRuntime + MCP Gateway + PG NOTIFY"]
    PG[("PostgreSQL 16\nsessions / events / tasks\ntool_idempotency / tool_audit_logs")]
    W["8 × Kepler-Harness Node Workers\nStateless · 崩溃后 300ms 自动补拉"]
    LLM["kepler-mockllm (Seeded Faults)\n429 · 5xx · Drop Stream · Malformed JSON"]
    SE["独立副作用计数上游\n按 <sessionTag>:step<n> 精确统计命中次数"]

    CLI --> LB
    LB --> K1 & K2
    K1 & K2 <--> PG
    W <-->|"Connect-RPC + MCP /mcp"| LB
    W -->|"OpenAI SSE"| LLM
    K1 & K2 -->|"http_proxy + Idempotency Lock"| SE
    INJ -.->|"SIGKILL / Restart / pg_terminate_backend"| W & K1 & K2 & PG
```

每轮压测结束时，`chaos.Verify(res)` 自动对 API 快照、外部副作用计数器和 PostgreSQL 事务表（按本轮 `session_id = ANY($1)` 精确隔离）执行以下 **7 项不变量检查**：

| 序号 | 不变量名称 | 验证标准 |
|---:|---|---|
| 1 | `all_sessions_completed` | 所有会话达到 `status = idle` 且 `terminalStatus = completed`，`failed / dead_letter / timeout` 均为 `0` |
| 2 | `contiguous_event_seq` | API 事件列表与 PG `events` 表均满足 `min(seq) = 1`、`max(seq) = count(*)`、逐条 `seq = i + 1` 无断号，且每步工具均有非错误 `tool-result` |
| 3 | `zero_duplicate_side_effects` | 独立外部计数上游实测 `totalHits == uniqueKeys` 且 `len(duplicateKeys) == 0` |
| 4 | `zero_missing_side_effects` | 外部计数上游实测 `uniqueKeys == expectedKeys` 且 `len(missingKeys) == 0` |
| 5 | `single_active_lease` | 运行期每 `200ms` 轮询 PG `tasks WHERE status = 'leased' GROUP BY session_id HAVING count(*) > 1` 违规为 `0`；静默期活跃租约与 `activeWorkerId` 残留均为 `0` |
| 6 | `all_tasks_terminal` | PG `tasks` 表总行数等于会话数，非终态任务数为 `0` |
| 7 | `idempotency_table_clean` | PG `tool_idempotency` 表残留 `in_progress` 锁为 `0`，`completed` 行数精确等于预期副作用总数 |

---

## 3. 四组场景实测矩阵（双 `keplerd` + 8 Workers + PostgreSQL 16）

测试环境：Windows 11 + Go `1.27` + Node.js `24` + WSL2 Docker `postgres:16-alpine`（每组场景独立库运行），单会话执行 `2` 次带副作用的 `http_proxy` 调用 + 最终总结（共 7 条标准事件）。

| 场景 | Seed | 并发规模 | 注入故障统计 | 完成会话 | 外部副作用（命中/预期） | 延迟分布（P50 / P95 / P99） | 实时租约采样 | 断点恢复（`epoch>1`） | 7 项不变量 |
|---|---:|---|---|---:|---:|---|---:|---:|---:|
| **S1 正常基线** | `100` | 50 会话（并发 16） | 无故障 | **50 / 50** | **100 / 100**（dup=0, miss=0） | `1472ms / 2345ms / 2585ms` | 14 次 / 0 违规 | 0（maxEpoch=1） | **7/7 PASS** |
| **S2 Worker `SIGKILL` 风暴** | `202` | 50 会话（并发 16） | `kill_worker=5`（每 900ms，p=0.85） | **50 / 50** | **100 / 100**（dup=0, miss=0） | `1543ms / 2635ms / 4718ms` | 24 次 / 0 违规 | 2 任务（100% 恢复） | **7/7 PASS** |
| **S3 多平面复合混沌** | `42` | 50 会话（并发 16） | `kill_worker=4`, `restart_keplerd=1`, `pg_disconnect=3`, `429=11`, `malformed=6` | **50 / 50** | **100 / 100**（dup=0, miss=0） | `1532ms / 2585ms / 5033ms` | 25 次 / 0 违规 | 1 任务（100% 恢复） | **7/7 PASS** |
| **S4 极限全故障压测** | `2026` | 60 会话（并发 20） | `kill_worker=3`, `restart_keplerd=2`（双实例依次重启）, `pg_disconnect=3`（600ms 100%）, `429=18`, `5xx=12`, `drop_stream=3`, `malformed=10` | **60 / 60** | **120 / 120**（dup=0, miss=0） | `1838ms / 3367ms / 6961ms` | 35 次 / 0 违规 | 1 任务（100% 恢复） | **7/7 PASS** |

**关键观察**：
1. 在 **S2（5 次 Worker 强杀）** 下，整体 `P50` 仅比基线增加 `71ms`（`1472ms -> 1543ms`），受影响的 2 个在途任务在 `lease_ttl = 3s` 后被备用 Worker 以 `epoch = 2` 接管，尾延迟 `P99 = 4718ms`，外部副作用零重复。
2. 在 **S4（7 类故障同时叠加，双 `keplerd` 全部依次重启 + 43 次 LLM 异常 + 每 600ms 强断 PG 连接）** 下，60 个并发会话在 `8.61s` 内全部收敛，120 次外部副作用精确命中 120 次，`tool_idempotency` 表 120 行全部为 `completed`、0 锁残留。

---

## 4. 混沌工程真实暴露并根治的 4 类系统缺陷

本轮压测并非“走过场”，在真实多进程与 PostgreSQL 16 复合故障下直接暴露并根治了 4 个隐蔽的分布式一致性缺陷：

1. **多实例滚动重启 DDL 死锁（`ACCESS EXCLUSIVE` vs 并发写事务）**
   - **现象**：`keplerd-1` 重启执行 `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` 时申请表级 `ACCESS EXCLUSIVE` 锁，与 `keplerd-2` 正在执行的 `UPDATE tasks` 发生死锁。
   - **根治**：引入 [migrations/apply.go](../../migrations/apply.go)，先通过无锁 `SELECT version FROM schema_migrations` 快速短路，仅在存在未执行版本时通过 `pg_advisory_lock` 串行执行 DDL。
2. **Worker `SIGKILL` 引发上下文取消污染幂等缓存**
   - **现象**：Worker 在 `http_proxy` 执行中途被强杀，HTTP 连接断开触发 `r.Context()` 取消，`http_proxy` 将取消错误包装为 `(CallResult{IsError: true}, nil)` 返回，导致 `Gateway.CallTool` 将该取消错误当作业务结果提交进 `tool_idempotency(status='completed')`。
   - **根治**：在 [internal/gateway/tool_credproxy.go](../../internal/gateway/tool_credproxy.go) 与 [internal/gateway/gateway.go](../../internal/gateway/gateway.go) 显式判定 `ctx.Err() != nil`，取消类错误走 `FailIdempotency` 释放锁而不写入成功缓存，确保继任 Worker 正常接管。
3. **PG `57P01` 断连被误分类为不可重试的 `CodeInternal`**
   - **现象**：`pg_terminate_backend` 触发 `SQLSTATE 57P01`，`mapStoreError` 默认映射为 `connect.CodeInternal`，导致 Worker 侧 `isRetryableTaskError` 直接返回 `false` 并将整个任务标为不可恢复 `failed`。
   - **根治**：在 [internal/runtime/worker_service.go](../../internal/runtime/worker_service.go) 将瞬态 DB 断连映射为 `connect.CodeUnavailable`；同时在 [internal/runtime/postgres/store.go](../../internal/runtime/postgres/store.go) 与 Harness 客户端（`@kepler/session-remote`、`@kepler/worker`、`@kepler/tools-mcp`）补齐瞬态退避重试。
4. **提交后断连（Ambiguous Commit）下的事件与终态幂等性**
   - **现象**：若 PG 连接或 `keplerd` 在 `tx.Commit()` 成功之后、HTTP 响应到达客户端之前断开，客户端重试 `AppendEvents` / `CompleteTask` 会误触 `ErrSeqConflict` 或 `ErrStaleEpoch`。
   - **根治**：在 `memory` 与 `postgres` 双 Store 中为 `AppendEvents` 增加按 `(id, seq)` 精确匹配的幂等重放识别（不同事件 `id` 仍严格报 `ErrSeqConflict`），并为 `finishTask`（`CompleteTask` / `SuspendTask`）增加同 `(taskID, leaseID, epoch, targetStatus)` 幂等返回。

---

## 5. 一键复现命令

```bash
# 1. 运行 chaos 包与不变量校验器单元测试（含确定性 seed 复现校验）
go test -v -count=1 ./internal/chaos ./cmd/keplerctl

# 2. 编译 keplerd 与 keplerctl
go build -o bin/keplerd ./cmd/keplerd
go build -o bin/keplerctl ./cmd/keplerctl

# 3. 启动本地隔离 PostgreSQL 16 并复现 Scenario 3（50 会话双 keplerd 全故障，seed=42）
docker run --rm -d --name kepler-chaos-pg \
  -e POSTGRES_USER=kepler -e POSTGRES_PASSWORD=kepler -e POSTGRES_DB=kepler_chaos \
  -p 55437:5432 postgres:16-alpine

./bin/keplerctl chaos run \
  --sessions 50 --concurrency 16 --workers 8 --steps 2 \
  --keplerd-instances 2 --store postgres \
  --database-url "postgres://kepler:kepler@127.0.0.1:55437/kepler_chaos?sslmode=disable" \
  --seed 42 --timeout 120s --lease-ttl 4s --idempotency-ttl 4s \
  --kill-worker-interval 1.2s --kill-worker-prob 0.7 --max-worker-kills 4 \
  --restart-keplerd-interval 3.5s --restart-keplerd-prob 0.7 --max-keplerd-restarts 2 \
  --pg-disconnect-interval 1.5s --pg-disconnect-prob 0.8 \
  --llm-rate-429 0.08 --llm-rate-malformed 0.03
```
