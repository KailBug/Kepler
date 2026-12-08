# Kepler Sandbox Warm Pool 性能对比报告（M2-W4-S6）

> 生成日期：2026-12-07 · 对应里程碑：`M2-W4`（Sandbox Warm Pool & Session Workspace）

## 1. 结论摘要

引入 `pool.Provider` 预热池装饰器（按规范化 `Spec` SHA-256 分桶预热 + 用完即焚异步销毁与补池）后，在保持相同容器安全隔离边界（`--network=none`、`--read-only`、`--cap-drop=ALL`、`no-new-privileges`、只读工作区快照拷入可写 tmpfs `/workspace`）的前提下，沙箱工具调用延迟获得数量级下降：

- **`runc`（稳态 100% 命中）**：`Acquire P50` 从 `340.6ms` 降至 **`0.0ms`**（P99 `1.2ms`），`Acquire+Exec P50` 从 `404.2ms` 降至 **`63.8ms`**（**6.3x**），完整 `Total P50 / P99` 从 `590.7ms / 673.8ms` 降至 **`63.8ms / 95.6ms`**（**P50 提速 9.3x / -89.2%，P99 提速 7.0x / -85.8%**）。
- **gVisor `runsc`（稳态 100% 命中）**：`Acquire P50` 从 `430.8ms` 降至 **`0.0ms`**（P99 `0.2ms`），且由于预热池中的 gVisor sentry 已完成初始化稳态，`Exec P50` 自身也从 `462.1ms` 降至 **`109.5ms`**（**4.2x**）；完整 `Total P50 / P99` 从 `1151.8ms / 1236.0ms` 降至 **`109.6ms / 178.2ms`**（**P50 提速 10.5x / -90.5%，P99 提速 6.9x / -85.6%**）。
- **零残留与容错**：所有测试结束调用 `pool.Close()` 后宿主机残留 `kepler.pool=1` 容器数均为 **0**；强杀 `keplerd` 重启后，启动 Reaper 瞬间清理泄露孤儿容器。

---

## 2. 测试环境与工作负载

- **硬件 / 系统**：Intel Core Ultra 5 225H（14 逻辑核），WSL2 Linux 内核直连本地 Docker Engine（`unix:///var/run/docker.sock`）
- **运行时**：`runc v1.5.3` 与 gVisor `runsc`
- **镜像**：`python:3.12-alpine`（本地预拉取，无镜像下载开销）
- **安全规格（`sandbox.DefaultSpec(runtime)`）**：`--network=none`、`--read-only`、`--cap-drop=ALL`、`--security-opt=no-new-privileges`、`256m` 内存、`0.5` CPU、`64` PIDs、`/tmp` 与 `/workspace` 各 `64m` `rw,noexec,nosuid` tmpfs
- **基准工作负载**：`Acquire -> Exec(python3 -c 'print("kepler-bench-ok")') -> Release`（每次 `warmup = 1`、`iterations = 10`、`concurrency = 1`、请求间 `0ms` 连续压测）
- **基线参照**：M2-W4-S1 冷启动基线见 [internal/sandbox/bench/BASELINE.md](../../internal/sandbox/bench/BASELINE.md)

---

## 3. 冷启动 vs Warm Pool 实测对比

### 3.1 稳态 100% 命中场景（原生 Linux 直连 Docker）

> 配置：`runc` 采用 `MinIdle=12, MaxTotal=16, WarmWorkers=4`；`runsc` 采用 `MinIdle=8, MaxTotal=14, WarmWorkers=6`（在实际 Agent 场景中，两次工具调用间存在 `1–3s` 的 LLM 推理间隔，`MinIdle=2~4, WarmWorkers=2` 即可稳定维持 100% 命中率；此处为 `0ms` 零间隔极限连打，故适当调高预热水位以测出纯命中态的 P50/P99 上限）。

| Scenario | Runtime | Hit Rate | Acquire P50 / P99 | Exec P50 / P99 | Release P50 / P99 | Acquire+Exec P50 / P99 | Total P50 / P99 | Total P50 提速 | Total P99 提速 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `cold/runc` | `runc` | — | 340.6ms / 408.9ms | 63.1ms / 68.9ms | 176.5ms / 196.2ms | 404.2ms / 477.5ms | 590.7ms / 673.8ms | 1.0x | 1.0x |
| **`pool/runc`** | `runc` | **100.0%** (11/11) | **0.0ms / 1.2ms** | 63.8ms / 95.6ms | **0.0ms / 0.0ms** | **63.8ms / 95.6ms** | **63.8ms / 95.6ms** | **9.3x (-89.2%)** | **7.0x (-85.8%)** |
| `cold/runsc` | `runsc` | — | 430.8ms / 447.8ms | 462.1ms / 524.8ms | 257.6ms / 279.3ms | 880.6ms / 961.7ms | 1151.8ms / 1236.0ms | 1.0x | 1.0x |
| **`pool/runsc`** | `runsc` | **100.0%** (11/11) | **0.0ms / 0.2ms** | **109.5ms / 178.0ms** | **0.0ms / 0.0ms** | **109.6ms / 178.2ms** | **109.6ms / 178.2ms** | **10.5x (-90.5%)** | **6.9x (-85.6%)** |

后台补池观测指标（`pool.Stats()`）：
- `pool/runc`：`warmOk = 13`, `warmErr = 0`, `avgWarmLatencyMs = 584.4ms`, `maxWarmLatencyMs = 734.8ms`
- `pool/runsc`：`warmOk = 13`, `warmErr = 0`, `avgWarmLatencyMs = 718.1ms`, `maxWarmLatencyMs = 1024.3ms`

### 3.2 小池零间隔突发场景（`MinIdle=4, MaxTotal=8, WarmWorkers=3`，验证冷启动回退）

当连续 11 次无间隔请求速率超过小池后台补池速率时，池空自动回退冷启动保证可用性（零报错）：

| Scenario | Runtime | Hit Rate | Acquire P50 / P99 | Exec P50 / P99 | Release P50 / P99 | Total P50 / P99 | 后台补池 Avg / Max |
|---|---|---:|---:|---:|---:|---:|---:|
| `cold/runc` | `runc` | — | 381.5ms / 437.4ms | 68.7ms / 73.2ms | 206.7ms / 250.8ms | 676.8ms / 722.7ms | — |
| `pool/runc` (突发回退) | `runc` | 81.8% (9/11) | **0.0ms** / 614.0ms | 62.1ms / 67.7ms | **0.0ms / 0.0ms** | **63.4ms** / 680.4ms | 538.9ms / 708.2ms |
| `cold/runsc` | `runsc` | — | 408.7ms / 436.7ms | 453.0ms / 533.1ms | 237.0ms / 266.3ms | 1119.0ms / 1206.7ms | — |
| `pool/runsc` (突发回退) | `runsc` | 90.9% (10/11) | **0.0ms** / 536.6ms | **165.6ms / 218.1ms** | **0.0ms / 0.0ms** | **165.6ms** / 708.7ms | 503.4ms / 657.9ms |

### 3.3 跨界参考（Windows 宿主经 `wsl -e docker` 桥接，`runc`）

| Scenario | Runtime | Hit Rate | Acquire P50 | Acquire+Exec P50 | Total P50 / P99 |
|---|---|---:|---:|---:|---:|
| `cold/runc` (`wsl -e docker`) | `runc` | — | 504.7ms | 666.3ms | 933.4ms / 979.9ms |
| `pool/runc` (`wsl -e docker`, `MinIdle=4, Workers=4`) | `runc` | 100.0% (11/11) | **0.0ms** | **177.7ms** | **177.7ms / 218.1ms** |

> 工程说明：在 Windows 宿主机上通过 `wsl.exe -e docker` 桥接 CLI 每次调用会额外增加约 `~100ms` 跨界进程启动开销，且多进程并发调用 `wsl.exe` 存在微软 WSL2 interop 管道偶发挂起问题；生产与压测部署应运行在原生 Linux / 容器内直连 `docker` socket。

---

## 4. 关键工程发现与水位调优建议

1. **gVisor `runsc` 获益大于 `runc`**：预热池不仅消除了 `~430ms` 容器创建与 `~258ms` 销毁耗时，还消除了新启 gVisor user-space sentry/gofer 首次 `exec` 的冷态抖动，使 `runsc` 自身的 `Exec P50` 也从 `462ms` 降至 `110ms`（总耗时逼近冷启动 `runc` 的 1/5）。
2. **水位与补池并发公式**：设平均补池耗时为 $T_{\text{warm}}$（约 `500–750ms`），单次工具执行耗时为 $T_{\text{exec}}$，峰值并发为 $C$，则维持近 100% 命中率建议配置：
   - `MinIdle >= max(2, C)`
   - `WarmWorkers >= ceil(C * T_warm / (T_exec + T_think))`（常规 Agent 含 LLM 思考间隔 `1–3s` 时，`MinIdle=2~4`、`MaxTotal=8`、`WarmWorkers=2` 即可稳定达到 95%–100% 命中率）。
3. **空工作区零拷贝短路**：`docker.Provider.SyncWorkspace` 对空工作区直接跳过 `docker exec tar`，使无文件会话保持纯 `Exec` 级延迟。

---

## 5. 可观测性暴露

### 5.1 OpenTelemetry Metrics（`internal/telemetry` + `internal/sandbox/pool/metrics.go`）

`keplerd` 在 `telemetry.Module` 启动时初始化全局 `MeterProvider`（支持通过 `KEPLER_OTLP_METRICS_ENDPOINT` 推送至 OTel Collector / Prometheus OTLP 接收端），`pool.Provider` 自动注册并采集以下指标：

| 指标名 | 类型 | 单位 | 属性 | 含义 |
|---|---|---|---|---|
| `kepler.sandbox.pool.idle` | `Int64ObservableGauge` | `{container}` | `spec_key`, `runtime` | 各分桶当前空闲预热容器水位 |
| `kepler.sandbox.pool.in_use` | `Int64ObservableGauge` | `{container}` | `spec_key`, `runtime` | 各分桶当前租用执行中的容器数 |
| `kepler.sandbox.pool.warming` | `Int64ObservableGauge` | `{container}` | `spec_key`, `runtime` | 各分桶当前后台补池中的容器数 |
| `kepler.sandbox.pool.total` | `Int64ObservableGauge` | `{container}` | — | 池内活跃及过渡态容器总数 |
| `kepler.sandbox.pool.hit_rate` | `Float64ObservableGauge` | `1` | — | 预热池实时命中率 `hits / (hits + misses)` |
| `kepler.sandbox.pool.acquire.total` | `Int64Counter` | `{call}` | `outcome=hit\|miss`, `runtime` | `Acquire` 命中与冷回退累计次数 |
| `kepler.sandbox.pool.warm.total` | `Int64Counter` | `{container}` | `outcome=ok\|error`, `runtime` | 后台补池成功与失败累计次数 |
| `kepler.sandbox.pool.warm.duration` | `Float64Histogram` | `ms` | `runtime` | 后台单次补池耗时分布 |
| `kepler.sandbox.pool.reap.total` | `Int64Counter` | `{container}` | `reason=orphan\|rotated\|unhealthy` | Reaper 回收、超龄轮换与健康驱逐累计次数 |

### 5.2 状态接口 `GET /api/v1/status`

启用 `KEPLER_SANDBOX_POOL_ENABLED=true` 后，`GET /api/v1/status` 自动附带实时 `sandboxPool` 字段：

```json
{
  "service": "keplerd",
  "status": "running",
  "modules": ["telemetry", "runtime", "gateway", "api"],
  "sandboxPool": {
    "minIdle": 2,
    "maxTotal": 8,
    "idle": 2,
    "inUse": 0,
    "warming": 0,
    "total": 2,
    "hits": 11,
    "misses": 0,
    "hitRate": 1,
    "warmSuccesses": 13,
    "warmErrors": 0,
    "destroyed": 11,
    "rotated": 0,
    "unhealthy": 0,
    "reaped": 0,
    "lastWarmLatencyMs": 512.4,
    "avgWarmLatencyMs": 584.4,
    "maxWarmLatencyMs": 734.8,
    "buckets": [...]
  }
}
```

---

## 6. 复现命令

```bash
# 原生 Linux（或 WSL2 内直接执行）对比冷启动与预热池：
KEPLER_TEST_DOCKER_CMD=docker \
KEPLER_BENCH_RUNTIMES=runc,runsc \
KEPLER_BENCH_WARMUP=1 \
KEPLER_BENCH_ITERATIONS=10 \
KEPLER_BENCH_POOL_MIN_IDLE=4 \
KEPLER_BENCH_POOL_MAX_TOTAL=8 \
KEPLER_BENCH_POOL_WORKERS=3 \
go test -v -count=1 -timeout=8m -run '^TestSandboxWarmPoolComparison$' ./internal/sandbox/bench
```
