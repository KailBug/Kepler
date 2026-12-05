# Sandbox Cold-Start Baseline (M2-W4-S1)

Measured prior to introducing `pool.Provider` (M2-W4-S2), serving as the reference baseline for the Warm Pool comparison report (`M2-W4-S6` -> `docs/reports/warm-pool.md`).

## Test Environment & Workload

- **Host**: Windows (`amd64`, Intel Core Ultra 5 225H) -> WSL2 Docker (`wsl -e docker`)
- **Runtimes**: `runc` (`v1.5.3`) and gVisor `runsc`
- **Image**: `python:3.12-alpine` (pre-pulled locally, no image pull overhead)
- **Isolation Spec**: `sandbox.DefaultSpec(runtime)` (`--network=none`, `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges`, `256m` memory, `0.5` CPU, `64` PIDs, `64m` tmpfs on `/tmp` & `/workspace`)
- **Workload**: `Acquire -> Exec(python3 - <<< "print('kepler-bench-ok')") -> Release`
- **Sampling**: `warmup = 1`, `iterations = 10`, `concurrency = 1`

## Results (`TestSandboxColdStartBaseline`)

| Scenario | Runtime | N (Conc) | Acquire P50 / P99 | Exec P50 / P99 | Release P50 / P99 | Acquire+Exec P50 / P99 | Total P50 / P99 |
|---|---|---:|---:|---:|---:|---:|---:|
| `cold/runc` | `runc` | 10 (1) | 520.0ms / 553.3ms | 169.2ms / 178.4ms | 288.9ms / 342.1ms | 689.3ms / 726.2ms | 985.7ms / 1068.3ms |
| `cold/runsc` | `runsc` | 10 (1) | 556.2ms / 592.8ms | 512.3ms / 668.5ms | 319.4ms / 345.6ms | 1056.0ms / 1246.3ms | 1364.7ms / 1575.5ms |

- `cold/runc`: Total Mean = `992.3ms`, P95 = `1068.3ms`
- `cold/runsc`: Total Mean = `1387.4ms`, P95 = `1575.5ms`

### Key Takeaways for Warm Pool Design (M2-W4-S2)

1. **`Acquire` dominates `runc` tool latency**: `520.0ms` (`75%` of `Acquire+Exec`) is spent starting a fresh container before Python even runs; under `runsc`, `Acquire` adds `556.2ms` (`53%` of `Acquire+Exec`).
2. **`Release` adds ~290–320ms synchronous teardown**: `docker rm -f` takes `288.9ms` (`runc`) to `319.4ms` (`runsc`) per invocation. With Warm Pool pre-warming (`Acquire` hit < 1ms) + asynchronous use-once-burn teardown & replenish, user-visible tool call latency approaches pure `Exec` time (`~170ms` for `runc`, `~512ms` for `runsc`).

## Reproduce

```powershell
# Baseline table (n=10, warmup=1)
$env:KEPLER_TEST_DOCKER_CMD = 'wsl -e docker'
$env:KEPLER_BENCH_RUNTIMES = 'runc,runsc'
$env:KEPLER_BENCH_ITERATIONS = '10'
go test -v -count=1 -timeout=5m -run TestSandboxColdStartBaseline ./internal/sandbox/bench

# Standard Go benchmark with custom P50/P99 metrics
go test -run '^$' -bench=BenchmarkSandboxColdStart -benchtime=5x -timeout=5m ./internal/sandbox/bench
```
