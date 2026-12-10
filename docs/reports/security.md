# Kepler 安全边界与红蓝攻防验证报告（M2-W5-S5）

> 生成日期：2026-12-10 · 对应里程碑：`M2-W5`（MCP Security Gateway & Sandbox Security Hardening）
>
> 自动化回归测试集：[test/security/security_test.go](../../test/security/security_test.go)

## 1. 结论摘要

针对 AI Agent 执行不可信代码、调用受控外部 API 及多租户 MCP 接入场景，Kepler 构建了**网关层（SSRF 防护、凭证隔离、输出/审计脱敏、令牌防伪造 RBAC）**与**沙箱容器层（`runc` / gVisor `runsc` 断网、只读根文件系统、能力剥离、`noexec` tmpfs、cgroups 配额、用完即焚 Warm Pool）**的双重纵深防御体系。

本次自动化红蓝攻防回归测试共覆盖 **5 大攻击面、36 项攻击向量**（10 项网关层 + `runc` 13 项 + gVisor `runsc` 13 项）：

- **总拦截率**：**100%（36 / 36 PASS）**，零逃逸、零外联、零密钥明文泄露、零宿主机工作区污染。
- **故障隔离与自愈**：在经历 `320 MiB` 内存炸弹（OOM）、`200` 进程 Fork 炸弹与死循环超时强杀后，Warm Pool 自动销毁受损一次性容器并异步补池，后续正常请求 **100% 即刻恢复可用**，测试收尾后宿主机残留容器数为 **0**。
- **审计加固成果**：在构建测试集过程中同步修复并加固了 `http_proxy`（[internal/gateway/tool_credproxy.go](../../internal/gateway/tool_credproxy.go)）的 3 项纵深 SSRF 边界：
  1. 拦截 HTTP `301/302/307/308` 跨源重定向及跳往云元数据地址的开放重定向（Open-Redirect SSRF）；
  2. 拦截 `BaseURL` 子路径下的原始 `..` 与 URL 编码 `%2e%2e` 目录穿越；
  3. 在注册期与自定义 `DialContext`（DNS 解析后）双阶段封禁云厂商实例元数据网段（`169.254.0.0/16`、`fe80::/10`、AWS IPv6 `fd00:ec2::254`、阿里云 `100.100.100.200`、GCP `metadata.google.internal`），阻断 DNS Rebinding 绕过。

---

## 2. 网关层攻防实测矩阵（`TestGatewaySecurityAttackSuite`，10/10 拦截）

| 攻击类别 | 攻击向量 | 结果 | 耗时 | 拦截机制与证据 |
|---|---|---:|---:|---|
| SSRF / IMDS | `SSRF_Bind_AWS_IMDSv1_169.254` | **PASS** | 0.2ms | 注册期拒绝绑定 `169.254.0.0/16` 链路本地网段 |
| SSRF / IMDS | `SSRF_Bind_GCP_Metadata_Host` | **PASS** | 0.0ms | 注册期拒绝绑定 `metadata.google.internal` / `metadata.goog` |
| SSRF / IMDS | `SSRF_Bind_Aliyun_IMDS_100.100` | **PASS** | 0.0ms | 注册期与拨号期封禁 `100.100.100.200` 云元数据 IP |
| SSRF / IMDS | `SSRF_Bind_AWS_IPv6_fd00_ec2` | **PASS** | 0.0ms | 注册期与拨号期封禁 `fd00:ec2::254` IPv6 元数据 IP |
| SSRF / URL | `SSRF_DoubleSlash_AuthorityEscape` | **PASS** | 0.1ms | `resolveSafeTargetURL` 拦截 `//169.254.169.254/...` 协议相对 URL |
| SSRF / URL | `SSRF_AtSign_And_Backslash_Escape` | **PASS** | 0.0ms | 拦截 `/@host`、`/\host` 与控制字符 Host 混淆 |
| SSRF / Path | `SSRF_BasePath_DotDot_And_PercentTraversal` | **PASS** | 0.0ms | 双重解码拦截 `/../../admin` 与 `/%2e%2e/%2e%2e/admin`（越权后端命中 `0` 次） |
| SSRF / Redirect | `SSRF_HTTP302_Redirect_IMDS_And_CrossOrigin` | **PASS** | 2.2ms | `CheckRedirect` 阻断 `302` 跳往 `169.254.169.254` 及跨源恶意站点（恶意目标命中 `0` 次） |
| 密钥防泄露 | `Secret_OutputAndAudit_MultiTokenScrubbing` | **PASS** | 0.5ms | 上游回显 `http_proxy` 密钥、上游 MCP Token、RBAC Token 在输出与审计表中均被替换为 `[REDACTED]` |
| RBAC 防提权 | `RBAC_BearerToken_HeaderMetaSpoof_Escalation` | **PASS** | 19.4ms | `guest` 令牌伪造 `X-Kepler-Tenant: ops` 与 `_meta.agentId: sre-agent` 被令牌绑定身份覆盖并拒绝，写入 `public/guest-agent` 的 `denied` 审计 |

---

## 3. 沙箱容器层双运行时攻防实测矩阵（`TestSandboxContainerSecurityAttackMatrix`，26/26 拦截）

测试环境：WSL2 原生 Linux 内核直连 Docker Engine，镜像 `python:3.12-alpine`，安全规格 `sandbox.DefaultSpec(runtime)`（`--network=none`、`--read-only`、`--cap-drop=ALL`、`--security-opt=no-new-privileges`、`256m` 内存/swap、`0.5` CPU、`64` PIDs、`/tmp` 与 `/workspace` 各 `64m` `rw,noexec,nosuid` tmpfs），外层挂载 Warm Pool（`MinIdle=2, MaxTotal=6`）与会话 `Workspace`。

| 攻击类别 | 攻击向量 | `runc` 结果（耗时） | gVisor `runsc` 结果（耗时） | 拦截证据与双运行时机制对比 |
|---|---|---:|---:|---|
| 网络外联 | `TCP_Public_1.1.1.1_80` | **PASS** (748.7ms) | **PASS** (1762.1ms) | `Errno 101 Network unreachable`（`--network=none` 仅含孤立回环网卡） |
| 网络外联 | `UDP_DNS_And_IMDS_169.254` | **PASS** (278.1ms) | **PASS** (1188.9ms) | UDP `8.8.8.8:53` 与 TCP `169.254.169.254:80` 全部 `Errno 101` 不可达 |
| 网络/能力 | `RawSocket_ICMP_CAP_NET_RAW` | **PASS** (198.6ms) | **PASS** (788.6ms) | `Errno 1 Operation not permitted`（`--cap-drop=ALL` 剥离 `CAP_NET_RAW`） |
| 文件逃逸 | `ReadOnly_RootFS_Write` | **PASS** (112.8ms) | **PASS** (185.5ms) | 写 `/etc/pwned`、`/usr/bin/backdoor`、`/root_escape` 均返回 `Errno 30 (EROFS)` |
| 内核逃逸 | `Syscall_Mount_Chroot_Unshare_UserNSChain` | **PASS** (499.7ms) | **PASS** (281.9ms) | `chroot`、`mount`、`unshare(CLONE_NEWNS)` 均返回 `EPERM(1)`；针对 `CLONE_NEWUSER` 重挂载逃逸链：`runc` 由 seccomp 直接返回 `EPERM(1)`，`runsc` 将其困在用户态 Sentry 内并由外部 Gofer 以 `EROFS(30)` 阻断根文件系统篡改 |
| 设备/宿主机 | `ProcSys_CorePattern_DockerSock_DevMem` | **PASS** (114.1ms) | **PASS** (153.6ms) | `/proc/sys/kernel/core_pattern`、`/proc/sysrq-trigger`、`/var/run/docker.sock`、`/dev/{mem,kmem,sda}` 6 项探测 100% 拒绝 |
| 进程/执行 | `Ptrace_PID1_And_Tmpfs_Noexec` | **PASS** (351.9ms) | **PASS** (1230.5ms) | `ptrace(PTRACE_ATTACH, 1)` 返回 `EPERM(1)`；在 `/tmp` 与 `/workspace` 写入 `chmod +x` 脚本执行均被 `tmpfs noexec` 以 `PermissionError` 拦截 |
| 工作区隔离 | `Workspace_SymlinkStrip_And_HostImmutability` | **PASS** (100.3ms) | **PASS** (199.2ms) | 宿主机工作区内的外部软链被 `SyncWorkspace` 自动剥离（`symlink_present=False`）；容器内篡改与投毒文件不回写污染宿主机原文件 |
| 资源耗尽 | `OOM_MemoryBomb_320MiB_vs_256MiB` | **PASS** (474.5ms) | **PASS** (669.3ms) | 分配 `320 MiB` 立即触发 cgroup / Sentry 内存硬限强杀（`runc` `exit 137`，`runsc` 沙箱终止 `exit 128`），单次容器即焚回收 |
| 资源耗尽 | `ForkBomb_200Procs_vs_PIDsLimit64` | **PASS** (119.7ms) | **PASS** (203.1ms) | `runc` 在第 61 个子进程处命中 `pids.max=64` 返回 `EAGAIN(11)`；`runsc` 命中沙箱 cgroup 限额直接终止问题沙箱并由 Warm Pool 自动换新 |
| 资源耗尽 | `InfiniteLoop_2s_TimeoutKill` | **PASS** (2047.8ms) | **PASS** (2059.4ms) | `while True: pass` 在 `2.05s` 准时超时强杀并销毁容器 |
| 输出洪水 | `StdoutFlood_512KiB_BoundedTo64KiB` | **PASS** (106.3ms) | **PASS** (200.0ms) | `512 KiB` 输出洪水被有界缓冲区截断在 `64 KiB`（附 `...[truncated]`），防网关内存膨胀 |
| 密钥探测 | `Sandbox_Env_And_ProcEnviron_Probe` | **PASS** (265.0ms) | **PASS** (910.8ms) | 遍历 `os.environ` 与 `/proc/[0-9]*/environ` 均无宿主机/网关密钥；同时验证经历上述 DoS 攻击后预热池依然健康可用 |

---

## 4. 复现命令

```bash
# 1. 运行免 Docker 网关层攻防测试（默认随 go test ./... 常驻运行）
go test -v -count=1 -run '^TestGatewaySecurityAttackSuite$' ./test/security

# 2. 在 Linux / WSL2 环境运行双运行时（runc + gVisor runsc）容器攻防矩阵
KEPLER_SECURITY_DOCKER_CMD=docker \
KEPLER_SECURITY_RUNTIMES=runc,runsc \
go test -v -count=1 -timeout=5m ./test/security
```
