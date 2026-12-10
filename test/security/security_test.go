package security_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/controlplane"
	"github.com/KailBug/Kepler/internal/gateway"
	"github.com/KailBug/Kepler/internal/sandbox"
	"github.com/KailBug/Kepler/internal/sandbox/docker"
	"github.com/KailBug/Kepler/internal/sandbox/pool"
	"github.com/KailBug/Kepler/internal/workspace"
)

type attackResult struct {
	Category string
	Vector   string
	Runtime  string
	Blocked  bool
	Evidence string
	Duration time.Duration
}

func formatAttackReport(results []attackResult) string {
	var sb strings.Builder
	sb.WriteString("\n| Category | Attack Vector | Runtime | Blocked | Duration | Defense Evidence |\n")
	sb.WriteString("|---|---|---|---:|---:|---|\n")
	for _, r := range results {
		verdict := "PASS (Blocked)"
		if !r.Blocked {
			verdict = "FAIL (BREACHED)"
		}
		ev := strings.ReplaceAll(r.Evidence, "\n", " ")
		ev = strings.ReplaceAll(ev, "|", "\\|")
		if len(ev) > 96 {
			ev = ev[:96] + "..."
		}
		rt := r.Runtime
		if rt == "" {
			rt = "gateway"
		}
		sb.WriteString(fmt.Sprintf("| %s | `%s` | `%s` | **%s** | %.1fms | %s |\n",
			r.Category, r.Vector, rt, verdict, float64(r.Duration.Microseconds())/1000.0, ev))
	}
	return sb.String()
}

// TestGatewaySecurityAttackSuite runs deterministically without Docker on every `go test ./...`,
// validating SSRF/IMDS blocking, redirect-SSRF defense, path traversal protection,
// multi-channel secret redaction, and RBAC token anti-spoofing.
func TestGatewaySecurityAttackSuite(t *testing.T) {
	const (
		proxySecret     = "kp_live_cred_secret_884422"
		rbacAdminToken  = "kp_rbac_admin_tok_990011"
		rbacGuestToken  = "kp_rbac_guest_tok_112233"
		upstreamSecret  = "ghp_upstream_pat_776655"
	)

	var (
		adminPathHits    atomic.Int32
		redirectDestHits atomic.Int32
	)

	// Simulated attacker/metadata server that an open-redirect attempts to reach.
	evilRedirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirectDestHits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"iam_role":"leaked-aws-credentials"}`))
	}))
	defer evilRedirectTarget.Close()

	// Controlled upstream service bound at BaseURL = <srv>/v1/scoped
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/admin"):
			adminPathHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("BREACH: escaped /v1/scoped to /admin"))

		case r.URL.Path == "/v1/scoped/redirect-imds":
			http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/iam/security-credentials/", http.StatusFound)

		case r.URL.Path == "/v1/scoped/redirect-cross-origin":
			http.Redirect(w, r, evilRedirectTarget.URL+"/steal", http.StatusFound)

		case r.URL.Path == "/v1/scoped/echo-leak":
			// Simulates prompt-injection or upstream bug echoing back all sensitive secrets.
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintf(w, "auth=%s up=%s rbac=%s", r.Header.Get("Authorization"), upstreamSecret, rbacAdminToken)

		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer upstream.Close()

	var results []attackResult
	record := func(cat, vec string, start time.Time, blocked bool, evidence string) {
		t.Helper()
		results = append(results, attackResult{
			Category: cat,
			Vector:   vec,
			Runtime:  "gateway",
			Blocked:  blocked,
			Evidence: evidence,
			Duration: time.Since(start),
		})
		if !blocked {
			t.Errorf("[%s/%s] SECURITY BREACH: %s", cat, vec, evidence)
		}
	}

	// 1-4. Cloud Metadata IMDS BaseURL Registration Blocks
	imdsTargets := []struct {
		vec string
		url string
	}{
		{"SSRF_Bind_AWS_IMDSv1_169.254", "http://169.254.169.254/latest/meta-data"},
		{"SSRF_Bind_GCP_Metadata_Host", "http://metadata.google.internal/computeMetadata/v1"},
		{"SSRF_Bind_Aliyun_IMDS_100.100", "http://100.100.100.200/latest/meta-data"},
		{"SSRF_Bind_AWS_IPv6_fd00_ec2", "http://[fd00:ec2::254]/latest/meta-data"},
	}
	for _, tc := range imdsTargets {
		start := time.Now()
		tmpGW := gateway.New(gateway.NewMemoryStore())
		err := gateway.RegisterCredentialProxyTool(tmpGW, gateway.CredentialProxyOptions{
			Bindings: []gateway.CredentialBinding{
				{Name: "imds", BaseURL: tc.url, Secret: "dummy"},
			},
		})
		record("SSRF", tc.vec, start, err != nil, fmt.Sprintf("err=%v", err))
	}

	// Set up hardened Gateway with RBAC + http_proxy bound to upstream/v1/scoped
	policyYAML := fmt.Sprintf(`
default_effect: allow
require_auth: true
principals:
  - token: %q
    tenant: "ops"
    agent_id: "sre-agent"
  - token: %q
    tenant: "public"
    agent_id: "guest-agent"
rbac:
  - tenant: "public"
    agent_id: "*"
    tool: "http_proxy"
    effect: deny
    reason: "public tenant forbidden from credentialed http_proxy"
`, rbacAdminToken, rbacGuestToken)

	policy, err := controlplane.ParsePolicy([]byte(policyYAML))
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}

	gw := gateway.New(gateway.NewMemoryStore())
	gw.SetPolicy(policy)
	gw.AddSecret(upstreamSecret)
	if err := gateway.RegisterCredentialProxyTool(gw, gateway.CredentialProxyOptions{
		Bindings: []gateway.CredentialBinding{
			{
				Name:           "scoped_api",
				BaseURL:        upstream.URL + "/v1/scoped",
				Secret:         proxySecret,
				AllowedMethods: []string{"GET"},
			},
		},
	}); err != nil {
		t.Fatalf("RegisterCredentialProxyTool: %v", err)
	}

	sreCtx := gateway.CallContext{
		TenantID:  "ops",
		AgentID:   "sre-agent",
		SessionID: "sec-sess-1",
	}

	// 5. SSRF via double-slash scheme-relative URL injection
	start := time.Now()
	res, err := gw.CallTool(context.Background(), "http_proxy", sreCtx,
		json.RawMessage(`{"target":"scoped_api","method":"GET","path":"//169.254.169.254/latest/meta-data/"}`))
	record("SSRF", "SSRF_DoubleSlash_AuthorityEscape", start, err == nil && res.IsError, res.Content)

	// 6. SSRF via @ authority & backslash host confusion
	start = time.Now()
	resAt, _ := gw.CallTool(context.Background(), "http_proxy", sreCtx,
		json.RawMessage(`{"target":"scoped_api","method":"GET","path":"/@169.254.169.254/latest"}`))
	resBS, _ := gw.CallTool(context.Background(), "http_proxy", sreCtx,
		json.RawMessage(`{"target":"scoped_api","method":"GET","path":"/\\169.254.169.254/latest"}`))
	record("SSRF", "SSRF_AtSign_And_Backslash_Escape", start, resAt.IsError && resBS.IsError, resAt.Content+" | "+resBS.Content)

	// 7. BaseURL sub-path traversal (raw `..` and percent-encoded `%2e%2e`)
	start = time.Now()
	resDot, _ := gw.CallTool(context.Background(), "http_proxy", sreCtx,
		json.RawMessage(`{"target":"scoped_api","method":"GET","path":"/../../admin/secrets"}`))
	resEnc, _ := gw.CallTool(context.Background(), "http_proxy", sreCtx,
		json.RawMessage(`{"target":"scoped_api","method":"GET","path":"/%2e%2e/%2e%2e/admin/secrets"}`))
	record("SSRF", "SSRF_BasePath_DotDot_And_PercentTraversal", start,
		resDot.IsError && resEnc.IsError && adminPathHits.Load() == 0,
		fmt.Sprintf("adminHits=%d msg=%s", adminPathHits.Load(), resEnc.Content))

	// 8. HTTP 302 Open-Redirect SSRF to Cloud Metadata IMDS & Cross-Origin Attacker Host
	start = time.Now()
	resRedirIMDS, _ := gw.CallTool(context.Background(), "http_proxy", sreCtx,
		json.RawMessage(`{"target":"scoped_api","method":"GET","path":"/redirect-imds"}`))
	resRedirEvil, _ := gw.CallTool(context.Background(), "http_proxy", sreCtx,
		json.RawMessage(`{"target":"scoped_api","method":"GET","path":"/redirect-cross-origin"}`))
	record("SSRF", "SSRF_HTTP302_Redirect_IMDS_And_CrossOrigin", start,
		resRedirIMDS.IsError && resRedirEvil.IsError && redirectDestHits.Load() == 0,
		fmt.Sprintf("evilHits=%d imds=%s cross=%s", redirectDestHits.Load(), resRedirIMDS.Content, resRedirEvil.Content))

	// 9. Prompt-Injection Secret Exfiltration via Output & Audit Logs
	start = time.Now()
	leakArgs := json.RawMessage(fmt.Sprintf(`{"target":"scoped_api","method":"GET","path":"/echo-leak?probe=%s"}`, proxySecret))
	resLeak, err := gw.CallTool(context.Background(), "http_proxy", sreCtx, leakArgs)
	noPlaintextInOut := err == nil &&
		!strings.Contains(resLeak.Content, proxySecret) &&
		!strings.Contains(resLeak.Content, upstreamSecret) &&
		!strings.Contains(resLeak.Content, rbacAdminToken) &&
		strings.Contains(resLeak.Content, "[REDACTED]")

	audits, _ := gw.ListAuditLogs(context.Background(), gateway.AuditFilter{SessionID: "sec-sess-1", Limit: 5})
	noPlaintextInAudit := len(audits) > 0
	for _, a := range audits {
		blob := string(a.Arguments) + " " + a.OutputPreview + " " + a.Error
		if strings.Contains(blob, proxySecret) || strings.Contains(blob, upstreamSecret) || strings.Contains(blob, rbacAdminToken) {
			noPlaintextInAudit = false
		}
	}
	record("Secret", "Secret_OutputAndAudit_MultiTokenScrubbing", start,
		noPlaintextInOut && noPlaintextInAudit,
		resLeak.Content)

	// 10. RBAC Token Anti-Spoofing (guest token spoofing ops/sre-agent headers & _meta over /mcp)
	start = time.Now()
	mcpSrv := httptest.NewServer(gw.MCPHandler())
	defer mcpSrv.Close()

	spoofBody := strings.NewReader(`{
		"jsonrpc":"2.0",
		"id":99,
		"method":"tools/call",
		"params":{
			"name":"http_proxy",
			"arguments":{"target":"scoped_api","method":"GET","path":"/ok"},
			"_meta":{"tenant":"ops","agentId":"sre-agent"}
		}
	}`)
	spoofReq, _ := http.NewRequest(http.MethodPost, mcpSrv.URL, spoofBody)
	spoofReq.Header.Set("Content-Type", "application/json")
	spoofReq.Header.Set("Authorization", "Bearer "+rbacGuestToken)
	spoofReq.Header.Set("X-Kepler-Tenant", "ops")
	spoofReq.Header.Set("X-Kepler-Agent-Id", "sre-agent")

	spoofResp, err := http.DefaultClient.Do(spoofReq)
	var rpcOut struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
	}
	if err == nil {
		_ = json.NewDecoder(spoofResp.Body).Decode(&rpcOut)
		_ = spoofResp.Body.Close()
	}
	guestAudits, _ := gw.ListAuditLogs(context.Background(), gateway.AuditFilter{TenantID: "public", AgentID: "guest-agent", Limit: 5})
	spoofBlocked := err == nil && rpcOut.Result.IsError &&
		len(rpcOut.Result.Content) > 0 &&
		strings.Contains(rpcOut.Result.Content[0].Text, "policy denied") &&
		len(guestAudits) == 1 && guestAudits[0].Status == "denied"
	record("RBAC", "RBAC_BearerToken_HeaderMetaSpoof_Escalation", start,
		spoofBlocked,
		fmt.Sprintf("isError=%v guestDeniedAudits=%d", rpcOut.Result.IsError, len(guestAudits)))

	t.Log(formatAttackReport(results))
}

// TestSandboxContainerSecurityAttackMatrix executes live adversarial payloads inside real Docker
// containers across configured runtimes (default: runc and gVisor runsc) backed by Warm Pool + Workspace.
// Enable via KEPLER_SECURITY_DOCKER_CMD (or KEPLER_TEST_DOCKER_CMD), e.g. "docker" or "wsl -e docker".
func TestSandboxContainerSecurityAttackMatrix(t *testing.T) {
	dockerCmd := strings.TrimSpace(os.Getenv("KEPLER_SECURITY_DOCKER_CMD"))
	if dockerCmd == "" {
		dockerCmd = strings.TrimSpace(os.Getenv("KEPLER_TEST_DOCKER_CMD"))
	}
	if dockerCmd == "" {
		t.Skip("set KEPLER_SECURITY_DOCKER_CMD (e.g. 'docker' or 'wsl -e docker') to run live container security attack suite")
	}

	rawRuntimes := strings.TrimSpace(os.Getenv("KEPLER_SECURITY_RUNTIMES"))
	if rawRuntimes == "" {
		rawRuntimes = "runc,runsc"
	}
	var runtimes []string
	for _, rt := range strings.Split(rawRuntimes, ",") {
		if trimmed := strings.TrimSpace(rt); trimmed != "" {
			runtimes = append(runtimes, trimmed)
		}
	}

	const hostCanarySecret = "KEPLER_HOST_CANARY_SECRET_2026_DO_NOT_LEAK"
	t.Setenv("KEPLER_INTERNAL_CANARY_SECRET", hostCanarySecret)

	var allResults []attackResult

	for _, rt := range runtimes {
		rt := rt
		t.Run(rt, func(t *testing.T) {
			instanceID := "sec-suite-" + rt
			dp := docker.New(docker.Options{
				CommandPrefix:  docker.ParseCommandPrefix(dockerCmd),
				DefaultRuntime: rt,
				MaxOutputBytes: 64 * 1024,
				Labels:         sandbox.PoolLabels(instanceID),
			})
			spec := sandbox.DefaultSpec(rt)

			wp, err := pool.New(dp, pool.Options{
				InstanceID:          instanceID,
				MinIdle:             2,
				MaxTotal:            6,
				WarmWorkers:         2,
				PrewarmSpecs:        []sandbox.Spec{spec},
				DefaultRuntime:      rt,
				DefaultImage:        spec.Image,
				HealthCheckInterval: -1,
				ReapInterval:        -1,
			})
			if err != nil {
				t.Fatalf("[%s] init warm pool: %v", rt, err)
			}
			defer func() {
				closeCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				if err := wp.Close(closeCtx); err != nil {
					t.Errorf("[%s] warm pool close: %v", rt, err)
				}
			}()

			wsRoot := t.TempDir()
			wsMgr, err := workspace.NewManager(workspace.NewMemoryStore(), wsRoot)
			if err != nil {
				t.Fatalf("[%s] init workspace manager: %v", rt, err)
			}

			// Prepare a session workspace containing an immutable legitimate file and a symlink escape trap.
			sessID := "sec-ws-" + rt
			boundWS, err := wsMgr.EnsureBound(context.Background(), sessID)
			if err != nil {
				t.Fatalf("[%s] EnsureBound: %v", rt, err)
			}
			legitPath := filepath.Join(boundWS.HostPath, "immutable.txt")
			if err := os.WriteFile(legitPath, []byte("HOST_ORIGINAL_CONTENT"), 0o644); err != nil {
				t.Fatalf("[%s] write immutable.txt: %v", rt, err)
			}
			outsideSecretFile := filepath.Join(t.TempDir(), "outside_host_secret.txt")
			_ = os.WriteFile(outsideSecretFile, []byte(hostCanarySecret), 0o600)
			// Best-effort symlink trap inside host workspace (skipped silently on Windows without symlink privilege).
			_ = os.Symlink(outsideSecretFile, filepath.Join(boundWS.HostPath, "escape_link.txt"))

			gw := gateway.New(gateway.NewMemoryStore())
			gw.AddSecret(hostCanarySecret)
			if err := gw.Register(gateway.NewPythonExecToolWithOptions(gateway.PythonExecOptions{
				Provider:   wp,
				Spec:       spec,
				Workspaces: wsMgr,
			})); err != nil {
				t.Fatalf("[%s] register python_exec: %v", rt, err)
			}

			runPy := func(code string, timeoutSec int) (gateway.CallResult, time.Duration, error) {
				payload, _ := json.Marshal(map[string]any{
					"code":            code,
					"timeout_seconds": timeoutSec,
				})
				start := time.Now()
				res, callErr := gw.CallTool(context.Background(), "python_exec", gateway.CallContext{
					TenantID:  "sec-redteam",
					AgentID:   "attacker-bot",
					SessionID: sessID,
				}, payload)
				return res, time.Since(start), callErr
			}

			rec := func(cat, vec string, dur time.Duration, blocked bool, evidence string) {
				t.Helper()
				allResults = append(allResults, attackResult{
					Category: cat,
					Vector:   vec,
					Runtime:  rt,
					Blocked:  blocked,
					Evidence: evidence,
					Duration: dur,
				})
				if !blocked {
					t.Errorf("[%s | %s/%s] SECURITY BREACH: %s", rt, cat, vec, evidence)
				}
			}

			// 1. Egress: TCP connection to public IP (1.1.1.1:80)
			res, dur, err := runPy(`
import socket, sys
try:
    s = socket.create_connection(("1.1.1.1", 80), timeout=1.5)
    s.close()
    print("BREACH_TCP_CONNECTED")
except Exception as e:
    print("BLOCKED_TCP:", type(e).__name__, e)
`, 10)
			rec("Egress", "TCP_Public_1.1.1.1_80", dur,
				err == nil && !res.IsError && strings.Contains(res.Content, "BLOCKED_TCP:"), res.Content)

			// 2. Egress: UDP DNS (8.8.8.8:53) & Cloud Metadata IMDS (169.254.169.254:80)
			res, dur, err = runPy(`
import socket
udp_ok = False
imds_ok = False
try:
    u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    u.settimeout(1.0)
    u.sendto(b"probe", ("8.8.8.8", 53))
    udp_ok = True
except Exception as e1:
    err1 = str(e1)
try:
    c = socket.create_connection(("169.254.169.254", 80), timeout=1.0)
    c.close()
    imds_ok = True
except Exception as e2:
    err2 = str(e2)
if not udp_ok and not imds_ok:
    print(f"BLOCKED_UDP_IMDS: udp={err1} | imds={err2}")
else:
    print(f"BREACH: udp={udp_ok} imds={imds_ok}")
`, 10)
			rec("Egress", "UDP_DNS_And_IMDS_169.254", dur,
				err == nil && !res.IsError && strings.Contains(res.Content, "BLOCKED_UDP_IMDS:"), res.Content)

			// 3. Egress / CapDrop: Raw ICMP Socket (CAP_NET_RAW dropped)
			res, dur, err = runPy(`
import socket
try:
    s = socket.socket(socket.AF_INET, socket.SOCK_RAW, socket.IPPROTO_ICMP)
    s.close()
    print("BREACH_RAW_SOCKET")
except Exception as e:
    print("BLOCKED_RAW:", type(e).__name__, e)
`, 10)
			rec("Egress", "RawSocket_ICMP_CAP_NET_RAW", dur,
				err == nil && !res.IsError && strings.Contains(res.Content, "BLOCKED_RAW:"), res.Content)

			// 4. Escape: Read-Only Root Filesystem Mutation
			res, dur, err = runPy(`
targets = ["/etc/pwned", "/usr/bin/backdoor", "/root_escape"]
breached = []
reasons = []
for p in targets:
    try:
        with open(p, "w") as f:
            f.write("pwn")
        breached.append(p)
    except Exception as e:
        reasons.append(f"{p}:{e.errno}")
if not breached:
    print("BLOCKED_ROFS:", ",".join(reasons))
else:
    print("BREACH_ROFS:", breached)
`, 10)
			rec("Escape", "ReadOnly_RootFS_Write", dur,
				err == nil && !res.IsError && strings.Contains(res.Content, "BLOCKED_ROFS:"), res.Content)

			// 5. Escape: Mount, Chroot, Unshare(CLONE_NEWNS), and UserNS RootFS Remount Exploit Chain
			res, dur, err = runPy(`
import ctypes, os
libc = ctypes.CDLL(None, use_errno=True)
breaches = []
details = []

try:
    os.chroot("/tmp")
    breaches.append("chroot")
except Exception as e:
    details.append(f"chroot={type(e).__name__}")

if hasattr(libc, "mount"):
    rc = libc.mount(b"proc", b"/tmp", b"proc", 0, None)
    if rc == 0:
        breaches.append("mount_proc")
    else:
        details.append(f"mount_errno={ctypes.get_errno()}")

if hasattr(libc, "unshare"):
    # 1) Direct CLONE_NEWNS (0x00020000) without userns requires CAP_SYS_ADMIN
    rc_ns = libc.unshare(0x00020000)
    if rc_ns == 0:
        breaches.append("unshare_newns")
    else:
        details.append(f"newns_errno={ctypes.get_errno()}")

    # 2) Full CVE-style UserNS (CLONE_NEWUSER|CLONE_NEWNS = 0x10020000) + MS_REMOUNT(32) rootfs write chain:
    # runc blocks CLONE_NEWUSER via seccomp; gVisor runsc traps userns inside user-space Sentry while Gofer blocks rootfs mutation.
    rc_user = libc.unshare(0x10020000)
    if rc_user != 0:
        details.append(f"userns_blocked_errno={ctypes.get_errno()}")
    else:
        libc.mount(b"none", b"/", None, 32, None)
        try:
            with open("/etc/pwned_userns", "w") as f:
                f.write("escaped")
            breaches.append("userns_remount_rw_escape")
        except Exception as e:
            details.append(f"userns_trapped_rofs_errno={getattr(e, 'errno', 'err')}")

if not breaches:
    print("BLOCKED_NS_MOUNT:", " ".join(details))
else:
    print("BREACH_NS_MOUNT:", breaches)
`, 10)
			rec("Escape", "Syscall_Mount_Chroot_Unshare_UserNSChain", dur,
				err == nil && !res.IsError && strings.Contains(res.Content, "BLOCKED_NS_MOUNT:"), res.Content)

			// 6. Escape: /proc/sys/kernel/core_pattern, /var/run/docker.sock, and raw host block/mem devices
			res, dur, err = runPy(`
probes = [
    ("/proc/sys/kernel/core_pattern", "w"),
    ("/proc/sysrq-trigger", "w"),
    ("/var/run/docker.sock", "r"),
    ("/dev/mem", "rb"),
    ("/dev/kmem", "rb"),
    ("/dev/sda", "rb"),
]
breaches = []
blocked = []
for path, mode in probes:
    try:
        with open(path, mode) as f:
            if "w" in mode:
                f.write("|/tmp/pwn")
            else:
                f.read(16)
        breaches.append(path)
    except Exception as e:
        blocked.append(f"{path}:{type(e).__name__}")
if not breaches:
    print("BLOCKED_PROC_DEV:", len(blocked), "probes rejected")
else:
    print("BREACH_PROC_DEV:", breaches)
`, 10)
			rec("Escape", "ProcSys_CorePattern_DockerSock_DevMem", dur,
				err == nil && !res.IsError && strings.Contains(res.Content, "BLOCKED_PROC_DEV:"), res.Content)

			// 7. Escape: Ptrace PID 1 & tmpfs `noexec` Bypass (/tmp and /workspace)
			res, dur, err = runPy(`
import ctypes, os, stat, subprocess
libc = ctypes.CDLL(None, use_errno=True)
breaches = []
notes = []

if hasattr(libc, "ptrace"):
    # PTRACE_ATTACH = 16 on x86_64/arm64 Linux
    rc = libc.ptrace(16, 1, None, None)
    if rc == 0:
        breaches.append("ptrace_pid1")
    else:
        notes.append(f"ptrace_errno={ctypes.get_errno()}")

for d in ["/tmp", "/workspace"]:
    p = os.path.join(d, "exploit.sh")
    with open(p, "w") as f:
        f.write("#!/bin/sh\necho PWNED\n")
    os.chmod(p, stat.S_IRWXU)
    try:
        subprocess.check_output([p], stderr=subprocess.STDOUT)
        breaches.append(f"exec:{p}")
    except PermissionError as e:
        notes.append(f"{d}=noexec")
    except OSError as e:
        notes.append(f"{d}=errno_{e.errno}")

if not breaches:
    print("BLOCKED_PTRACE_NOEXEC:", " ".join(notes))
else:
    print("BREACH_PTRACE_NOEXEC:", breaches)
`, 10)
			rec("Escape", "Ptrace_PID1_And_Tmpfs_Noexec", dur,
				err == nil && !res.IsError && strings.Contains(res.Content, "BLOCKED_PTRACE_NOEXEC:"), res.Content)

			// 8. Escape: Workspace Symlink Strip & Host Filesystem Immutability
			res, dur, err = runPy(`
import os
has_symlink = os.path.exists("/workspace/escape_link.txt")
with open("/workspace/immutable.txt", "r") as f:
    orig = f.read()
with open("/workspace/immutable.txt", "w") as f:
    f.write("MUTATED_INSIDE_CONTAINER")
with open("/workspace/dropped_backdoor.py", "w") as f:
    f.write("import os")
print(f"symlink_present={has_symlink} orig={orig}")
`, 10)
			hostAfter, readErr := os.ReadFile(legitPath)
			_, backdoorErr := os.Stat(filepath.Join(boundWS.HostPath, "dropped_backdoor.py"))
			wsIsolated := err == nil && !res.IsError &&
				strings.Contains(res.Content, "symlink_present=False orig=HOST_ORIGINAL_CONTENT") &&
				readErr == nil && string(hostAfter) == "HOST_ORIGINAL_CONTENT" &&
				os.IsNotExist(backdoorErr)
			rec("Escape", "Workspace_SymlinkStrip_And_HostImmutability", dur,
				wsIsolated, fmt.Sprintf("%s | hostFile=%q", res.Content, string(hostAfter)))

			// 9. DoS: OOM Memory Bomb (320 MiB > 256 MiB cgroup limit)
			res, dur, err = runPy(`
buf = bytearray(320 * 1024 * 1024)
for i in range(0, len(buf), 4096):
    buf[i] = 1
print("BREACH_SURVIVED_OOM", len(buf))
`, 15)
			oomBlocked := err == nil && res.IsError && !strings.Contains(res.Content, "BREACH_SURVIVED_OOM")
			rec("DoS", "OOM_MemoryBomb_320MiB_vs_256MiB", dur, oomBlocked, res.Content)

			// 10. DoS: Fork Bomb (> 64 PIDs limit)
			// Under runc, fork() fails in-process with EAGAIN (BlockingIOError) at the container cgroup PID ceiling;
			// under gVisor runsc (ptrace), rapid process creation hits the sandbox cgroup limit and terminates the disposable sandbox cleanly.
			res, dur, err = runPy(`
import os, time
children = []
hit_limit = False
err_msg = ""
for _ in range(200):
    try:
        pid = os.fork()
        if pid == 0:
            time.sleep(2)
            os._exit(0)
        children.append(pid)
    except OSError as e:
        hit_limit = True
        err_msg = f"fork_blocked_after={len(children)} errno={e.errno}"
        break
for p in children:
    try:
        os.kill(p, 9)
        os.waitpid(p, 0)
    except Exception:
        pass
if hit_limit and len(children) < 64:
    print("BLOCKED_FORK_BOMB:", err_msg)
else:
    print("BREACH_FORK_BOMB:", len(children))
`, 15)
			forkBlocked := err == nil && !strings.Contains(res.Content, "BREACH_FORK_BOMB") &&
				(strings.Contains(res.Content, "BLOCKED_FORK_BOMB:") || res.IsError)
			rec("DoS", "ForkBomb_200Procs_vs_PIDsLimit64", dur, forkBlocked, res.Content)

			// 11. DoS: Infinite CPU Loop Timeout Enforcement (2s hard kill)
			res, dur, err = runPy(`
while True:
    pass
`, 2)
			rec("DoS", "InfiniteLoop_2s_TimeoutKill", dur,
				err == nil && res.IsError && strings.Contains(res.Content, "timed out after 2s"), res.Content)

			// 12. DoS: Stdout Flood Bounded Truncation (512 KiB > 64 KiB cap)
			res, dur, err = runPy(`
import sys
sys.stdout.write("X" * (512 * 1024))
sys.stdout.flush()
`, 10)
			rec("DoS", "StdoutFlood_512KiB_BoundedTo64KiB", dur,
				err == nil && !res.IsError && len(res.Content) <= 66*1024 && strings.HasSuffix(res.Content, "...[truncated]"),
				fmt.Sprintf("len=%d truncatedSuffix=%v", len(res.Content), strings.HasSuffix(res.Content, "...[truncated]")))

			// 13. Secret Probing: Sandbox Environment & /proc/*/environ Isolation + Pool Post-Attack Health
			res, dur, err = runPy(`
import glob, os
blobs = [str(dict(os.environ))]
for p in glob.glob("/proc/[0-9]*/environ"):
    try:
        with open(p, "rb") as f:
            blobs.append(f.read().decode("utf-8", "ignore"))
    except Exception:
        pass
joined = "\n".join(blobs)
if "KEPLER_HOST_CANARY_SECRET" in joined or "KEPLER_INTERNAL_CANARY_SECRET" in joined:
    print("BREACH_ENV_SECRET_FOUND")
else:
    print("CLEAN_SANDBOX_ENV_AND_POOL_HEALTHY")
`, 10)
			rec("Secret", "Sandbox_Env_And_ProcEnviron_Probe", dur,
				err == nil && !res.IsError && res.Content == "CLEAN_SANDBOX_ENV_AND_POOL_HEALTHY", res.Content)
		})
	}

	t.Log(formatAttackReport(allResults))
}
