package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/gateway"
	"github.com/KailBug/Kepler/internal/sandbox"
	"github.com/KailBug/Kepler/internal/sandbox/docker"
	"github.com/KailBug/Kepler/internal/sandbox/pool"
	"github.com/KailBug/Kepler/internal/workspace"
)

type stubSandbox struct {
	execFn   func(ctx context.Context, req sandbox.ExecRequest) (sandbox.ExecResult, error)
	nextID   atomic.Int64
	mu       sync.Mutex
	synced   map[string]string // leaseID -> hostDir
	lastWork string
	released atomic.Int32
}

func (s *stubSandbox) Acquire(_ context.Context, spec sandbox.Spec) (sandbox.Lease, error) {
	id := fmt.Sprintf("stub-sb-%d", s.nextID.Add(1))
	return sandbox.Lease{ID: id, Runtime: spec.Runtime, CreatedAt: time.Now()}, nil
}

func (s *stubSandbox) Exec(ctx context.Context, lease sandbox.Lease, req sandbox.ExecRequest) (sandbox.ExecResult, error) {
	s.mu.Lock()
	s.lastWork = req.WorkDir
	dir := s.synced[lease.ID]
	s.mu.Unlock()
	if s.execFn != nil {
		return s.execFn(ctx, req)
	}
	return sandbox.ExecResult{ExitCode: 0, Stdout: dir + "\n"}, nil
}

func (s *stubSandbox) SyncWorkspace(_ context.Context, lease sandbox.Lease, hostDir string) error {
	s.mu.Lock()
	if s.synced == nil {
		s.synced = make(map[string]string)
	}
	s.synced[lease.ID] = hostDir
	s.mu.Unlock()
	return nil
}

func (s *stubSandbox) Release(_ context.Context, _ sandbox.Lease) error {
	s.released.Add(1)
	return nil
}

func TestPythonExecToolUnit(t *testing.T) {
	sb := &stubSandbox{
		execFn: func(_ context.Context, req sandbox.ExecRequest) (sandbox.ExecResult, error) {
			if req.Stdin == "timeout" {
				return sandbox.ExecResult{Stdout: "partial"}, sandbox.ErrTimeout
			}
			if req.Stdin == "fail" {
				return sandbox.ExecResult{ExitCode: 1, Stderr: "ZeroDivisionError"}, nil
			}
			return sandbox.ExecResult{ExitCode: 0, Stdout: "42\n"}, nil
		},
	}

	gw := gateway.New(gateway.NewMemoryStore())
	if err := gw.Register(gateway.NewPythonExecTool(sb, sandbox.DefaultSpec("runc"))); err != nil {
		t.Fatalf("Register python_exec: %v", err)
	}

	// 1. Success
	res, err := gw.CallTool(context.Background(), "python_exec", gateway.CallContext{SessionID: "s1"}, json.RawMessage(`{"code":"print(42)"}`))
	if err != nil || res.IsError || res.Content != "42" {
		t.Fatalf("python_exec ok: res=%+v err=%v", res, err)
	}

	// 2. Non-zero exit code returns tool error (IsError=true) without RPC failure
	res, err = gw.CallTool(context.Background(), "python_exec", gateway.CallContext{SessionID: "s1"}, json.RawMessage(`{"code":"fail"}`))
	if err != nil || !res.IsError || !strings.Contains(res.Content, "ZeroDivisionError") {
		t.Fatalf("python_exec fail: res=%+v err=%v", res, err)
	}

	// 3. Timeout returns bounded error result and still releases sandbox
	res, err = gw.CallTool(context.Background(), "python_exec", gateway.CallContext{SessionID: "s1"}, json.RawMessage(`{"code":"timeout","timeout_seconds":2}`))
	if err != nil || !res.IsError || !strings.Contains(res.Content, "timed out") {
		t.Fatalf("python_exec timeout: res=%+v err=%v", res, err)
	}
	if sb.released.Load() != 3 {
		t.Fatalf("sandbox released %d times, want 3", sb.released.Load())
	}
}

func TestCredentialProxyToolIsolationAndIdempotency(t *testing.T) {
	const secret = "kepler-prod-secret-token-7788"

	var upstreamHits atomic.Int32
	var receivedAuth string
	var receivedIdemKey string

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		receivedAuth = r.Header.Get("Authorization")
		receivedIdemKey = r.Header.Get("Idempotency-Key")
		// Intentionally echo the received auth header back to prove Gateway redacts leaks!
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true,"echoAuth":"` + receivedAuth + `"}`))
	}))
	defer upstream.Close()

	gw := gateway.New(gateway.NewMemoryStore())
	if err := gateway.RegisterCredentialProxyTool(gw, gateway.CredentialProxyOptions{
		RequireApproval: true,
		Bindings: []gateway.CredentialBinding{{
			Name:           "billing_api",
			BaseURL:        upstream.URL,
			Secret:         secret,
			AllowedMethods: []string{"POST"},
		}},
	}); err != nil {
		t.Fatalf("RegisterCredentialProxyTool: %v", err)
	}

	callCtx := gateway.CallContext{
		SessionID:      "sess-cred",
		TurnID:         "turn-1",
		ToolCallID:     "call-1",
		IdempotencyKey: "sess-cred:call-1",
	}
	args := json.RawMessage(`{"target":"billing_api","method":"POST","path":"/v1/charges","body":{"amount":99}}`)

	// 1. Upstream receives real Bearer secret, but Agent response MUST scrub it to [REDACTED].
	res1, err := gw.CallTool(context.Background(), "http_proxy", callCtx, args)
	if err != nil || res1.IsError {
		t.Fatalf("http_proxy call 1: res=%+v err=%v", res1, err)
	}
	if receivedAuth != "Bearer "+secret {
		t.Fatalf("upstream auth = %q, want Bearer secret", receivedAuth)
	}
	if receivedIdemKey != "sess-cred:call-1" {
		t.Fatalf("upstream Idempotency-Key = %q, want sess-cred:call-1", receivedIdemKey)
	}
	if strings.Contains(res1.Content, secret) || !strings.Contains(res1.Content, "[REDACTED]") {
		t.Fatalf("secret leaked in agent tool output: %q", res1.Content)
	}

	// 2. Duplicate call with same Idempotency-Key returns cached output; upstream hit count stays 1!
	res2, err := gw.CallTool(context.Background(), "http_proxy", callCtx, args)
	if err != nil || res2.Content != res1.Content || upstreamHits.Load() != 1 {
		t.Fatalf("idempotency failed: hits=%d res2=%+v err=%v", upstreamHits.Load(), res2, err)
	}

	// 3. SSRF / host-escape path and disallowed method MUST be blocked before hitting upstream.
	for _, badArgs := range []string{
		`{"target":"billing_api","method":"GET","path":"/v1/charges"}`,
		`{"target":"billing_api","method":"POST","path":"//evil.example/steal"}`,
		`{"target":"billing_api","method":"POST","path":"http://evil.example/steal"}`,
		`{"target":"unknown_svc","method":"POST","path":"/v1/charges"}`,
	} {
		badRes, err := gw.CallTool(context.Background(), "http_proxy", gateway.CallContext{SessionID: "sess-cred"}, json.RawMessage(badArgs))
		if err != nil || !badRes.IsError {
			t.Fatalf("expected blocked call for %s, got res=%+v err=%v", badArgs, badRes, err)
		}
	}
	if upstreamHits.Load() != 1 {
		t.Fatalf("blocked requests should not hit upstream, got %d hits", upstreamHits.Load())
	}

	// 4. Audit logs must NEVER contain the plaintext secret.
	logs, err := gw.ListAuditLogs(context.Background(), gateway.AuditFilter{SessionID: "sess-cred"})
	if err != nil || len(logs) == 0 {
		t.Fatalf("ListAuditLogs: len=%d err=%v", len(logs), err)
	}
	for _, entry := range logs {
		if strings.Contains(entry.OutputPreview, secret) || strings.Contains(string(entry.Arguments), secret) || strings.Contains(entry.Error, secret) {
			t.Fatalf("plaintext secret leaked in audit log: %+v", entry)
		}
	}
}

func TestPythonExecToolRealSandboxIntegration(t *testing.T) {
	dockerCmd := os.Getenv("KEPLER_TEST_DOCKER_CMD")
	if dockerCmd == "" {
		t.Skip("set KEPLER_TEST_DOCKER_CMD to test python_exec tool against real Docker/gVisor")
	}
	rt := os.Getenv("KEPLER_TEST_SANDBOX_RUNTIME")
	if rt == "" {
		rt = "runsc"
	}

	provider := docker.New(docker.Options{
		CommandPrefix:  docker.ParseCommandPrefix(dockerCmd),
		DefaultRuntime: rt,
	})
	gw := gateway.New(gateway.NewMemoryStore())
	if err := gw.Register(gateway.NewPythonExecTool(provider, sandbox.DefaultSpec(rt))); err != nil {
		t.Fatalf("Register: %v", err)
	}

	res, err := gw.CallTool(context.Background(), "python_exec", gateway.CallContext{
		SessionID:      "sess-py-real",
		IdempotencyKey: "sess-py-real:call-1",
	}, json.RawMessage(`{"code":"import math; print(math.factorial(10))"}`))
	if err != nil || res.IsError || res.Content != "3628800" {
		t.Fatalf("real python_exec failed: res=%+v err=%v", res, err)
	}
}

func TestPythonExecToolWithPoolAndWorkspaceUnit(t *testing.T) {
	ctx := context.Background()
	stub := &stubSandbox{}
	spec := sandbox.DefaultSpec("runc")
	warmPool, err := pool.New(stub, pool.Options{
		MinIdle:             2,
		MaxTotal:            4,
		PrewarmSpecs:        []sandbox.Spec{spec},
		SyncRelease:         true,
		HealthCheckInterval: -1,
		ReapInterval:        -1,
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("pool.New: %v", err)
	}
	t.Cleanup(func() { _ = warmPool.Close(context.Background()) })

	// Wait until pool has pre-warmed 2 idle containers.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && warmPool.Stats().Idle < 2 {
		time.Sleep(5 * time.Millisecond)
	}
	if warmPool.Stats().Idle < 2 {
		t.Fatalf("pool did not warm to MinIdle=2: %+v", warmPool.Stats())
	}

	wsMgr, err := workspace.NewManager(workspace.NewMemoryStore(), t.TempDir())
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// Pre-populate session A & session B workspaces with distinct files.
	wsA, err := wsMgr.EnsureBound(ctx, "sess-A")
	if err != nil {
		t.Fatalf("EnsureBound(A): %v", err)
	}
	if err := os.WriteFile(filepath.Join(wsA.HostPath, "a.txt"), []byte("only-A"), 0o644); err != nil {
		t.Fatalf("write a.txt: %v", err)
	}
	wsB, err := wsMgr.EnsureBound(ctx, "sess-B")
	if err != nil {
		t.Fatalf("EnsureBound(B): %v", err)
	}
	if err := os.WriteFile(filepath.Join(wsB.HostPath, "b.txt"), []byte("only-B"), 0o644); err != nil {
		t.Fatalf("write b.txt: %v", err)
	}

	gw := gateway.New(gateway.NewMemoryStore())
	if err := gw.Register(gateway.NewPythonExecToolWithOptions(gateway.PythonExecOptions{
		Provider:   warmPool,
		Spec:       spec,
		Workspaces: wsMgr,
	})); err != nil {
		t.Fatalf("Register: %v", err)
	}

	// 1. Session A hits pool, syncs wsA.HostPath, runs in /workspace, and burns container on release.
	resA, err := gw.CallTool(ctx, "python_exec", gateway.CallContext{SessionID: "sess-A"}, json.RawMessage(`{"code":"print('a')"}`))
	if err != nil || resA.IsError || resA.Content != wsA.HostPath {
		t.Fatalf("python_exec(sess-A) = %+v, err=%v; want synced path %q", resA, err, wsA.HostPath)
	}
	if stub.lastWork != "/workspace" {
		t.Fatalf("Exec WorkDir = %q, want /workspace", stub.lastWork)
	}

	// 2. Session B gets its own isolated workspace path (wsB.HostPath != wsA.HostPath).
	resB, err := gw.CallTool(ctx, "python_exec", gateway.CallContext{SessionID: "sess-B"}, json.RawMessage(`{"code":"print('b')"}`))
	if err != nil || resB.IsError || resB.Content != wsB.HostPath || resB.Content == resA.Content {
		t.Fatalf("python_exec(sess-B) = %+v, err=%v; want isolated path %q", resB, err, wsB.HostPath)
	}
	if st := warmPool.Stats(); st.Hits != 2 || st.Misses != 0 {
		t.Fatalf("expected 2 warm pool hits / 0 misses, got %+v", st)
	}

	// 3. Archived session workspace fails fast BEFORE acquiring a sandbox container.
	if _, err := wsMgr.Archive(ctx, wsA.ID); err != nil {
		t.Fatalf("Archive(wsA): %v", err)
	}
	hitsBefore := warmPool.Stats().Hits
	missesBefore := warmPool.Stats().Misses
	_, err = gw.CallTool(ctx, "python_exec", gateway.CallContext{SessionID: "sess-A"}, json.RawMessage(`{"code":"print('archived')"}`))
	if err == nil || !strings.Contains(err.Error(), workspace.ErrInvalidTransition.Error()) {
		t.Fatalf("python_exec on archived workspace err = %v, want containing %q", err, workspace.ErrInvalidTransition.Error())
	}
	if warmPool.Stats().Hits != hitsBefore || warmPool.Stats().Misses != missesBefore {
		t.Fatal("archived workspace rejection should fail before acquiring a sandbox container")
	}
}

// TestPythonExecToolRealPoolAndWorkspaceIsolation verifies real Warm Pool hits, SyncWorkspace copy-in
// into writable tmpfs /workspace with --read-only rootfs, host immutability, and strict cross-session isolation.
//
// Example:
//
//	KEPLER_TEST_DOCKER_CMD="wsl -e docker" go test -v -run TestPythonExecToolRealPoolAndWorkspaceIsolation ./internal/gateway
func TestPythonExecToolRealPoolAndWorkspaceIsolation(t *testing.T) {
	dockerCmd := strings.TrimSpace(os.Getenv("KEPLER_TEST_DOCKER_CMD"))
	if dockerCmd == "" {
		t.Skip("set KEPLER_TEST_DOCKER_CMD (e.g. 'wsl -e docker' or 'docker') to run real Pool+Workspace isolation E2E")
	}
	rt := strings.TrimSpace(os.Getenv("KEPLER_TEST_SANDBOX_RUNTIME"))
	if rt == "" {
		rt = "runc"
	}

	ctx := context.Background()
	instanceID := fmt.Sprintf("ws-e2e-%d", time.Now().UnixNano())
	spec := sandbox.DefaultSpec(rt)

	dp := docker.New(docker.Options{
		CommandPrefix:  docker.ParseCommandPrefix(dockerCmd),
		DefaultRuntime: rt,
		Labels:         sandbox.PoolLabels(instanceID),
	})
	warmPool, err := pool.New(dp, pool.Options{
		InstanceID:          instanceID,
		MinIdle:             2,
		MaxTotal:            4,
		PrewarmSpecs:        []sandbox.Spec{spec},
		HealthCheckInterval: -1,
		ReapInterval:        -1,
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("pool.New: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := warmPool.Close(closeCtx); err != nil {
			t.Errorf("warmPool.Close: %v", err)
		}
	})

	// Wait for 2 pre-warmed containers so both sessions hit the Warm Pool.
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) && warmPool.Stats().Idle < 2 {
		time.Sleep(50 * time.Millisecond)
	}
	if warmPool.Stats().Idle < 2 {
		t.Fatalf("warm pool did not reach MinIdle=2: %+v", warmPool.Stats())
	}

	wsMgr, err := workspace.NewManager(workspace.NewMemoryStore(), t.TempDir())
	if err != nil {
		t.Fatalf("workspace.NewManager: %v", err)
	}
	wsAlpha, err := wsMgr.EnsureBound(ctx, "sess-alpha")
	if err != nil {
		t.Fatalf("EnsureBound(alpha): %v", err)
	}
	wsBeta, err := wsMgr.EnsureBound(ctx, "sess-beta")
	if err != nil {
		t.Fatalf("EnsureBound(beta): %v", err)
	}

	if err := os.WriteFile(filepath.Join(wsAlpha.HostPath, "alpha.txt"), []byte("ALPHA-SECRET-111"), 0o644); err != nil {
		t.Fatalf("write alpha.txt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wsBeta.HostPath, "beta.txt"), []byte("BETA-SECRET-222"), 0o644); err != nil {
		t.Fatalf("write beta.txt: %v", err)
	}

	gw := gateway.New(gateway.NewMemoryStore())
	if err := gw.Register(gateway.NewPythonExecToolWithOptions(gateway.PythonExecOptions{
		Provider:   warmPool,
		Spec:       spec,
		Workspaces: wsMgr,
	})); err != nil {
		t.Fatalf("Register python_exec: %v", err)
	}

	// 1. Session Alpha reads alpha.txt, sees no beta.txt, writes to writable tmpfs /workspace,
	//    and verifies rootfs (/etc) remains strictly read-only.
	alphaCode := `import os
content = open('/workspace/alpha.txt').read().strip()
beta_exists = os.path.exists('/workspace/beta.txt')
open('/workspace/scratch.txt', 'w').write('tmpfs-ok')
open('/workspace/alpha.txt', 'w').write('mutated-in-tmpfs')
ro_blocked = False
try:
    open('/etc/kepler_ro_test', 'w').write('nope')
except OSError:
    ro_blocked = True
print(f"{content}|beta={beta_exists}|scratch={open('/workspace/scratch.txt').read()}|ro={ro_blocked}")
`
	rawAlpha, _ := json.Marshal(map[string]any{"code": alphaCode})
	resAlpha, err := gw.CallTool(ctx, "python_exec", gateway.CallContext{
		SessionID:      "sess-alpha",
		IdempotencyKey: "sess-alpha:call-1",
	}, rawAlpha)
	if err != nil || resAlpha.IsError {
		t.Fatalf("python_exec(sess-alpha) failed: res=%+v err=%v", resAlpha, err)
	}
	if resAlpha.Content != "ALPHA-SECRET-111|beta=False|scratch=tmpfs-ok|ro=True" {
		t.Fatalf("unexpected alpha output: %q", resAlpha.Content)
	}

	// Verify host workspace files were NOT mutated by container tmpfs writes (read-only snapshot guarantee).
	hostAlpha, err := os.ReadFile(filepath.Join(wsAlpha.HostPath, "alpha.txt"))
	if err != nil || string(hostAlpha) != "ALPHA-SECRET-111" {
		t.Fatalf("host alpha.txt was mutated or unreadable: %q err=%v", string(hostAlpha), err)
	}
	if _, err := os.Stat(filepath.Join(wsAlpha.HostPath, "scratch.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("container tmpfs scratch file leaked onto host workspace: err=%v", err)
	}

	// 2. Session Beta reads beta.txt and sees NEITHER alpha.txt NOR scratch.txt (cross-session isolation + use-once-burn).
	betaCode := `import os
content = open('/workspace/beta.txt').read().strip()
alpha_exists = os.path.exists('/workspace/alpha.txt')
scratch_exists = os.path.exists('/workspace/scratch.txt')
print(f"{content}|alpha={alpha_exists}|scratch={scratch_exists}")
`
	rawBeta, _ := json.Marshal(map[string]any{"code": betaCode})
	resBeta, err := gw.CallTool(ctx, "python_exec", gateway.CallContext{
		SessionID:      "sess-beta",
		IdempotencyKey: "sess-beta:call-1",
	}, rawBeta)
	if err != nil || resBeta.IsError {
		t.Fatalf("python_exec(sess-beta) failed: res=%+v err=%v", resBeta, err)
	}
	if resBeta.Content != "BETA-SECRET-222|alpha=False|scratch=False" {
		t.Fatalf("unexpected beta output: %q", resBeta.Content)
	}

	// 3. Both invocations hit the Warm Pool.
	if st := warmPool.Stats(); st.Hits < 2 {
		t.Fatalf("expected >= 2 Warm Pool hits, got %+v", st)
	}

	// 4. Close pool cleanly and confirm 0 leftover containers.
	closeCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := warmPool.Close(closeCtx); err != nil {
		t.Fatalf("warmPool.Close: %v", err)
	}
	leftover, err := dp.ListContainers(ctx, sandbox.PoolLabels(instanceID))
	if err != nil || len(leftover) != 0 {
		t.Fatalf("expected 0 leftover pool containers, got %d (%+v, err=%v)", len(leftover), leftover, err)
	}
}
