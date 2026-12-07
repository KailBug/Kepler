package docker

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/KailBug/Kepler/internal/sandbox"
)

type recordedCall struct {
	args  []string
	stdin string
}

type fakeRunner struct {
	calls   []recordedCall
	handler func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) (int, error)
}

func (f *fakeRunner) Run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) (int, error) {
	var in string
	if stdin != nil {
		b, _ := io.ReadAll(stdin)
		in = string(b)
	}
	f.calls = append(f.calls, recordedCall{args: append([]string(nil), args...), stdin: in})
	if f.handler != nil {
		return f.handler(ctx, args, strings.NewReader(in), stdout, stderr)
	}
	return 0, nil
}

func TestProviderArgBuildingAndOutputBound(t *testing.T) {
	fake := &fakeRunner{
		handler: func(ctx context.Context, args []string, _ io.Reader, stdout, _ io.Writer) (int, error) {
			switch args[0] {
			case "run":
				_, _ = io.WriteString(stdout, "cid-12345\n")
				return 0, nil
			case "exec":
				_, _ = io.WriteString(stdout, strings.Repeat("A", 100))
				return 0, nil
			default:
				return 0, nil
			}
		},
	}

	p := New(Options{
		DefaultRuntime: "runsc",
		MaxOutputBytes: 32,
		Runner:         fake,
	})

	lease, err := p.Acquire(context.Background(), sandbox.DefaultSpec(""))
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if lease.ID != "cid-12345" || lease.Runtime != "runsc" {
		t.Fatalf("unexpected lease: %+v", lease)
	}

	runArgs := fake.calls[0].args
	for _, want := range []string{
		"--network=none",
		"--runtime=runsc",
		"--read-only",
		"--memory=256m",
		"--memory-swap=256m",
		"--cpus=0.500",
		"--pids-limit=64",
		"--cap-drop=ALL",
		"--security-opt=no-new-privileges",
	} {
		if !slices.Contains(runArgs, want) {
			t.Fatalf("runArgs missing %q: %v", want, runArgs)
		}
	}

	res, err := p.Exec(context.Background(), lease, sandbox.ExecRequest{
		Command: []string{"python3", "-"},
		Stdin:   "print('hi')",
		Env:     map[string]string{"B": "2", "A": "1"},
	})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if !res.Truncated || !strings.HasSuffix(res.Stdout, "...[truncated]") {
		t.Fatalf("expected truncated output, got %+v", res)
	}
	if fake.calls[1].stdin != "print('hi')" {
		t.Fatalf("stdin not forwarded: %q", fake.calls[1].stdin)
	}
	if !slices.Contains(fake.calls[1].args, "A=1") || !slices.Contains(fake.calls[1].args, "B=2") {
		t.Fatalf("env args missing: %v", fake.calls[1].args)
	}

	if err := p.Release(context.Background(), lease); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if !slices.Equal(fake.calls[2].args, []string{"rm", "-f", "cid-12345"}) {
		t.Fatalf("unexpected release args: %v", fake.calls[2].args)
	}
}

func TestProviderExecTimeout(t *testing.T) {
	fake := &fakeRunner{
		handler: func(ctx context.Context, _ []string, _ io.Reader, _ io.Writer, _ io.Writer) (int, error) {
			<-ctx.Done()
			return -1, ctx.Err()
		},
	}
	p := New(Options{Runner: fake})
	_, err := p.Exec(context.Background(), sandbox.Lease{ID: "cid-1"}, sandbox.ExecRequest{
		Command: []string{"sleep", "10"},
		Timeout: 30 * time.Millisecond,
	})
	if !errors.Is(err, sandbox.ErrTimeout) {
		t.Fatalf("expected ErrTimeout, got %v", err)
	}
}

func TestProviderPoolLabelsListContainersAndCheckHealth(t *testing.T) {
	fixedNow := time.UnixMilli(1700000123456)
	psLine := `{"ID":"abcdef1234567890","Names":"kepler-sb-abcdef","State":"running","CreatedAt":"2026-12-06 17:41:13 +0800 CST","Labels":"kepler.created_at_ms=1700000123456,kepler.instance=node-a,kepler.managed=true,kepler.pool=1"}` + "\n"
	healthOutput := "true:false:false\n"
	healthCode := 0

	fake := &fakeRunner{
		handler: func(_ context.Context, args []string, _ io.Reader, stdout, _ io.Writer) (int, error) {
			switch args[0] {
			case "run":
				_, _ = io.WriteString(stdout, "abcdef1234567890\n")
				return 0, nil
			case "ps":
				_, _ = io.WriteString(stdout, psLine)
				return 0, nil
			case "inspect":
				_, _ = io.WriteString(stdout, healthOutput)
				return healthCode, nil
			default:
				return 0, nil
			}
		},
	}

	p := New(Options{
		DefaultRuntime: "runc",
		Labels:         sandbox.PoolLabels("node-a"),
		Now:            func() time.Time { return fixedNow },
		Runner:         fake,
	})

	lease, err := p.Acquire(context.Background(), sandbox.DefaultSpec("runc"))
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	runArgs := fake.calls[0].args
	for _, want := range []string{
		"kepler.managed=true",
		"kepler.pool=1",
		"kepler.instance=node-a",
		"kepler.created_at_ms=1700000123456",
	} {
		if !slices.Contains(runArgs, want) {
			t.Fatalf("runArgs missing label %q: %v", want, runArgs)
		}
	}

	containers, err := p.ListContainers(context.Background(), map[string]string{
		sandbox.LabelManaged: "true",
		sandbox.LabelPool:    "1",
	})
	if err != nil {
		t.Fatalf("ListContainers: %v", err)
	}
	if len(containers) != 1 || containers[0].ID != "abcdef1234567890" || containers[0].State != "running" {
		t.Fatalf("unexpected containers: %+v", containers)
	}
	if containers[0].Labels[sandbox.LabelInstance] != "node-a" || !containers[0].CreatedAt.Equal(fixedNow) {
		t.Fatalf("unexpected parsed metadata: %+v", containers[0])
	}

	if err := p.CheckHealth(context.Background(), lease); err != nil {
		t.Fatalf("CheckHealth(healthy): %v", err)
	}
	for _, bad := range []string{"false:false:false\n", "true:true:false\n", "true:false:true\n"} {
		healthOutput = bad
		if err := p.CheckHealth(context.Background(), lease); err == nil {
			t.Fatalf("CheckHealth(%q) expected error, got nil", strings.TrimSpace(bad))
		}
	}
	healthOutput = ""
	healthCode = 1
	if err := p.CheckHealth(context.Background(), lease); err == nil {
		t.Fatal("CheckHealth(exit 1) expected error, got nil")
	}
}

func TestSyncWorkspaceEmptyFastPathTarAndSizeLimit(t *testing.T) {
	var capturedTar []byte
	fake := &fakeRunner{
		handler: func(_ context.Context, _ []string, stdin io.Reader, _, _ io.Writer) (int, error) {
			if stdin != nil {
				capturedTar, _ = io.ReadAll(stdin)
			}
			return 0, nil
		},
	}

	p := New(Options{
		MaxWorkspaceBytes: 64,
		Runner:            fake,
	})
	lease := sandbox.Lease{ID: "cid-ws", Runtime: "runc"}

	// 1. Empty workspace skips docker exec completely (fast path).
	emptyDir := t.TempDir()
	if err := p.SyncWorkspace(context.Background(), lease, emptyDir); err != nil {
		t.Fatalf("SyncWorkspace(empty): %v", err)
	}
	if len(fake.calls) != 0 {
		t.Fatalf("expected 0 docker calls for empty workspace, got %d", len(fake.calls))
	}

	// 2. Non-empty workspace streams tar with normalized POSIX modes and skips .git.
	wsDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(wsDir, ".git"), 0o755); err != nil {
		t.Fatalf("mkdir .git: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wsDir, ".git", "config"), []byte("ignored"), 0o644); err != nil {
		t.Fatalf("write .git/config: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(wsDir, "sub"), 0o755); err != nil {
		t.Fatalf("mkdir sub: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wsDir, "sub", "data.txt"), []byte("hello-ws"), 0o644); err != nil {
		t.Fatalf("write data.txt: %v", err)
	}

	if err := p.SyncWorkspace(context.Background(), lease, wsDir); err != nil {
		t.Fatalf("SyncWorkspace(non-empty): %v", err)
	}
	if len(fake.calls) != 1 || !slices.Equal(fake.calls[0].args, []string{"exec", "-i", "cid-ws", "tar", "-xf", "-", "-C", "/workspace"}) {
		t.Fatalf("unexpected sync call: %+v", fake.calls)
	}
	tr := tar.NewReader(bytes.NewReader(capturedTar))
	foundData := false
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("read tar: %v", err)
		}
		if strings.HasPrefix(hdr.Name, ".git") {
			t.Fatalf("tar must skip .git entries, found %q", hdr.Name)
		}
		if hdr.Name == "sub/data.txt" {
			foundData = true
			if hdr.Mode != 0o644 {
				t.Fatalf("sub/data.txt mode = %o, want 0644", hdr.Mode)
			}
			body, _ := io.ReadAll(tr)
			if string(body) != "hello-ws" {
				t.Fatalf("sub/data.txt body = %q, want hello-ws", string(body))
			}
		}
	}
	if !foundData {
		t.Fatal("expected sub/data.txt in streamed tar archive")
	}

	// 3. Oversized workspace (> MaxWorkspaceBytes=64) fails before invoking docker exec.
	bigDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(bigDir, "big.bin"), bytes.Repeat([]byte("X"), 128), 0o644); err != nil {
		t.Fatalf("write big.bin: %v", err)
	}
	err := p.SyncWorkspace(context.Background(), lease, bigDir)
	if err == nil || !strings.Contains(err.Error(), "exceeds limit") {
		t.Fatalf("expected size limit error, got %v", err)
	}
	if len(fake.calls) != 1 {
		t.Fatalf("oversized workspace should fail before docker exec, calls=%d", len(fake.calls))
	}
}

func TestAcquireCancelledCleansUpContainerByName(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	fake := &fakeRunner{
		handler: func(_ context.Context, args []string, _ io.Reader, _, _ io.Writer) (int, error) {
			if args[0] == "run" {
				cancel()
				return -1, context.Canceled
			}
			return 0, nil
		},
	}

	p := New(Options{Runner: fake})
	if _, err := p.Acquire(ctx, sandbox.DefaultSpec("runc")); err == nil {
		t.Fatal("expected Acquire error on canceled ctx")
	}
	if len(fake.calls) != 2 || fake.calls[1].args[0] != "rm" || fake.calls[1].args[1] != "-f" {
		t.Fatalf("expected best-effort rm -f <name> cleanup after canceled Acquire, got calls=%+v", fake.calls)
	}
	// Verify rm -f targeted the exact deterministic --name from docker run.
	runArgs := fake.calls[0].args
	nameIdx := slices.Index(runArgs, "--name")
	if nameIdx < 0 || nameIdx+1 >= len(runArgs) || fake.calls[1].args[2] != runArgs[nameIdx+1] {
		t.Fatalf("rm -f name %q did not match docker run --name in %v", fake.calls[1].args[2], runArgs)
	}
}

// TestDockerSandboxIntegration verifies real container isolation (runc and gVisor runsc).
// Enable via: KEPLER_TEST_DOCKER_CMD="wsl -e docker" (or "docker" inside Linux/WSL2)
// and optional KEPLER_TEST_SANDBOX_RUNTIME="runsc" (default tests both runc and runsc if available).
func TestDockerSandboxIntegration(t *testing.T) {
	dockerCmd := os.Getenv("KEPLER_TEST_DOCKER_CMD")
	if dockerCmd == "" {
		t.Skip("set KEPLER_TEST_DOCKER_CMD (e.g. 'wsl -e docker' or 'docker') to run real Docker/gVisor sandbox tests")
	}
	runtimes := []string{"runc", "runsc"}
	if rt := os.Getenv("KEPLER_TEST_SANDBOX_RUNTIME"); rt != "" {
		runtimes = []string{rt}
	}

	for _, rt := range runtimes {
		t.Run("runtime="+rt, func(t *testing.T) {
			ctx := context.Background()
			p := New(Options{
				CommandPrefix:  ParseCommandPrefix(dockerCmd),
				DefaultRuntime: rt,
			})

			lease, err := p.Acquire(ctx, sandbox.DefaultSpec(rt))
			if err != nil {
				t.Fatalf("Acquire(%s): %v", rt, err)
			}
			t.Cleanup(func() {
				if err := p.Release(context.Background(), lease); err != nil {
					t.Errorf("Release(%s): %v", rt, err)
				}
			})

			// 1. Basic Python execution via stdin
			res, err := p.Exec(ctx, lease, sandbox.ExecRequest{
				Command: []string{"python3", "-"},
				Stdin:   "print(sum(range(1, 101)))",
				Timeout: 10 * time.Second,
			})
			if err != nil || res.ExitCode != 0 || strings.TrimSpace(res.Stdout) != "5050" {
				t.Fatalf("python exec failed: res=%+v err=%v", res, err)
			}

			// 2. SyncWorkspace copies local host files into /workspace
			tmpDir := t.TempDir()
			if err := os.WriteFile(filepath.Join(tmpDir, "data.csv"), []byte("x\n10\n20\n"), 0o644); err != nil {
				t.Fatalf("write csv: %v", err)
			}
			if err := p.SyncWorkspace(ctx, lease, tmpDir); err != nil {
				t.Fatalf("SyncWorkspace: %v", err)
			}
			res, err = p.Exec(ctx, lease, sandbox.ExecRequest{
				Command: []string{"python3", "-c", "print(open('/workspace/data.csv').read().strip().replace('\\n', ','))"},
				Timeout: 10 * time.Second,
			})
			if err != nil || res.ExitCode != 0 || strings.TrimSpace(res.Stdout) != "x,10,20" {
				t.Fatalf("workspace read failed: res=%+v err=%v", res, err)
			}

			// 3. Isolation check A: root filesystem MUST be read-only
			res, err = p.Exec(ctx, lease, sandbox.ExecRequest{
				Command: []string{"python3", "-c", "open('/etc/kepler_escape', 'w').write('x')"},
				Timeout: 10 * time.Second,
			})
			if err != nil || res.ExitCode == 0 {
				t.Fatalf("expected read-only rootfs failure, got res=%+v err=%v", res, err)
			}

			// 4. Isolation check B: external network MUST be blocked (--network=none)
			res, err = p.Exec(ctx, lease, sandbox.ExecRequest{
				Command: []string{"python3", "-c", "import socket; s=socket.create_connection(('1.1.1.1', 80), timeout=2)"},
				Timeout: 10 * time.Second,
			})
			if err != nil || res.ExitCode == 0 {
				t.Fatalf("expected network isolation failure, got res=%+v err=%v", res, err)
			}

			// 5. Isolation check C: host secrets/env MUST NOT leak into container
			res, err = p.Exec(ctx, lease, sandbox.ExecRequest{
				Command: []string{"python3", "-c", "import os; print(os.environ.get('DEEPSEEK_API_KEY', ''))"},
				Timeout: 10 * time.Second,
			})
			if err != nil || res.ExitCode != 0 || strings.TrimSpace(res.Stdout) != "" {
				t.Fatalf("expected clean env, got res=%+v err=%v", res, err)
			}
		})
	}
}
