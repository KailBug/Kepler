package docker

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/KailBug/Kepler/internal/sandbox"
	"github.com/KailBug/Kepler/internal/telemetry"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

const (
	defaultImage          = "python:3.12-alpine"
	defaultNetworkMode    = "none"
	defaultMemoryMB       = int64(256)
	defaultCPUMilli       = int64(500)
	defaultPIDsLimit      = int64(64)
	defaultTmpfsMB        = int64(64)
	defaultMaxOutputBytes    = 64 * 1024
	defaultMaxWorkspaceBytes = 32 * 1024 * 1024
	defaultExecTimeout       = 30 * time.Second
	defaultReleaseTimeout = 10 * time.Second
	workspaceDir          = "/workspace"
)

// CommandRunner abstracts subprocess execution so the provider can be unit-tested without Docker.
type CommandRunner interface {
	Run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) (exitCode int, err error)
}

// Options configures the Docker/gVisor SandboxProvider.
type Options struct {
	// CommandPrefix specifies how to invoke docker, e.g. ["docker"] or ["wsl", "-e", "docker"].
	CommandPrefix  []string
	DefaultRuntime string // "runc" | "runsc"
	DefaultImage   string
	MaxOutputBytes    int
	MaxWorkspaceBytes int64
	DefaultTimeout    time.Duration
	// Labels attaches additional static Docker labels to every container created by Acquire
	// (e.g. sandbox.PoolLabels(instanceID) -> kepler.pool=1, kepler.instance=...).
	Labels map[string]string
	// Now overrides the clock for deterministic label timestamps in tests.
	Now    func() time.Time
	Runner CommandRunner
}

// Provider implements sandbox.Provider on top of Docker Engine with optional gVisor (runsc) runtime.
type Provider struct {
	prefix            []string
	runner            CommandRunner
	defaultRuntime    string
	defaultImage      string
	maxOutputBytes    int
	maxWorkspaceBytes int64
	defaultTimeout    time.Duration
	labels            map[string]string
	now               func() time.Time
}

var (
	_ sandbox.Provider            = (*Provider)(nil)
	_ sandbox.ContainerLister     = (*Provider)(nil)
	_ sandbox.HealthChecker       = (*Provider)(nil)
	_ sandbox.InteractiveExecutor = (*Provider)(nil)
)

func New(opts Options) *Provider {
	prefix := opts.CommandPrefix
	if len(prefix) == 0 {
		prefix = []string{"docker"}
	}
	copiedPrefix := append([]string(nil), prefix...)
	runner := opts.Runner
	if runner == nil {
		runner = &execRunner{prefix: copiedPrefix}
	}
	img := opts.DefaultImage
	if img == "" {
		img = defaultImage
	}
	maxOut := opts.MaxOutputBytes
	if maxOut <= 0 {
		maxOut = defaultMaxOutputBytes
	}
	maxWS := opts.MaxWorkspaceBytes
	if maxWS <= 0 {
		maxWS = defaultMaxWorkspaceBytes
	}
	timeout := opts.DefaultTimeout
	if timeout <= 0 {
		timeout = defaultExecTimeout
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	var labels map[string]string
	if len(opts.Labels) > 0 {
		labels = maps.Clone(opts.Labels)
	}
	return &Provider{
		prefix:            copiedPrefix,
		runner:            runner,
		defaultRuntime:    opts.DefaultRuntime,
		defaultImage:      img,
		maxOutputBytes:    maxOut,
		maxWorkspaceBytes: maxWS,
		defaultTimeout:    timeout,
		labels:            labels,
		now:               nowFn,
	}
}

// ParseCommandPrefix splits a space-separated command string (e.g. "wsl -e docker") into argv.
func ParseCommandPrefix(raw string) []string {
	fields := strings.Fields(raw)
	if len(fields) == 0 {
		return []string{"docker"}
	}
	return fields
}

func (p *Provider) Acquire(ctx context.Context, spec sandbox.Spec) (sandbox.Lease, error) {
	resolved := p.resolveSpec(spec)
	name := "kepler-sb-" + uuid.NewString()[:12]
	createdAt := p.now()
	args := buildRunArgs(name, resolved, p.labels, createdAt.UnixMilli())

	var stdout, stderr bytes.Buffer
	code, err := p.runner.Run(ctx, args, nil, &stdout, &stderr)
	if err != nil {
		if ctx.Err() != nil {
			cleanCtx, cancel := context.WithTimeout(context.Background(), defaultReleaseTimeout)
			_, _ = p.runner.Run(cleanCtx, []string{"rm", "-f", name}, nil, io.Discard, io.Discard)
			cancel()
		}
		return sandbox.Lease{}, fmt.Errorf("docker acquire: %w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
	}
	if code != 0 {
		if ctx.Err() != nil {
			cleanCtx, cancel := context.WithTimeout(context.Background(), defaultReleaseTimeout)
			_, _ = p.runner.Run(cleanCtx, []string{"rm", "-f", name}, nil, io.Discard, io.Discard)
			cancel()
		}
		return sandbox.Lease{}, fmt.Errorf("docker acquire exited %d: %s", code, strings.TrimSpace(stderr.String()))
	}

	containerID := strings.TrimSpace(stdout.String())
	if containerID == "" {
		containerID = name
	}
	return sandbox.Lease{
		ID:        containerID,
		Runtime:   resolved.Runtime,
		CreatedAt: createdAt,
	}, nil
}

func (p *Provider) Exec(ctx context.Context, lease sandbox.Lease, req sandbox.ExecRequest) (sandbox.ExecResult, error) {
	if lease.ID == "" {
		return sandbox.ExecResult{}, errors.New("sandbox lease ID is required")
	}
	if len(req.Command) == 0 {
		return sandbox.ExecResult{}, errors.New("sandbox exec command is required")
	}

	ctx, span := telemetry.Tracer("kepler.sandbox").Start(ctx, "kepler.sandbox.exec")
	defer span.End()
	span.SetAttributes(
		attribute.String("kepler.sandbox.id", lease.ID),
		attribute.String("kepler.sandbox.runtime", lease.Runtime),
	)

	timeout := req.Timeout
	if timeout <= 0 {
		timeout = p.defaultTimeout
	}
	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	args := buildExecArgs(lease.ID, req)
	var stdin io.Reader
	if req.Stdin != "" {
		stdin = strings.NewReader(req.Stdin)
	}
	stdout := newBoundedBuffer(p.maxOutputBytes)
	stderr := newBoundedBuffer(p.maxOutputBytes)

	start := time.Now()
	code, err := p.runner.Run(execCtx, args, stdin, stdout, stderr)
	duration := time.Since(start)

	res := sandbox.ExecResult{
		ExitCode:  code,
		Stdout:    stdout.String(),
		Stderr:    stderr.String(),
		Truncated: stdout.truncated || stderr.truncated,
		Duration:  duration,
	}
	span.SetAttributes(
		attribute.Int("kepler.sandbox.exit_code", res.ExitCode),
		attribute.Bool("kepler.sandbox.truncated", res.Truncated),
		attribute.Int64("kepler.sandbox.duration_ms", duration.Milliseconds()),
	)
	if errors.Is(execCtx.Err(), context.DeadlineExceeded) {
		res.ExitCode = -1
		span.SetStatus(codes.Error, sandbox.ErrTimeout.Error())
		return res, sandbox.ErrTimeout
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return res, fmt.Errorf("docker exec: %w", err)
	}
	return res, nil
}

// StartInteractive launches a persistent interactive process with bidirectional stdio pipes inside lease.
func (p *Provider) StartInteractive(ctx context.Context, lease sandbox.Lease, req sandbox.ExecRequest) (sandbox.InteractiveSession, error) {
	if lease.ID == "" {
		return nil, errors.New("sandbox lease ID is required")
	}
	if len(req.Command) == 0 {
		return nil, errors.New("sandbox interactive command is required")
	}
	interactiveReq := req
	interactiveReq.Stdin = "1" // ensure `docker exec -i` keeps stdin open
	execArgs := buildExecArgs(lease.ID, interactiveReq)

	fullArgs := make([]string, 0, len(p.prefix)-1+len(execArgs))
	fullArgs = append(fullArgs, p.prefix[1:]...)
	fullArgs = append(fullArgs, execArgs...)

	cmd := exec.CommandContext(ctx, p.prefix[0], fullArgs...)
	cmd.WaitDelay = 2 * time.Second

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("docker interactive stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("docker interactive stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("docker interactive stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("docker interactive start: %w", err)
	}
	return &dockerInteractiveSession{
		cmd:    cmd,
		stdin:  stdin,
		stdout: stdout,
		stderr: stderr,
	}, nil
}

type dockerInteractiveSession struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser
	stderr io.ReadCloser
}

func (s *dockerInteractiveSession) Stdin() io.WriteCloser { return s.stdin }
func (s *dockerInteractiveSession) Stdout() io.ReadCloser { return s.stdout }
func (s *dockerInteractiveSession) Stderr() io.ReadCloser { return s.stderr }
func (s *dockerInteractiveSession) Wait() error           { return s.cmd.Wait() }
func (s *dockerInteractiveSession) Kill() error {
	_ = s.stdin.Close()
	if s.cmd.Process != nil {
		return s.cmd.Process.Kill()
	}
	return nil
}

// SyncWorkspace streams a read-only snapshot of hostDir into the container's writable tmpfs
// /workspace directory using tar over stdin. Empty workspaces short-circuit without invoking docker exec,
// and total streamed bytes are bounded by MaxWorkspaceBytes.
func (p *Provider) SyncWorkspace(ctx context.Context, lease sandbox.Lease, hostDir string) error {
	if lease.ID == "" {
		return errors.New("sandbox lease ID is required")
	}
	info, err := os.Stat(hostDir)
	if err != nil {
		return fmt.Errorf("stat workspace %q: %w", hostDir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("workspace %q is not a directory", hostDir)
	}

	ctx, span := telemetry.Tracer("kepler.sandbox").Start(ctx, "kepler.sandbox.sync_workspace")
	defer span.End()
	span.SetAttributes(
		attribute.String("kepler.sandbox.id", lease.ID),
		attribute.String("kepler.sandbox.runtime", lease.Runtime),
	)

	fileCount, totalBytes, err := inspectWorkspaceDir(hostDir, p.maxWorkspaceBytes)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err
	}
	span.SetAttributes(
		attribute.Int("kepler.sandbox.workspace_entries", fileCount),
		attribute.Int64("kepler.sandbox.workspace_bytes", totalBytes),
	)
	if fileCount == 0 {
		return nil
	}

	pr, pw := io.Pipe()
	tarErrCh := make(chan error, 1)
	go func() {
		err := writeDirTar(hostDir, pw, p.maxWorkspaceBytes)
		_ = pw.CloseWithError(err)
		tarErrCh <- err
	}()

	var stderr bytes.Buffer
	code, runErr := p.runner.Run(ctx, []string{"exec", "-i", lease.ID, "tar", "-xf", "-", "-C", workspaceDir}, pr, io.Discard, &stderr)
	_ = pr.Close()
	tarErr := <-tarErrCh

	if tarErr != nil {
		span.RecordError(tarErr)
		span.SetStatus(codes.Error, tarErr.Error())
		return fmt.Errorf("archive workspace: %w", tarErr)
	}
	if runErr != nil {
		span.RecordError(runErr)
		span.SetStatus(codes.Error, runErr.Error())
		return fmt.Errorf("sync workspace: %w (stderr: %s)", runErr, strings.TrimSpace(stderr.String()))
	}
	if code != 0 {
		err := fmt.Errorf("sync workspace exited %d: %s", code, strings.TrimSpace(stderr.String()))
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err
	}
	return nil
}

func (p *Provider) Release(ctx context.Context, lease sandbox.Lease) error {
	if lease.ID == "" {
		return nil
	}
	// Always attempt cleanup even if caller's context was canceled or timed out.
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultReleaseTimeout)
	defer cancel()

	var stderr bytes.Buffer
	code, err := p.runner.Run(cleanupCtx, []string{"rm", "-f", lease.ID}, nil, io.Discard, &stderr)
	if err != nil {
		return fmt.Errorf("docker release %s: %w (stderr: %s)", lease.ID, err, strings.TrimSpace(stderr.String()))
	}
	if code != 0 && !strings.Contains(stderr.String(), "No such container") {
		return fmt.Errorf("docker release %s exited %d: %s", lease.ID, code, strings.TrimSpace(stderr.String()))
	}
	return nil
}

// ListContainers implements sandbox.ContainerLister by enumerating Docker containers matching labels.
func (p *Provider) ListContainers(ctx context.Context, labels map[string]string) ([]sandbox.ContainerInfo, error) {
	args := []string{"ps", "-a", "--no-trunc"}
	if len(labels) > 0 {
		keys := make([]string, 0, len(labels))
		for k := range labels {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			v := labels[k]
			if v == "" {
				args = append(args, "--filter", "label="+k)
			} else {
				args = append(args, "--filter", "label="+k+"="+v)
			}
		}
	}
	args = append(args, "--format", "{{json .}}")

	var stdout, stderr bytes.Buffer
	code, err := p.runner.Run(ctx, args, nil, &stdout, &stderr)
	if err != nil {
		return nil, fmt.Errorf("docker ps: %w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
	}
	if code != 0 {
		return nil, fmt.Errorf("docker ps exited %d: %s", code, strings.TrimSpace(stderr.String()))
	}

	var out []sandbox.ContainerInfo
	scanner := bufio.NewScanner(&stdout)
	scanner.Buffer(make([]byte, 0, 16*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var row struct {
			ID        string `json:"ID"`
			Names     string `json:"Names"`
			State     string `json:"State"`
			CreatedAt string `json:"CreatedAt"`
			Labels    string `json:"Labels"`
		}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return nil, fmt.Errorf("parse docker ps json %q: %w", line, err)
		}
		parsedLabels := parseDockerLabels(row.Labels)
		createdAt := parseContainerCreatedAt(parsedLabels, row.CreatedAt)
		out = append(out, sandbox.ContainerInfo{
			ID:        strings.TrimSpace(row.ID),
			Name:      strings.TrimSpace(row.Names),
			State:     strings.ToLower(strings.TrimSpace(row.State)),
			Labels:    parsedLabels,
			CreatedAt: createdAt,
		})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// CheckHealth implements sandbox.HealthChecker by verifying via docker inspect that the container
// is currently running, not paused, and not OOM-killed.
func (p *Provider) CheckHealth(ctx context.Context, lease sandbox.Lease) error {
	if lease.ID == "" {
		return errors.New("sandbox lease ID is required")
	}
	var stdout, stderr bytes.Buffer
	code, err := p.runner.Run(ctx, []string{
		"inspect", "--format", "{{.State.Running}}:{{.State.Paused}}:{{.State.OOMKilled}}", lease.ID,
	}, nil, &stdout, &stderr)
	if err != nil {
		return fmt.Errorf("docker inspect %s: %w (stderr: %s)", lease.ID, err, strings.TrimSpace(stderr.String()))
	}
	if code != 0 {
		return fmt.Errorf("docker inspect %s exited %d: %s", lease.ID, code, strings.TrimSpace(stderr.String()))
	}
	state := strings.TrimSpace(stdout.String())
	if state != "true:false:false" {
		return fmt.Errorf("container %s unhealthy (running:paused:oom=%q)", lease.ID, state)
	}
	return nil
}

func parseDockerLabels(raw string) map[string]string {
	out := make(map[string]string)
	if strings.TrimSpace(raw) == "" {
		return out
	}
	for _, part := range strings.Split(raw, ",") {
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		if k != "" {
			out[k] = strings.TrimSpace(v)
		}
	}
	return out
}

func parseContainerCreatedAt(labels map[string]string, rawCreatedAt string) time.Time {
	if rawMs := strings.TrimSpace(labels[sandbox.LabelCreatedAtMs]); rawMs != "" {
		if ms, err := strconv.ParseInt(rawMs, 10, 64); err == nil && ms > 0 {
			return time.UnixMilli(ms)
		}
	}
	trimmed := strings.TrimSpace(rawCreatedAt)
	for _, layout := range []string{
		"2006-01-02 15:04:05 -0700 MST",
		time.RFC3339Nano,
		time.RFC3339,
	} {
		if t, err := time.Parse(layout, trimmed); err == nil {
			return t
		}
	}
	return time.Time{}
}

func (p *Provider) resolveSpec(spec sandbox.Spec) sandbox.Spec {
	if spec.Image == "" {
		spec.Image = p.defaultImage
	}
	if spec.Runtime == "" {
		spec.Runtime = p.defaultRuntime
	}
	if spec.NetworkMode == "" {
		spec.NetworkMode = defaultNetworkMode
	}
	if spec.MemoryMB <= 0 {
		spec.MemoryMB = defaultMemoryMB
	}
	if spec.CPUMilli <= 0 {
		spec.CPUMilli = defaultCPUMilli
	}
	if spec.PIDsLimit <= 0 {
		spec.PIDsLimit = defaultPIDsLimit
	}
	if spec.TmpfsMB <= 0 {
		spec.TmpfsMB = defaultTmpfsMB
	}
	return spec
}

func buildRunArgs(name string, spec sandbox.Spec, extraLabels map[string]string, createdAtMs int64) []string {
	mergedLabels := map[string]string{
		sandbox.LabelManaged: "true",
	}
	for k, v := range extraLabels {
		if k != "" {
			mergedLabels[k] = v
		}
	}
	if createdAtMs > 0 {
		mergedLabels[sandbox.LabelCreatedAtMs] = strconv.FormatInt(createdAtMs, 10)
	}
	labelKeys := make([]string, 0, len(mergedLabels))
	for k := range mergedLabels {
		labelKeys = append(labelKeys, k)
	}
	sort.Strings(labelKeys)

	args := []string{
		"run", "-d",
		"--name", name,
	}
	for _, k := range labelKeys {
		args = append(args, "--label", k+"="+mergedLabels[k])
	}
	args = append(args, "--network="+spec.NetworkMode)
	if spec.Runtime != "" {
		args = append(args, "--runtime="+spec.Runtime)
	}
	if spec.ReadOnly {
		args = append(args, "--read-only")
	}
	tmpfsOpt := fmt.Sprintf("rw,noexec,nosuid,size=%dm", spec.TmpfsMB)
	args = append(args,
		"--tmpfs", "/tmp:"+tmpfsOpt,
		"--tmpfs", workspaceDir+":"+tmpfsOpt,
		"--workdir", workspaceDir,
		"--memory="+strconv.FormatInt(spec.MemoryMB, 10)+"m",
		"--memory-swap="+strconv.FormatInt(spec.MemoryMB, 10)+"m",
		"--cpus="+formatCPUCores(spec.CPUMilli),
		"--pids-limit="+strconv.FormatInt(spec.PIDsLimit, 10),
		"--cap-drop=ALL",
		"--security-opt=no-new-privileges",
		spec.Image,
		"sh", "-c", "trap 'exit 0' TERM INT; while true; do sleep 60 & wait $!; done",
	)
	return args
}

func buildExecArgs(containerID string, req sandbox.ExecRequest) []string {
	args := []string{"exec"}
	if req.Stdin != "" {
		args = append(args, "-i")
	}
	workDir := req.WorkDir
	if workDir == "" {
		workDir = workspaceDir
	}
	args = append(args, "-w", workDir)

	if len(req.Env) > 0 {
		keys := make([]string, 0, len(req.Env))
		for k := range req.Env {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			args = append(args, "-e", k+"="+req.Env[k])
		}
	}
	args = append(args, containerID)
	args = append(args, req.Command...)
	return args
}

func formatCPUCores(milli int64) string {
	return strconv.FormatFloat(float64(milli)/1000.0, 'f', 3, 64)
}

func inspectWorkspaceDir(root string, maxBytes int64) (entries int, totalBytes int64, err error) {
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return 0, 0, err
	}
	err = filepath.WalkDir(absRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(absRoot, path)
		if err != nil || rel == "." {
			return err
		}
		if d.Name() == ".git" && d.IsDir() {
			return filepath.SkipDir
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		entries++
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		totalBytes += info.Size()
		if maxBytes > 0 && totalBytes > maxBytes {
			return fmt.Errorf("workspace size exceeds limit of %d bytes", maxBytes)
		}
		return nil
	})
	return entries, totalBytes, err
}

func writeDirTar(root string, dst io.Writer, maxBytes int64) error {
	tw := tar.NewWriter(dst)
	defer tw.Close()

	absRoot, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	var written int64
	return filepath.WalkDir(absRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(absRoot, path)
		if err != nil || rel == "." {
			return err
		}
		// Skip .git metadata and symlinks to prevent host path escape.
		if d.Name() == ".git" && d.IsDir() {
			return filepath.SkipDir
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}

		info, err := d.Info()
		if err != nil {
			return err
		}
		hdr, err := tar.FileInfoHeader(info, "")
		if err != nil {
			return err
		}
		hdr.Name = filepath.ToSlash(rel)
		// Normalize POSIX permissions without setuid/setgid bits across Windows/Linux hosts.
		if d.IsDir() {
			hdr.Mode = 0o755
		} else {
			hdr.Mode = 0o644
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		written += info.Size()
		if maxBytes > 0 && written > maxBytes {
			return fmt.Errorf("workspace size exceeds limit of %d bytes", maxBytes)
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(tw, io.LimitReader(f, info.Size()))
		closeErr := f.Close()
		if copyErr != nil {
			return copyErr
		}
		return closeErr
	})
}

type execRunner struct {
	prefix []string
}

func (r *execRunner) Run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) (int, error) {
	full := make([]string, 0, len(r.prefix)-1+len(args))
	full = append(full, r.prefix[1:]...)
	full = append(full, args...)

	cmd := exec.CommandContext(ctx, r.prefix[0], full...)
	cmd.WaitDelay = 2 * time.Second
	cmd.Stdin = stdin
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	err := cmd.Run()
	if err == nil {
		return 0, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode(), nil
	}
	return -1, err
}

type boundedBuffer struct {
	limit     int
	buf       bytes.Buffer
	truncated bool
}

func newBoundedBuffer(limit int) *boundedBuffer {
	return &boundedBuffer{limit: limit}
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if b.buf.Len() >= b.limit {
		b.truncated = true
		return n, nil
	}
	rem := b.limit - b.buf.Len()
	if len(p) > rem {
		b.buf.Write(p[:rem])
		b.truncated = true
		return n, nil
	}
	b.buf.Write(p)
	return n, nil
}

func (b *boundedBuffer) String() string {
	if b.truncated {
		return b.buf.String() + "\n...[truncated]"
	}
	return b.buf.String()
}
