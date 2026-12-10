package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/KailBug/Kepler/internal/controlplane"
	"github.com/KailBug/Kepler/internal/sandbox"
	"github.com/KailBug/Kepler/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

const (
	defaultStdioInitialBackoff = 100 * time.Millisecond
	defaultStdioMaxBackoff     = 5 * time.Second
	defaultStdioKillGrace      = 200 * time.Millisecond
	maxStderrTailLines         = 16
)

// StdioProcess abstracts a spawned bidirectional stdio child process (host OS or sandbox container).
// Callers must drain Stdout and Stderr until EOF before invoking Wait.
type StdioProcess interface {
	Stdin() io.WriteCloser
	Stdout() io.ReadCloser
	Stderr() io.ReadCloser
	Wait() error
	Kill() error
}

// StdioProcessDialer launches a new stdio MCP server process.
type StdioProcessDialer func(ctx context.Context) (proc StdioProcess, cleanup func(), err error)

// StdioUpstreamOptions configures a managed stdio upstream MCP client.
type StdioUpstreamOptions struct {
	Name            string
	Command         string
	Args            []string
	Env             map[string]string
	WorkDir         string
	Timeout         time.Duration
	InitialBackoff  time.Duration
	MaxBackoff      time.Duration
	Sandbox         bool
	SandboxImage    string
	SandboxProvider sandbox.Provider
	SandboxSpec     sandbox.Spec
	Dialer          StdioProcessDialer // optional override for tests
	Secrets         []string           // redacted from stderr logs
	Logger          *slog.Logger
}

// StdioUpstream manages a child stdio MCP server process (with automatic restart,
// exponential backoff, redacted stderr logging, and optional sandbox execution).
type StdioUpstream struct {
	name           string
	timeout        time.Duration
	initialBackoff time.Duration
	maxBackoff     time.Duration
	sandboxed      bool
	dialer         StdioProcessDialer
	secrets        []string
	logger         *slog.Logger

	closed atomic.Bool

	spawnMu             sync.Mutex
	mu                  sync.Mutex
	active              *stdioSession
	consecutiveFailures int
	nextRetryAt         time.Time
}

var _ Upstream = (*StdioUpstream)(nil)

// NewStdioUpstream constructs a validated stdio upstream MCP proxy.
func NewStdioUpstream(opts StdioUpstreamOptions) (*StdioUpstream, error) {
	name := strings.TrimSpace(opts.Name)
	if _, _, ok := controlplane.SplitNamespacedTool(name + ".probe"); !ok {
		return nil, fmt.Errorf("invalid upstream name %q", opts.Name)
	}
	cmdName := strings.TrimSpace(opts.Command)
	if opts.Dialer == nil && cmdName == "" {
		return nil, fmt.Errorf("upstream %q (stdio): command is required", name)
	}
	if opts.Timeout < 0 {
		return nil, fmt.Errorf("upstream %q: timeout must be non-negative", name)
	}
	timeout := opts.Timeout
	if timeout == 0 {
		timeout = controlplane.DefaultUpstreamTimeout
	}
	initBackoff := opts.InitialBackoff
	if initBackoff <= 0 {
		initBackoff = defaultStdioInitialBackoff
	}
	maxBackoff := opts.MaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = defaultStdioMaxBackoff
	}
	if maxBackoff < initBackoff {
		maxBackoff = initBackoff
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	dialer := opts.Dialer
	if dialer == nil {
		if opts.Sandbox {
			if opts.SandboxProvider == nil {
				return nil, fmt.Errorf("upstream %q (stdio): sandbox=true requires a configured SandboxProvider", name)
			}
			ie, ok := opts.SandboxProvider.(sandbox.InteractiveExecutor)
			if !ok {
				return nil, fmt.Errorf("upstream %q (stdio): configured SandboxProvider does not implement InteractiveExecutor", name)
			}
			spec := opts.SandboxSpec
			if strings.TrimSpace(opts.SandboxImage) != "" {
				spec.Image = strings.TrimSpace(opts.SandboxImage)
			}
			dialer = newSandboxStdioDialer(opts.SandboxProvider, ie, spec, cmdName, slices.Clone(opts.Args), maps.Clone(opts.Env), strings.TrimSpace(opts.WorkDir), timeout)
		} else {
			dialer = newHostStdioDialer(cmdName, slices.Clone(opts.Args), maps.Clone(opts.Env), strings.TrimSpace(opts.WorkDir))
		}
	}

	secrets := slices.Clone(opts.Secrets)
	secrets = append(secrets, extractEnvSecrets(opts.Env)...)

	return &StdioUpstream{
		name:           name,
		timeout:        timeout,
		initialBackoff: initBackoff,
		maxBackoff:     maxBackoff,
		sandboxed:      opts.Sandbox,
		dialer:         dialer,
		secrets:        secrets,
		logger:         logger,
	}, nil
}

func (u *StdioUpstream) Name() string { return u.name }

func (u *StdioUpstream) ListTools(ctx context.Context) ([]ToolMetadata, error) {
	if u.closed.Load() {
		return nil, fmt.Errorf("upstream %q is closed", u.name)
	}

	var all []ToolMetadata
	var cursor string
	for page := 0; page < maxToolsListPages; page++ {
		params := map[string]any{}
		if cursor != "" {
			params["cursor"] = cursor
		}
		raw, err := u.callWithAutoRestart(ctx, "tools/list", params, false)
		if err != nil {
			return nil, err
		}
		tools, next, err := parseMCPToolsListResult(raw)
		if err != nil {
			return nil, fmt.Errorf("upstream %q: %w", u.name, err)
		}
		all = append(all, tools...)
		if next == "" {
			break
		}
		cursor = next
	}
	return all, nil
}

func (u *StdioUpstream) CallTool(ctx context.Context, remoteTool string, call CallContext, args json.RawMessage) (CallResult, error) {
	if u.closed.Load() {
		return CallResult{}, fmt.Errorf("upstream %q is closed", u.name)
	}
	remoteTool = strings.TrimSpace(remoteTool)
	if remoteTool == "" {
		return CallResult{}, fmt.Errorf("%w: empty remote tool name", ErrToolNotFound)
	}

	ctx, span := telemetry.Tracer("kepler.gateway").Start(ctx, "kepler.gateway.upstream.stdio")
	defer span.End()
	span.SetAttributes(
		attribute.String("kepler.upstream.name", u.name),
		attribute.String("kepler.upstream.transport", controlplane.UpstreamTransportStdio),
		attribute.Bool("kepler.upstream.sandbox", u.sandboxed),
		attribute.String("gen_ai.tool.name", remoteTool),
	)

	traceparent := telemetry.InjectTraceparent(ctx)
	params := buildMCPCallToolParams(remoteTool, call, args, traceparent)

	raw, err := u.callWithAutoRestart(ctx, "tools/call", params, true)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return CallResult{}, err
	}
	res, err := parseMCPCallToolResult(raw)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return CallResult{}, fmt.Errorf("upstream %q: %w", u.name, err)
	}
	if res.IsError {
		span.SetStatus(codes.Error, "upstream tool returned isError=true")
	}
	return res, nil
}

func (u *StdioUpstream) Close(ctx context.Context) error {
	if !u.closed.CompareAndSwap(false, true) {
		return nil
	}
	u.mu.Lock()
	sess := u.active
	u.active = nil
	u.mu.Unlock()

	if sess == nil {
		return nil
	}
	return sess.shutdown(ctx)
}

func (u *StdioUpstream) callWithAutoRestart(
	ctx context.Context,
	method string,
	params any,
	notifyCancelOnAbort bool,
) (json.RawMessage, error) {
	sess, err := u.ensureSession(ctx)
	if err != nil {
		return nil, err
	}

	callCtx := ctx
	var cancel context.CancelFunc
	if u.timeout > 0 {
		callCtx, cancel = context.WithTimeout(ctx, u.timeout)
		defer cancel()
	}

	raw, sent, err := sess.call(callCtx, ctx, method, params, notifyCancelOnAbort)
	if err != nil && !sent && sess.isDead() {
		// Session died while idle before the request frame could be written; respawn once cleanly.
		sess2, startErr := u.ensureSession(ctx)
		if startErr != nil {
			return nil, startErr
		}
		raw, _, err = sess2.call(callCtx, ctx, method, params, notifyCancelOnAbort)
	}
	return raw, err
}

func (u *StdioUpstream) ensureSession(ctx context.Context) (*stdioSession, error) {
	// Fast path without spawn serialization if a healthy session is already running.
	u.mu.Lock()
	if u.closed.Load() {
		u.mu.Unlock()
		return nil, fmt.Errorf("upstream %q is closed", u.name)
	}
	if u.active != nil && !u.active.isDead() {
		sess := u.active
		u.mu.Unlock()
		return sess, nil
	}
	u.mu.Unlock()

	// Serialize concurrent process startups without holding u.mu across I/O or shutdown.
	u.spawnMu.Lock()
	defer u.spawnMu.Unlock()

	for {
		u.mu.Lock()
		if u.closed.Load() {
			u.mu.Unlock()
			return nil, fmt.Errorf("upstream %q is closed", u.name)
		}
		if u.active != nil && !u.active.isDead() {
			sess := u.active
			u.mu.Unlock()
			return sess, nil
		}
		u.active = nil
		waitDur := time.Until(u.nextRetryAt)
		u.mu.Unlock()

		if waitDur > 0 {
			timer := time.NewTimer(waitDur)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, fmt.Errorf("upstream %q backoff wait aborted: %w", u.name, ctx.Err())
			case <-timer.C:
			}
			continue
		}

		if u.closed.Load() {
			return nil, fmt.Errorf("upstream %q is closed", u.name)
		}

		sess, err := u.spawnAndInitialize(ctx)
		if err != nil {
			u.mu.Lock()
			u.consecutiveFailures++
			backoff := u.computeBackoff(u.consecutiveFailures)
			u.nextRetryAt = time.Now().Add(backoff)
			failures := u.consecutiveFailures
			u.mu.Unlock()

			u.logger.Warn("stdio upstream startup failed",
				"upstream", u.name,
				"failures", failures,
				"backoff", backoff,
				"error", err,
			)
			return nil, err
		}

		u.mu.Lock()
		if u.closed.Load() {
			u.mu.Unlock()
			_ = sess.shutdown(context.Background())
			return nil, fmt.Errorf("upstream %q is closed", u.name)
		}
		u.consecutiveFailures = 0
		u.nextRetryAt = time.Time{}
		u.active = sess
		u.mu.Unlock()

		u.logger.Info("stdio upstream started", "upstream", u.name, "sandbox", u.sandboxed)
		return sess, nil
	}
}

func (u *StdioUpstream) computeBackoff(failures int) time.Duration {
	if failures <= 1 {
		return u.initialBackoff
	}
	d := u.initialBackoff
	for i := 1; i < failures; i++ {
		if d >= u.maxBackoff/2 {
			return u.maxBackoff
		}
		d *= 2
	}
	if d > u.maxBackoff {
		return u.maxBackoff
	}
	return d
}

func (u *StdioUpstream) spawnAndInitialize(ctx context.Context) (*stdioSession, error) {
	startCtx := ctx
	var cancel context.CancelFunc
	if u.timeout > 0 {
		startCtx, cancel = context.WithTimeout(ctx, u.timeout)
		defer cancel()
	}

	proc, cleanup, err := u.dialer(startCtx)
	if err != nil {
		return nil, fmt.Errorf("upstream %q spawn failed: %w", u.name, err)
	}

	sess := newStdioSession(u, proc, cleanup)
	sess.startLoops()

	if _, _, err := sess.call(startCtx, startCtx, "initialize", mcpInitializeParams(), false); err != nil {
		_ = sess.shutdown(context.Background())
		tail := sess.stderrSnapshot()
		if tail != "" {
			return nil, fmt.Errorf("upstream %q initialize failed: %w (stderr: %s)", u.name, err, tail)
		}
		return nil, fmt.Errorf("upstream %q initialize failed: %w", u.name, err)
	}

	if err := sess.writeNotification("notifications/initialized", nil); err != nil {
		_ = sess.shutdown(context.Background())
		return nil, fmt.Errorf("upstream %q send notifications/initialized: %w", u.name, err)
	}

	return sess, nil
}

type stdioSession struct {
	owner   *StdioUpstream
	proc    StdioProcess
	cleanup func()

	nextID   atomic.Int64
	deadCh   chan struct{}
	exitedCh chan struct{}
	deadOnce sync.Once

	writeMu sync.Mutex

	pendingMu sync.Mutex
	pending   map[int64]chan jsonRPCWireMessage
	exitErr   error

	stderrMu   sync.Mutex
	stderrTail []string
}

func newStdioSession(owner *StdioUpstream, proc StdioProcess, cleanup func()) *stdioSession {
	return &stdioSession{
		owner:    owner,
		proc:     proc,
		cleanup:  cleanup,
		deadCh:   make(chan struct{}),
		exitedCh: make(chan struct{}),
		pending:  make(map[int64]chan jsonRPCWireMessage),
	}
}

func (s *stdioSession) isDead() bool {
	select {
	case <-s.deadCh:
		return true
	default:
		return false
	}
}

func (s *stdioSession) startLoops() {
	var readersWG sync.WaitGroup
	readersWG.Add(2)

	go func() {
		defer readersWG.Done()
		s.readStdoutLoop()
	}()
	go func() {
		defer readersWG.Done()
		s.readStderrLoop()
	}()
	go func() {
		defer close(s.exitedCh)
		readersWG.Wait()
		waitErr := s.proc.Wait()
		if s.cleanup != nil {
			s.cleanup()
		}
		s.markDead(waitErr)
	}()
}

func (s *stdioSession) readStdoutLoop() {
	scanner := bufio.NewScanner(s.proc.Stdout())
	scanner.Buffer(make([]byte, 0, 64*1024), maxUpstreamWireBytes)

	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var msg jsonRPCWireMessage
		if err := json.Unmarshal(line, &msg); err != nil {
			s.owner.logger.Warn("stdio upstream emitted non-json stdout line",
				"upstream", s.owner.name,
				"error", err,
			)
			continue
		}
		if len(msg.ID) == 0 || string(bytes.TrimSpace(msg.ID)) == "null" {
			// Server notification; ignore cleanly.
			continue
		}
		var id int64
		if err := json.Unmarshal(msg.ID, &id); err != nil {
			continue
		}
		s.pendingMu.Lock()
		ch, ok := s.pending[id]
		if ok {
			delete(s.pending, id)
		}
		s.pendingMu.Unlock()
		if ok {
			ch <- msg
		}
	}

	if err := scanner.Err(); err != nil {
		s.markDead(fmt.Errorf("stdout read error: %w", err))
		return
	}
	s.markDead(io.EOF)
}

func (s *stdioSession) readStderrLoop() {
	scanner := bufio.NewScanner(s.proc.Stderr())
	scanner.Buffer(make([]byte, 0, 16*1024), 1<<20)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		clean := Redact(line, s.owner.secrets)
		s.stderrMu.Lock()
		if len(s.stderrTail) >= maxStderrTailLines {
			copy(s.stderrTail, s.stderrTail[1:])
			s.stderrTail[len(s.stderrTail)-1] = clean
		} else {
			s.stderrTail = append(s.stderrTail, clean)
		}
		s.stderrMu.Unlock()

		s.owner.logger.Warn("stdio upstream stderr",
			"upstream", s.owner.name,
			"line", clean,
		)
	}
}

func (s *stdioSession) stderrSnapshot() string {
	s.stderrMu.Lock()
	defer s.stderrMu.Unlock()
	return strings.Join(s.stderrTail, " | ")
}

func (s *stdioSession) markDead(err error) {
	s.deadOnce.Do(func() {
		s.pendingMu.Lock()
		if err == nil {
			err = io.EOF
		}
		s.exitErr = err
		for id, ch := range s.pending {
			delete(s.pending, id)
			close(ch)
		}
		s.pendingMu.Unlock()

		close(s.deadCh)

		s.owner.mu.Lock()
		if s.owner.active == s {
			s.owner.active = nil
		}
		s.owner.mu.Unlock()
	})
}

func (s *stdioSession) writeLine(payload []byte) error {
	payload = bytes.TrimSpace(payload)
	if bytes.ContainsAny(payload, "\r\n") {
		var compact bytes.Buffer
		if err := json.Compact(&compact, payload); err != nil {
			return err
		}
		payload = compact.Bytes()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.isDead() {
		return errors.New("stdio session is closed")
	}
	frame := make([]byte, len(payload)+1)
	copy(frame, payload)
	frame[len(payload)] = '\n'
	_, err := s.proc.Stdin().Write(frame)
	return err
}

func (s *stdioSession) writeNotification(method string, params any) error {
	msg := map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
	}
	if params != nil {
		msg["params"] = params
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return s.writeLine(raw)
}

func (s *stdioSession) call(
	reqCtx context.Context,
	callerCtx context.Context,
	method string,
	params any,
	notifyCancelOnAbort bool,
) (result json.RawMessage, sent bool, err error) {
	reqID := s.nextID.Add(1)
	ch := make(chan jsonRPCWireMessage, 1)

	s.pendingMu.Lock()
	if s.isDead() {
		exitErr := s.exitErr
		s.pendingMu.Unlock()
		return nil, false, fmt.Errorf("upstream %q process exited: %v", s.owner.name, exitErr)
	}
	s.pending[reqID] = ch
	s.pendingMu.Unlock()

	cleanupPending := func() {
		s.pendingMu.Lock()
		delete(s.pending, reqID)
		s.pendingMu.Unlock()
	}

	rawReq, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      reqID,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		cleanupPending()
		return nil, false, err
	}

	if err := s.writeLine(rawReq); err != nil {
		cleanupPending()
		s.markDead(err)
		return nil, false, fmt.Errorf("upstream %q write %s failed: %w", s.owner.name, method, err)
	}

	select {
	case msg, ok := <-ch:
		if !ok {
			tail := s.stderrSnapshot()
			if tail != "" {
				return nil, true, fmt.Errorf("upstream %q process exited during %s (stderr: %s)", s.owner.name, method, tail)
			}
			return nil, true, fmt.Errorf("upstream %q process exited during %s", s.owner.name, method)
		}
		if msg.Error != nil {
			return nil, true, mapUpstreamRPCError(s.owner.name, msg.Error)
		}
		return msg.Result, true, nil

	case <-reqCtx.Done():
		cleanupPending()
		if notifyCancelOnAbort && callerCtx.Err() != nil {
			_ = s.writeNotification("notifications/cancelled", map[string]any{
				"requestId": reqID,
				"reason":    "cancelled by downstream caller",
			})
		}
		return nil, true, fmt.Errorf("upstream %q %s: %w", s.owner.name, method, reqCtx.Err())
	}
}

func (s *stdioSession) shutdown(ctx context.Context) error {
	s.writeMu.Lock()
	_ = s.proc.Stdin().Close()
	s.writeMu.Unlock()

	graceTimer := time.NewTimer(defaultStdioKillGrace)
	defer graceTimer.Stop()

	select {
	case <-s.exitedCh:
		return nil
	case <-graceTimer.C:
		_ = s.proc.Kill()
	case <-ctx.Done():
		_ = s.proc.Kill()
	}

	select {
	case <-s.exitedCh:
	case <-ctx.Done():
	}
	return nil
}

type hostStdioProcess struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser
	stderr io.ReadCloser
}

func (p *hostStdioProcess) Stdin() io.WriteCloser { return p.stdin }
func (p *hostStdioProcess) Stdout() io.ReadCloser { return p.stdout }
func (p *hostStdioProcess) Stderr() io.ReadCloser { return p.stderr }
func (p *hostStdioProcess) Wait() error           { return p.cmd.Wait() }
func (p *hostStdioProcess) Kill() error {
	_ = p.stdin.Close()
	if p.cmd.Process != nil {
		return p.cmd.Process.Kill()
	}
	return nil
}

func newHostStdioDialer(command string, args []string, env map[string]string, workDir string) StdioProcessDialer {
	return func(_ context.Context) (StdioProcess, func(), error) {
		// Process lifetime outlives the initial dialer context; managed explicitly via shutdown().
		cmd := exec.Command(command, args...)
		cmd.WaitDelay = 2 * time.Second
		if workDir != "" {
			cmd.Dir = workDir
		}
		if len(env) > 0 {
			merged := append([]string(nil), os.Environ()...)
			keys := make([]string, 0, len(env))
			for k := range env {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				merged = append(merged, k+"="+env[k])
			}
			cmd.Env = merged
		}

		stdin, err := cmd.StdinPipe()
		if err != nil {
			return nil, nil, err
		}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			_ = stdin.Close()
			return nil, nil, err
		}
		stderr, err := cmd.StderrPipe()
		if err != nil {
			_ = stdin.Close()
			return nil, nil, err
		}
		if err := cmd.Start(); err != nil {
			_ = stdin.Close()
			return nil, nil, err
		}
		return &hostStdioProcess{
			cmd:    cmd,
			stdin:  stdin,
			stdout: stdout,
			stderr: stderr,
		}, nil, nil
	}
}

func newSandboxStdioDialer(
	provider sandbox.Provider,
	ie sandbox.InteractiveExecutor,
	spec sandbox.Spec,
	command string,
	args []string,
	env map[string]string,
	workDir string,
	acquireTimeout time.Duration,
) StdioProcessDialer {
	return func(ctx context.Context) (StdioProcess, func(), error) {
		acqCtx := ctx
		var cancel context.CancelFunc
		if acquireTimeout > 0 {
			acqCtx, cancel = context.WithTimeout(ctx, acquireTimeout)
			defer cancel()
		}
		lease, err := provider.Acquire(acqCtx, spec)
		if err != nil {
			return nil, nil, fmt.Errorf("acquire sandbox for stdio upstream: %w", err)
		}

		argv := make([]string, 0, 1+len(args))
		argv = append(argv, command)
		argv = append(argv, args...)

		procCtx, cancelProc := context.WithCancel(context.Background())
		interactive, err := ie.StartInteractive(procCtx, lease, sandbox.ExecRequest{
			Command: argv,
			WorkDir: workDir,
			Env:     env,
		})
		if err != nil {
			cancelProc()
			relCtx, relCancel := context.WithTimeout(context.Background(), 10*time.Second)
			_ = provider.Release(relCtx, lease)
			relCancel()
			return nil, nil, fmt.Errorf("start interactive stdio upstream in sandbox %s: %w", lease.ID, err)
		}

		var releaseOnce sync.Once
		cleanup := func() {
			releaseOnce.Do(func() {
				cancelProc()
				relCtx, relCancel := context.WithTimeout(context.Background(), 10*time.Second)
				_ = provider.Release(relCtx, lease)
				relCancel()
			})
		}
		return interactive, cleanup, nil
	}
}
