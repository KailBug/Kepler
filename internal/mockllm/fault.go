package mockllm

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	HeaderFault            = "X-Mock-Fault"
	HeaderDelay            = "X-Mock-Delay"
	HeaderRetryAfter       = "X-Mock-Retry-After"
	HeaderDropAfter        = "X-Mock-Drop-After"
	HeaderFaultStep        = "X-Mock-Fault-Step"
	HeaderFaultTimes       = "X-Mock-Fault-Times"
	HeaderFaultKey         = "X-Mock-Fault-Key"
	HeaderRate429          = "X-Mock-Rate-429"
	HeaderRate5xx          = "X-Mock-Rate-5xx"
	HeaderRateDrop         = "X-Mock-Rate-Drop"
	HeaderRateMalformed    = "X-Mock-Rate-Malformed"
	HeaderRateTruncateArgs = "X-Mock-Rate-Truncate-Args"

	FaultNone             = "none"
	Fault429              = "429"
	Fault5xx              = "5xx"
	Fault500              = "500"
	Fault502              = "502"
	Fault503              = "503"
	FaultDropStream       = "drop_stream"
	FaultMalformedJSON    = "malformed_json"
	FaultTruncateToolArgs = "truncate_tool_args"

	DefaultFaultSeed       int64 = 42
	DefaultRetryAfter            = "1"
	Default5xxStatus             = http.StatusServiceUnavailable
	DefaultDropAfterChunks       = 2
)

// StepFaultRule injects a deterministic fault on a specific 0-based turn step (or Step < 0 for any step).
// When Times > 0, the rule triggers at most Times occurrences per (key, rule index) so retries can succeed.
type StepFaultRule struct {
	Step            int           `yaml:"step" json:"step"` // 0-based turn step; < 0 matches any step
	Fault           string        `yaml:"fault" json:"fault"`
	Times           int           `yaml:"times" json:"times"` // 0 = unlimited
	Delay           time.Duration `yaml:"delay" json:"delay"`
	RetryAfter      string        `yaml:"retry_after" json:"retry_after"`
	Status5xx       int           `yaml:"status_5xx" json:"status_5xx"`
	DropAfterChunks int           `yaml:"drop_after_chunks" json:"drop_after_chunks"`
}

// FaultConfig defines global probabilistic and step-targeted fault injection rules.
type FaultConfig struct {
	Seed                 int64
	Delay                time.Duration
	DelayJitter          time.Duration
	Rate429              float64
	RetryAfter           string
	Rate5xx              float64
	Status5xx            int
	RateDropStream       float64
	DropAfterChunks      int
	RateMalformedJSON    float64
	RateTruncateToolArgs float64
	StepRules            []StepFaultRule
}

// FaultInjector wraps any Responder to inject deterministic or probabilistic LLM faults.
type FaultInjector struct {
	inner     Responder
	cfg       FaultConfig
	mu        sync.Mutex
	rng       *rand.Rand
	hitCounts map[string]int
}

func NewFaultInjector(inner Responder, cfg FaultConfig) *FaultInjector {
	if inner == nil {
		inner = EchoResponder{}
	}
	if cfg.Seed == 0 {
		cfg.Seed = DefaultFaultSeed
	}
	if cfg.RetryAfter == "" {
		cfg.RetryAfter = DefaultRetryAfter
	}
	if cfg.Status5xx < 500 || cfg.Status5xx > 599 {
		cfg.Status5xx = Default5xxStatus
	}
	if cfg.DropAfterChunks <= 0 {
		cfg.DropAfterChunks = DefaultDropAfterChunks
	}
	return &FaultInjector{
		inner:     inner,
		cfg:       cfg,
		rng:       rand.New(rand.NewPCG(uint64(cfg.Seed), 0x9e3779b97f4a7c15)),
		hitCounts: make(map[string]int),
	}
}

// Summaries forwards scenario metadata when wrapping a ScenarioEngine.
func (f *FaultInjector) Summaries() []ScenarioSummary {
	if p, ok := f.inner.(interface{ Summaries() []ScenarioSummary }); ok {
		return p.Summaries()
	}
	return nil
}

// ModelIDs forwards scenario model IDs when wrapping a ScenarioEngine.
func (f *FaultInjector) ModelIDs() []string {
	if p, ok := f.inner.(interface{ ModelIDs() []string }); ok {
		return p.ModelIDs()
	}
	return nil
}

// ResetCounters clears step/header trigger counts and reseeds the deterministic PRNG.
func (f *FaultInjector) ResetCounters() {
	f.mu.Lock()
	f.rng = rand.New(rand.NewPCG(uint64(f.cfg.Seed), 0x9e3779b97f4a7c15))
	f.hitCounts = make(map[string]int)
	f.mu.Unlock()
}

func (f *FaultInjector) nextFloat64() float64 {
	f.mu.Lock()
	v := f.rng.Float64()
	f.mu.Unlock()
	return v
}

func (f *FaultInjector) nextDuration(maxJitter time.Duration) time.Duration {
	if maxJitter <= 0 {
		return 0
	}
	f.mu.Lock()
	n := f.rng.Int64N(int64(maxJitter) + 1)
	f.mu.Unlock()
	return time.Duration(n)
}

func (f *FaultInjector) consumeBudget(counterKey string, maxTimes int) bool {
	if maxTimes <= 0 {
		return true
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.hitCounts[counterKey] >= maxTimes {
		return false
	}
	f.hitCounts[counterKey]++
	return true
}

func (f *FaultInjector) Respond(ctx context.Context, req ChatCompletionRequest, headers http.Header) (ResponsePlan, error) {
	eff, forcedFaults, bypass, err := f.resolveEffective(headers)
	if err != nil {
		return ResponsePlan{}, err
	}
	if bypass {
		return f.inner.Respond(ctx, req, headers)
	}

	stepIdx, _ := computeStepIndex(req.Messages, ScopeTurn)
	faultKey := "default"
	if headers != nil {
		if k := strings.TrimSpace(headers.Get(HeaderFaultKey)); k != "" {
			faultKey = k
		}
	}

	// Check header step filter & budget if X-Mock-Fault was supplied.
	activeForced := forcedFaults
	if len(activeForced) > 0 {
		if headers != nil {
			if rawStep := strings.TrimSpace(headers.Get(HeaderFaultStep)); rawStep != "" {
				targetStep, err := strconv.Atoi(rawStep)
				if err != nil {
					return ResponsePlan{}, &HTTPError{
						Status:  http.StatusBadRequest,
						Type:    "invalid_request_error",
						Code:    "invalid_fault_header",
						Message: fmt.Sprintf("invalid %s header %q", HeaderFaultStep, rawStep),
					}
				}
				if stepIdx != targetStep {
					activeForced = nil
				}
			}
			if len(activeForced) > 0 {
				if rawTimes := strings.TrimSpace(headers.Get(HeaderFaultTimes)); rawTimes != "" {
					maxTimes, err := strconv.Atoi(rawTimes)
					if err != nil || maxTimes < 0 {
						return ResponsePlan{}, &HTTPError{
							Status:  http.StatusBadRequest,
							Type:    "invalid_request_error",
							Code:    "invalid_fault_header",
							Message: fmt.Sprintf("invalid %s header %q", HeaderFaultTimes, rawTimes),
						}
					}
					counterKey := fmt.Sprintf("hdr:%s:step:%d:%s", faultKey, stepIdx, strings.Join(activeForced, ","))
					if !f.consumeBudget(counterKey, maxTimes) {
						activeForced = nil
					}
				}
			}
		}
	}

	// Apply matching configured StepRules when no header fault explicitly fired.
	ruleDelay := time.Duration(0)
	if len(activeForced) == 0 {
		for idx, rule := range eff.StepRules {
			if rule.Step >= 0 && rule.Step != stepIdx {
				continue
			}
			counterKey := fmt.Sprintf("rule:%s:%d:step:%d", faultKey, idx, stepIdx)
			if !f.consumeBudget(counterKey, rule.Times) {
				continue
			}
			if rule.Delay > 0 {
				ruleDelay += rule.Delay
			}
			if rule.RetryAfter != "" {
				eff.RetryAfter = rule.RetryAfter
			}
			if rule.Status5xx >= 500 && rule.Status5xx <= 599 {
				eff.Status5xx = rule.Status5xx
			}
			if rule.DropAfterChunks > 0 {
				eff.DropAfterChunks = rule.DropAfterChunks
			}
			if strings.TrimSpace(rule.Fault) != "" {
				activeForced = append(activeForced, splitFaultTokens(rule.Fault)...)
			}
			break
		}
	}

	// 1. Latency injection (fixed delay + rule delay + seeded jitter), respecting ctx cancellation.
	totalDelay := eff.Delay + ruleDelay + f.nextDuration(eff.DelayJitter)
	if totalDelay > 0 {
		timer := time.NewTimer(totalDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ResponsePlan{}, ctx.Err()
		case <-timer.C:
		}
	}

	// 2. Pre-response HTTP error faults (429 / 5xx).
	for _, token := range activeForced {
		switch token {
		case Fault429:
			return ResponsePlan{}, make429Error(eff.RetryAfter)
		case Fault5xx:
			return ResponsePlan{}, make5xxError(eff.Status5xx)
		case Fault500:
			return ResponsePlan{}, make5xxError(http.StatusInternalServerError)
		case Fault502:
			return ResponsePlan{}, make5xxError(http.StatusBadGateway)
		case Fault503:
			return ResponsePlan{}, make5xxError(http.StatusServiceUnavailable)
		}
	}
	if len(activeForced) == 0 {
		if eff.Rate429 > 0 && f.nextFloat64() < eff.Rate429 {
			return ResponsePlan{}, make429Error(eff.RetryAfter)
		}
		if eff.Rate5xx > 0 && f.nextFloat64() < eff.Rate5xx {
			return ResponsePlan{}, make5xxError(eff.Status5xx)
		}
	}

	// 3. Resolve underlying Responder plan.
	plan, err := f.inner.Respond(ctx, req, headers)
	if err != nil {
		return ResponsePlan{}, err
	}

	// 4. Wire-level faults (drop_stream / malformed_json / truncate_tool_args).
	dropStream := false
	malformedJSON := false
	truncateArgs := false
	forcedTruncate := false

	for _, token := range activeForced {
		switch token {
		case FaultDropStream:
			dropStream = true
		case FaultMalformedJSON:
			malformedJSON = true
		case FaultTruncateToolArgs:
			truncateArgs = true
			forcedTruncate = true
		}
	}
	if len(activeForced) == 0 {
		if eff.RateDropStream > 0 && f.nextFloat64() < eff.RateDropStream {
			dropStream = true
		}
		if eff.RateMalformedJSON > 0 && f.nextFloat64() < eff.RateMalformedJSON {
			malformedJSON = true
		}
		if eff.RateTruncateToolArgs > 0 && f.nextFloat64() < eff.RateTruncateToolArgs {
			truncateArgs = true
		}
	}

	if dropStream {
		if req.Stream {
			plan.DropAfterChunks = eff.DropAfterChunks
			plan.InjectedFault = FaultDropStream
		} else {
			return ResponsePlan{}, &HTTPError{
				Status:  http.StatusBadGateway,
				Type:    "server_error",
				Code:    "stream_disconnected",
				Message: "mock upstream connection dropped prematurely",
			}
		}
	}
	if malformedJSON {
		plan.MalformedJSON = true
		plan.InjectedFault = FaultMalformedJSON
	}
	if truncateArgs {
		if len(plan.ToolCalls) == 0 && forcedTruncate {
			plan.ToolCalls = []ToolCall{{
				ID:   "call_truncated_mock",
				Type: "function",
				Function: FunctionCall{
					Name:      "mock_tool",
					Arguments: `{"truncated":true,"value":"incomplete"}`,
				},
			}}
		}
		for i := range plan.ToolCalls {
			plan.ToolCalls[i].Function.Arguments = truncateJSON(plan.ToolCalls[i].Function.Arguments)
		}
		if len(plan.ToolCalls) > 0 && plan.InjectedFault == "" {
			plan.InjectedFault = FaultTruncateToolArgs
		}
	}
	return plan, nil
}

func (f *FaultInjector) resolveEffective(headers http.Header) (FaultConfig, []string, bool, error) {
	eff := f.cfg
	if headers == nil {
		return eff, nil, false, nil
	}

	var forced []string
	if raw := strings.TrimSpace(headers.Get(HeaderFault)); raw != "" {
		tokens := splitFaultTokens(raw)
		for _, tok := range tokens {
			if tok == FaultNone {
				return eff, nil, true, nil
			}
			switch tok {
			case Fault429, Fault5xx, Fault500, Fault502, Fault503,
				FaultDropStream, FaultMalformedJSON, FaultTruncateToolArgs:
				forced = append(forced, tok)
			default:
				return eff, nil, false, &HTTPError{
					Status:  http.StatusBadRequest,
					Type:    "invalid_request_error",
					Code:    "invalid_fault_header",
					Message: fmt.Sprintf("unknown fault type %q in %s", tok, HeaderFault),
				}
			}
		}
	}

	if raw := strings.TrimSpace(headers.Get(HeaderDelay)); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			return eff, nil, false, &HTTPError{
				Status:  http.StatusBadRequest,
				Type:    "invalid_request_error",
				Code:    "invalid_fault_header",
				Message: fmt.Sprintf("invalid %s header %q", HeaderDelay, raw),
			}
		}
		eff.Delay = d
	}
	if raw := strings.TrimSpace(headers.Get(HeaderRetryAfter)); raw != "" {
		eff.RetryAfter = raw
	}
	if raw := strings.TrimSpace(headers.Get(HeaderDropAfter)); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			return eff, nil, false, &HTTPError{
				Status:  http.StatusBadRequest,
				Type:    "invalid_request_error",
				Code:    "invalid_fault_header",
				Message: fmt.Sprintf("invalid %s header %q", HeaderDropAfter, raw),
			}
		}
		eff.DropAfterChunks = n
	}
	if v, ok, err := parseRateHeader(headers, HeaderRate429); err != nil {
		return eff, nil, false, err
	} else if ok {
		eff.Rate429 = v
	}
	if v, ok, err := parseRateHeader(headers, HeaderRate5xx); err != nil {
		return eff, nil, false, err
	} else if ok {
		eff.Rate5xx = v
	}
	if v, ok, err := parseRateHeader(headers, HeaderRateDrop); err != nil {
		return eff, nil, false, err
	} else if ok {
		eff.RateDropStream = v
	}
	if v, ok, err := parseRateHeader(headers, HeaderRateMalformed); err != nil {
		return eff, nil, false, err
	} else if ok {
		eff.RateMalformedJSON = v
	}
	if v, ok, err := parseRateHeader(headers, HeaderRateTruncateArgs); err != nil {
		return eff, nil, false, err
	} else if ok {
		eff.RateTruncateToolArgs = v
	}

	return eff, forced, false, nil
}

func parseRateHeader(headers http.Header, name string) (float64, bool, error) {
	raw := strings.TrimSpace(headers.Get(name))
	if raw == "" {
		return 0, false, nil
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || v < 0 || v > 1 {
		return 0, false, &HTTPError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "invalid_fault_header",
			Message: fmt.Sprintf("invalid probability %q in %s (expected 0.0..1.0)", raw, name),
		}
	}
	return v, true, nil
}

func splitFaultTokens(raw string) []string {
	var out []string
	for _, p := range strings.Split(raw, ",") {
		if tok := strings.ToLower(strings.TrimSpace(p)); tok != "" {
			out = append(out, tok)
		}
	}
	return out
}

func make429Error(retryAfter string) *HTTPError {
	if retryAfter == "" {
		retryAfter = DefaultRetryAfter
	}
	return &HTTPError{
		Status:  http.StatusTooManyRequests,
		Type:    "rate_limit_error",
		Code:    "rate_limit_exceeded",
		Message: "mock LLM rate limit exceeded (429)",
		Headers: map[string]string{"Retry-After": retryAfter},
	}
}

func make5xxError(status int) *HTTPError {
	if status < 500 || status > 599 {
		status = Default5xxStatus
	}
	return &HTTPError{
		Status:  status,
		Type:    "server_error",
		Code:    "upstream_error",
		Message: fmt.Sprintf("mock LLM injected %d error", status),
	}
}

// truncateJSON cuts a JSON argument string mid-payload so it is guaranteed syntactically invalid JSON.
func truncateJSON(s string) string {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) <= 2 {
		return `{"broken":`
	}
	cut := len(trimmed) / 2
	if cut < 1 {
		cut = 1
	}
	truncated := trimmed[:cut]
	if json.Valid([]byte(truncated)) {
		return truncated + `,"broken":`
	}
	return truncated
}
