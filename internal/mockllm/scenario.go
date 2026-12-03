package mockllm

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	// HeaderScenario selects a registered mock scenario by name on /v1/chat/completions.
	HeaderScenario = "X-Mock-Scenario"

	ScopeTurn    = "turn"
	ScopeSession = "session"

	OnExhaustedRepeatLast = "repeat_last"
	OnExhaustedEcho       = "echo"
	OnExhaustedError      = "error"
)

// ToolArgs accepts either a raw JSON string or a structured YAML/JSON map/array,
// normalizing structured values into compact JSON strings for OpenAI tool_calls[].function.arguments.
type ToolArgs string

func (a *ToolArgs) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind == yaml.ScalarNode {
		var s string
		if err := value.Decode(&s); err != nil {
			return err
		}
		*a = ToolArgs(s)
		return nil
	}
	var generic any
	if err := value.Decode(&generic); err != nil {
		return err
	}
	raw, err := json.Marshal(generic)
	if err != nil {
		return fmt.Errorf("marshal structured tool arguments: %w", err)
	}
	*a = ToolArgs(raw)
	return nil
}

// ScenarioToolCall defines one scripted tool call emitted by a ScenarioStep.
type ScenarioToolCall struct {
	ID        string   `yaml:"id" json:"id"`
	Type      string   `yaml:"type" json:"type"`
	Name      string   `yaml:"name" json:"name"`
	Arguments ToolArgs `yaml:"arguments" json:"arguments"`
}

// ScenarioStep defines one deterministic assistant response in a Scenario.
type ScenarioStep struct {
	Content      string             `yaml:"content" json:"content"`
	ToolCalls    []ScenarioToolCall `yaml:"tool_calls" json:"tool_calls"`
	FinishReason string             `yaml:"finish_reason" json:"finish_reason"`
	ChunkSize    int                `yaml:"chunk_size" json:"chunk_size"`
	ChunkDelay   string             `yaml:"chunk_delay" json:"chunk_delay"`
}

// Scenario describes a stateless, replayable multi-step/multi-turn mock LLM script.
type Scenario struct {
	Name        string         `yaml:"name" json:"name"`
	Description string         `yaml:"description" json:"description"`
	Model       string         `yaml:"model" json:"model"`
	Scope       string         `yaml:"scope" json:"scope"`               // "turn" (default) | "session"
	OnExhausted string         `yaml:"on_exhausted" json:"on_exhausted"` // "repeat_last" (default) | "echo" | "error"
	ChunkSize   int            `yaml:"chunk_size" json:"chunk_size"`
	ChunkDelay  string         `yaml:"chunk_delay" json:"chunk_delay"`
	Steps       []ScenarioStep `yaml:"steps" json:"steps"`
}

// ScenarioSummary is exposed on GET /v1/scenarios for debugging and test introspection.
type ScenarioSummary struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Model       string `json:"model,omitempty"`
	Scope       string `json:"scope"`
	Steps       int    `json:"steps"`
}

type scenarioBundle struct {
	Scenarios []Scenario `yaml:"scenarios" json:"scenarios"`
}

// ParseScenarios parses YAML or JSON containing either a single Scenario or a {scenarios: [...]} bundle.
func ParseScenarios(data []byte) ([]Scenario, error) {
	var bundle scenarioBundle
	if err := yaml.Unmarshal(data, &bundle); err != nil {
		return nil, fmt.Errorf("parse scenario yaml/json: %w", err)
	}
	if len(bundle.Scenarios) > 0 {
		for i := range bundle.Scenarios {
			if err := validateAndNormalizeScenario(&bundle.Scenarios[i]); err != nil {
				return nil, fmt.Errorf("scenario[%d]: %w", i, err)
			}
		}
		return bundle.Scenarios, nil
	}

	var single Scenario
	if err := yaml.Unmarshal(data, &single); err != nil {
		return nil, fmt.Errorf("parse single scenario: %w", err)
	}
	if err := validateAndNormalizeScenario(&single); err != nil {
		return nil, err
	}
	return []Scenario{single}, nil
}

func validateAndNormalizeScenario(sc *Scenario) error {
	sc.Name = strings.TrimSpace(sc.Name)
	if sc.Name == "" {
		return fmt.Errorf("scenario name is required")
	}
	if len(sc.Steps) == 0 {
		return fmt.Errorf("scenario %q must contain at least one step", sc.Name)
	}
	sc.Scope = strings.ToLower(strings.TrimSpace(sc.Scope))
	if sc.Scope == "" {
		sc.Scope = ScopeTurn
	}
	if sc.Scope != ScopeTurn && sc.Scope != ScopeSession {
		return fmt.Errorf("scenario %q has invalid scope %q (expected %q or %q)", sc.Name, sc.Scope, ScopeTurn, ScopeSession)
	}
	sc.OnExhausted = strings.ToLower(strings.TrimSpace(sc.OnExhausted))
	if sc.OnExhausted == "" {
		sc.OnExhausted = OnExhaustedRepeatLast
	}
	switch sc.OnExhausted {
	case OnExhaustedRepeatLast, OnExhaustedEcho, OnExhaustedError:
	default:
		return fmt.Errorf("scenario %q has invalid on_exhausted %q", sc.Name, sc.OnExhausted)
	}
	if sc.ChunkDelay != "" {
		if _, err := time.ParseDuration(sc.ChunkDelay); err != nil {
			return fmt.Errorf("scenario %q invalid chunk_delay %q: %w", sc.Name, sc.ChunkDelay, err)
		}
	}
	for i := range sc.Steps {
		step := &sc.Steps[i]
		if step.ChunkDelay != "" {
			if _, err := time.ParseDuration(step.ChunkDelay); err != nil {
				return fmt.Errorf("scenario %q step[%d] invalid chunk_delay %q: %w", sc.Name, i, step.ChunkDelay, err)
			}
		}
		for j := range step.ToolCalls {
			tc := &step.ToolCalls[j]
			if strings.TrimSpace(tc.Name) == "" {
				return fmt.Errorf("scenario %q step[%d] tool_calls[%d] name is required", sc.Name, i, j)
			}
			if tc.Type == "" {
				tc.Type = "function"
			}
			if strings.TrimSpace(string(tc.Arguments)) == "" {
				tc.Arguments = "{}"
			}
		}
	}
	return nil
}

// LoadScenarioFile loads one or more scenarios from a single YAML/JSON file.
func LoadScenarioFile(path string) ([]Scenario, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read scenario file %q: %w", path, err)
	}
	scenarios, err := ParseScenarios(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return scenarios, nil
}

// LoadScenariosFromPath loads scenarios from either a single file or all .yaml/.yml/.json files in a directory.
func LoadScenariosFromPath(path string) ([]Scenario, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat scenarios path %q: %w", path, err)
	}
	if !info.IsDir() {
		return LoadScenarioFile(path)
	}

	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, fmt.Errorf("read scenarios dir %q: %w", path, err)
	}
	var files []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		ext := strings.ToLower(filepath.Ext(e.Name()))
		if ext == ".yaml" || ext == ".yml" || ext == ".json" {
			files = append(files, filepath.Join(path, e.Name()))
		}
	}
	sort.Strings(files)

	var all []Scenario
	for _, f := range files {
		loaded, err := LoadScenarioFile(f)
		if err != nil {
			return nil, err
		}
		all = append(all, loaded...)
	}
	return all, nil
}

// ScenarioEngine resolves OpenAI requests against registered stateless Scenarios.
// Step advancement is derived strictly from req.Messages so concurrent sessions never collide
// and crashed workers can replay any step deterministically.
type ScenarioEngine struct {
	byName          map[string]Scenario
	byModel         map[string]Scenario
	ordered         []Scenario
	defaultScenario string
	fallback        Responder
}

// ScenarioEngineOptions configures a ScenarioEngine.
type ScenarioEngineOptions struct {
	Scenarios       []Scenario
	DefaultScenario string
	Fallback        Responder
}

func NewScenarioEngine(opts ScenarioEngineOptions) (*ScenarioEngine, error) {
	fallback := opts.Fallback
	if fallback == nil {
		fallback = EchoResponder{}
	}
	eng := &ScenarioEngine{
		byName:          make(map[string]Scenario, len(opts.Scenarios)),
		byModel:         make(map[string]Scenario, len(opts.Scenarios)),
		defaultScenario: strings.TrimSpace(opts.DefaultScenario),
		fallback:        fallback,
	}
	for _, sc := range opts.Scenarios {
		cp := sc
		if err := validateAndNormalizeScenario(&cp); err != nil {
			return nil, err
		}
		if _, exists := eng.byName[cp.Name]; exists {
			return nil, fmt.Errorf("duplicate scenario name %q", cp.Name)
		}
		eng.byName[cp.Name] = cp
		if cp.Model != "" {
			if _, exists := eng.byModel[cp.Model]; exists {
				return nil, fmt.Errorf("duplicate scenario model binding %q", cp.Model)
			}
			eng.byModel[cp.Model] = cp
		}
		eng.ordered = append(eng.ordered, cp)
	}
	if eng.defaultScenario != "" {
		if _, ok := eng.byName[eng.defaultScenario]; !ok {
			return nil, fmt.Errorf("default scenario %q not found", eng.defaultScenario)
		}
	}
	return eng, nil
}

// Summaries returns metadata for all registered scenarios in load order.
func (e *ScenarioEngine) Summaries() []ScenarioSummary {
	out := make([]ScenarioSummary, len(e.ordered))
	for i, sc := range e.ordered {
		out[i] = ScenarioSummary{
			Name:        sc.Name,
			Description: sc.Description,
			Model:       sc.Model,
			Scope:       sc.Scope,
			Steps:       len(sc.Steps),
		}
	}
	return out
}

// ModelIDs returns scenario-bound model identifiers suitable for advertising on /v1/models.
func (e *ScenarioEngine) ModelIDs() []string {
	var out []string
	for _, sc := range e.ordered {
		if sc.Model != "" {
			out = append(out, sc.Model)
		} else {
			out = append(out, "scenario:"+sc.Name)
		}
	}
	return out
}

// Respond selects a scenario (by X-Mock-Scenario header, model name, or defaultScenario)
// and resolves the deterministic step derived purely from req.Messages.
func (e *ScenarioEngine) Respond(ctx context.Context, req ChatCompletionRequest, headers http.Header) (ResponsePlan, error) {
	sc, ok, err := e.selectScenario(req, headers)
	if err != nil {
		return ResponsePlan{}, err
	}
	if !ok {
		return e.fallback.Respond(ctx, req, headers)
	}

	stepIdx, scopeMessages := computeStepIndex(req.Messages, sc.Scope)
	if stepIdx >= len(sc.Steps) {
		switch sc.OnExhausted {
		case OnExhaustedEcho:
			return e.fallback.Respond(ctx, req, headers)
		case OnExhaustedError:
			return ResponsePlan{}, &HTTPError{
				Status:  http.StatusBadRequest,
				Type:    "invalid_request_error",
				Code:    "scenario_exhausted",
				Message: fmt.Sprintf("scenario %q exhausted at step %d (total %d steps)", sc.Name, stepIdx, len(sc.Steps)),
			}
		default: // OnExhaustedRepeatLast
			stepIdx = len(sc.Steps) - 1
		}
	}

	step := sc.Steps[stepIdx]
	vars := buildTemplateVars(req, scopeMessages, stepIdx)

	toolCalls := make([]ToolCall, len(step.ToolCalls))
	for i, tc := range step.ToolCalls {
		id := tc.ID
		if id == "" {
			// Deterministic replayable call ID derived from scenario name, step index, and call index.
			id = fmt.Sprintf("call_%s_s%d_%d", sanitizeID(sc.Name), stepIdx, i)
		}
		toolCalls[i] = ToolCall{
			ID:   id,
			Type: tc.Type,
			Function: FunctionCall{
				Name:      tc.Name,
				Arguments: renderTemplate(string(tc.Arguments), vars),
			},
		}
	}

	chunkSize := step.ChunkSize
	if chunkSize <= 0 {
		chunkSize = sc.ChunkSize
	}
	var chunkDelay time.Duration
	if step.ChunkDelay != "" {
		chunkDelay, _ = time.ParseDuration(step.ChunkDelay)
	} else if sc.ChunkDelay != "" {
		chunkDelay, _ = time.ParseDuration(sc.ChunkDelay)
	}

	return ResponsePlan{
		Model:        req.Model,
		Content:      renderTemplate(step.Content, vars),
		ToolCalls:    toolCalls,
		FinishReason: step.FinishReason,
		ChunkSize:    chunkSize,
		ChunkDelay:   chunkDelay,
	}, nil
}

func (e *ScenarioEngine) selectScenario(req ChatCompletionRequest, headers http.Header) (Scenario, bool, error) {
	if headers != nil {
		if name := strings.TrimSpace(headers.Get(HeaderScenario)); name != "" {
			sc, ok := e.byName[name]
			if !ok {
				return Scenario{}, false, &HTTPError{
					Status:  http.StatusBadRequest,
					Type:    "invalid_request_error",
					Code:    "scenario_not_found",
					Message: fmt.Sprintf("mock scenario %q not found", name),
				}
			}
			return sc, true, nil
		}
	}

	model := strings.TrimSpace(req.Model)
	if sc, ok := e.byModel[model]; ok {
		return sc, true, nil
	}
	if sc, ok := e.byName[model]; ok {
		return sc, true, nil
	}
	if strings.HasPrefix(model, "scenario:") {
		name := strings.TrimPrefix(model, "scenario:")
		if sc, ok := e.byName[name]; ok {
			return sc, true, nil
		}
		return Scenario{}, false, &HTTPError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "scenario_not_found",
			Message: fmt.Sprintf("mock scenario %q not found", name),
		}
	}

	if e.defaultScenario != "" {
		return e.byName[e.defaultScenario], true, nil
	}
	return Scenario{}, false, nil
}

// computeStepIndex derives the 0-based step index purely from req.Messages:
// - ScopeTurn: counts assistant messages strictly after the latest user message.
// - ScopeSession: counts all assistant messages across the entire message list.
func computeStepIndex(messages []Message, scope string) (int, []Message) {
	slice := messages
	if scope == ScopeTurn {
		lastUser := -1
		for i := len(messages) - 1; i >= 0; i-- {
			if messages[i].Role == "user" {
				lastUser = i
				break
			}
		}
		if lastUser >= 0 {
			slice = messages[lastUser:]
		}
	}
	assistants := 0
	for _, m := range slice {
		if m.Role == "assistant" {
			assistants++
		}
	}
	return assistants, slice
}

type templateVars struct {
	lastUser  string
	lastTool  string
	tools     []string
	stepIndex int
	model     string
}

func buildTemplateVars(req ChatCompletionRequest, scopeMessages []Message, stepIdx int) templateVars {
	v := templateVars{
		stepIndex: stepIdx,
		model:     req.Model,
	}
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if req.Messages[i].Role == "user" {
			v.lastUser = req.Messages[i].ContentText()
			break
		}
	}
	for _, m := range scopeMessages {
		if m.Role == "tool" {
			txt := m.ContentText()
			v.tools = append(v.tools, txt)
			v.lastTool = txt
		}
	}
	return v
}

func renderTemplate(input string, vars templateVars) string {
	if !strings.Contains(input, "{{") {
		return input
	}
	out := strings.ReplaceAll(input, "{{last_user}}", vars.lastUser)
	out = strings.ReplaceAll(out, "{{last_tool}}", vars.lastTool)
	out = strings.ReplaceAll(out, "{{step}}", strconv.Itoa(vars.stepIndex))
	out = strings.ReplaceAll(out, "{{model}}", vars.model)
	for i, t := range vars.tools {
		out = strings.ReplaceAll(out, fmt.Sprintf("{{tool[%d]}}", i), t)
	}
	return out
}

func sanitizeID(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "sc"
	}
	return b.String()
}
