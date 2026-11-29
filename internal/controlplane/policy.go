package controlplane

import (
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

const (
	EffectAllow           = "allow"
	EffectRequireApproval = "require_approval"
	EffectDeny            = "deny"
)

// ToolDecision is the outcome of evaluating a tool against the governance policy.
type ToolDecision struct {
	Effect string `json:"effect"`
	Reason string `json:"reason,omitempty"`
}

// PolicyEngine decouples MCP Gateway from concrete policy backends (static YAML, OPA, RBAC).
type PolicyEngine interface {
	EvaluateTool(toolName string) ToolDecision
}

// ToolRule declares governance behavior for a single MCP tool.
type ToolRule struct {
	Effect string `yaml:"effect" json:"effect"`
	Reason string `yaml:"reason,omitempty" json:"reason,omitempty"`
}

// StaticPolicy represents a declarative YAML/JSON policy file.
type StaticPolicy struct {
	DefaultEffect string              `yaml:"default_effect,omitempty" json:"defaultEffect,omitempty"`
	Tools         map[string]ToolRule `yaml:"tools,omitempty" json:"tools,omitempty"`
}

// LoadPolicyFile loads and validates a YAML or JSON policy file from disk.
func LoadPolicyFile(path string) (*StaticPolicy, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read policy file %q: %w", path, err)
	}
	return ParsePolicy(raw)
}

// ParsePolicy parses YAML (which is a superset of JSON) into a validated StaticPolicy.
func ParsePolicy(raw []byte) (*StaticPolicy, error) {
	var p StaticPolicy
	if err := yaml.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("parse policy: %w", err)
	}
	if p.DefaultEffect == "" {
		p.DefaultEffect = EffectAllow
	}
	if err := validateEffect(p.DefaultEffect); err != nil {
		return nil, fmt.Errorf("default_effect: %w", err)
	}
	for name, rule := range p.Tools {
		if strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("policy tool name cannot be empty")
		}
		if rule.Effect == "" {
			rule.Effect = p.DefaultEffect
		}
		if err := validateEffect(rule.Effect); err != nil {
			return nil, fmt.Errorf("tool %q: %w", name, err)
		}
		p.Tools[name] = rule
	}
	return &p, nil
}

func (p *StaticPolicy) EvaluateTool(toolName string) ToolDecision {
	if p == nil {
		return ToolDecision{Effect: EffectAllow}
	}
	if rule, ok := p.Tools[toolName]; ok {
		return ToolDecision{Effect: rule.Effect, Reason: rule.Reason}
	}
	if p.DefaultEffect != "" {
		return ToolDecision{Effect: p.DefaultEffect}
	}
	return ToolDecision{Effect: EffectAllow}
}

func validateEffect(effect string) error {
	switch effect {
	case EffectAllow, EffectRequireApproval, EffectDeny:
		return nil
	default:
		return fmt.Errorf("unsupported policy effect %q (expected allow, require_approval, or deny)", effect)
	}
}
