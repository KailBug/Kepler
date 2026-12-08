package controlplane

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseAndEvaluatePolicy(t *testing.T) {
	yamlText := `
default_effect: allow
tools:
  python_exec:
    effect: allow
  http_proxy:
    effect: require_approval
    reason: "external credential proxy requires manual approval"
  shell_exec:
    effect: deny
    reason: "direct host shell execution is forbidden in production"
`
	dir := t.TempDir()
	path := filepath.Join(dir, "policy.yaml")
	if err := os.WriteFile(path, []byte(yamlText), 0o644); err != nil {
		t.Fatalf("write policy file: %v", err)
	}

	p, err := LoadPolicyFile(path)
	if err != nil {
		t.Fatalf("LoadPolicyFile: %v", err)
	}

	if d := p.EvaluateTool("python_exec"); d.Effect != EffectAllow {
		t.Fatalf("python_exec = %+v, want allow", d)
	}
	if d := p.EvaluateTool("http_proxy"); d.Effect != EffectRequireApproval || d.Reason == "" {
		t.Fatalf("http_proxy = %+v, want require_approval with reason", d)
	}
	if d := p.EvaluateTool("shell_exec"); d.Effect != EffectDeny || d.Reason == "" {
		t.Fatalf("shell_exec = %+v, want deny with reason", d)
	}
	if d := p.EvaluateTool("unknown_tool"); d.Effect != EffectAllow {
		t.Fatalf("unknown_tool = %+v, want default allow", d)
	}

	if _, err := ParsePolicy([]byte(`tools: { bad: { effect: explode } }`)); err == nil {
		t.Fatal("expected error for invalid effect")
	}
}
