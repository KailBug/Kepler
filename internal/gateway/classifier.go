package gateway

import (
	"encoding/json"
	"strings"

	"github.com/KailBug/Kepler/internal/controlplane"
)

const (
	ClassReadOnly         = "read_only"
	ClassLocalCompute     = "local_compute"
	ClassExternalWrite    = "external_write"
	ClassDestructiveWrite = "destructive_write"
)

// SideEffectClassification summarizes the risk/mutability classification and governance
// disposition of a specific tool invocation.
type SideEffectClassification struct {
	Classification string // "read_only" | "local_compute" | "external_write" | "destructive_write"
	RiskLevel      string // "low" | "medium" | "high"
	Target         string // bound service/domain or upstream name
	HTTPMethod     string // normalized uppercase HTTP method if applicable
	ShouldStage    bool   // true when the call should be intercepted into the staged ledger
	Deny           bool   // true when an HTTP/domain or side-effect rule explicitly denies the call
	Reason         string
}

// ClassifyToolCall inspects MCP tool annotations (readOnlyHint / destructiveHint / openWorldHint),
// HTTP method/domain semantics (for http_proxy), and the active governance policy to decide
// between frictionless Read-Only Passthrough vs. conservative External Write Interception.
func ClassifyToolCall(
	toolName string,
	meta ToolMetadata,
	args json.RawMessage,
	principal controlplane.Principal,
	policy controlplane.PolicyEngine,
	proxyTargetDomains map[string]string,
) SideEffectClassification {
	out := classifyMutability(toolName, meta, args, proxyTargetDomains)

	// Inspect policy (explicit rules vs default_effect) and SideEffectPolicy.
	var (
		sePolicy         controlplane.SideEffectPolicy
		explicitDecision controlplane.ToolDecision
		hasExplicitRule  bool
	)
	if sp, ok := policy.(controlplane.SideEffectPolicyProvider); ok && sp != nil {
		sePolicy = sp.ConfiguredSideEffectPolicy()
	}
	if ep, ok := policy.(controlplane.ExplicitPolicyEngine); ok && ep != nil {
		explicitDecision, hasExplicitRule = ep.EvaluateExplicit(principal, toolName)
	} else if policy != nil {
		dec := evaluatePolicyEngine(policy, principal, toolName)
		if dec.Effect == controlplane.EffectStage || dec.Effect == controlplane.EffectDeny {
			explicitDecision = dec
			hasExplicitRule = true
		}
	}

	// 1. Explicit tool/RBAC "deny" is always handled first by Gateway's policy gate,
	// and explicit "stage" always stages regardless of side_effects.mode.
	if hasExplicitRule && explicitDecision.Effect == controlplane.EffectDeny {
		out.Deny = true
		out.Reason = explicitDecision.Reason
		return out
	}
	if hasExplicitRule && explicitDecision.Effect == controlplane.EffectStage {
		// Even when a tool has effect: stage, read-only queries on http_proxy can pass through
		// if read_only_passthrough is enabled and an HTTP rule explicitly allows them.
		if out.HTTPMethod != "" {
			if httpDec, risk, matched := sePolicy.EvaluateHTTP(out.HTTPMethod, out.Target); matched {
				if risk != "" {
					out.RiskLevel = risk
				}
				return applySideEffectDecision(out, httpDec)
			}
		}
		out.ShouldStage = true
		out.Reason = firstNonEmpty(explicitDecision.Reason, "staged by governance policy")
		return out
	}

	mode := sePolicy.EffectiveMode()
	if mode == controlplane.SideEffectModeOff {
		// In off mode, only explicit http_rules (if configured) or explicit effect: stage apply.
		if out.HTTPMethod != "" && len(sePolicy.HTTPRules) > 0 {
			if httpDec, risk, matched := sePolicy.EvaluateHTTP(out.HTTPMethod, out.Target); matched {
				if risk != "" {
					out.RiskLevel = risk
				}
				return applySideEffectDecision(out, httpDec)
			}
		}
		return out
	}

	// 2. Evaluate HTTP method/domain rules for HTTP-based external calls (e.g. http_proxy).
	if out.HTTPMethod != "" {
		if httpDec, risk, matched := sePolicy.EvaluateHTTP(out.HTTPMethod, out.Target); matched {
			if risk != "" {
				out.RiskLevel = risk
			}
			return applySideEffectDecision(out, httpDec)
		}
	}

	// 3. Read-Only Passthrough: read-only external queries pass through with zero staging friction.
	if out.Classification == ClassReadOnly && sePolicy.EffectiveReadOnlyPassthrough() {
		out.ShouldStage = false
		return out
	}

	// 4. Local sandboxed compute (openWorldHint=false, non-destructive) is not an external side effect.
	if out.Classification == ClassLocalCompute {
		out.ShouldStage = false
		return out
	}

	// 5. External write / destructive write:
	// In "auto" mode, an explicit RBAC/tool "allow" override (e.g. pre-authorized SRE agent) bypasses staging
	// for non-HTTP tools; in "enforce" mode, all unmatched external writes follow default_write_effect (default "stage").
	if mode == controlplane.SideEffectModeAuto && hasExplicitRule && explicitDecision.Effect == controlplane.EffectAllow {
		if out.HTTPMethod == "" {
			out.ShouldStage = false
			return out
		}
	}

	defaultDec := controlplane.ToolDecision{
		Effect: sePolicy.EffectiveDefaultWriteEffect(),
		Reason: defaultStagingReason(out),
	}
	return applySideEffectDecision(out, defaultDec)
}

func applySideEffectDecision(c SideEffectClassification, dec controlplane.ToolDecision) SideEffectClassification {
	switch dec.Effect {
	case controlplane.EffectDeny:
		c.Deny = true
		c.ShouldStage = false
		c.Reason = firstNonEmpty(dec.Reason, "blocked by side-effect policy")
	case controlplane.EffectStage:
		c.ShouldStage = true
		c.Reason = firstNonEmpty(dec.Reason, defaultStagingReason(c))
	default:
		c.ShouldStage = false
		if dec.Reason != "" {
			c.Reason = dec.Reason
		}
	}
	return c
}

func classifyMutability(toolName string, meta ToolMetadata, args json.RawMessage, proxyTargetDomains map[string]string) SideEffectClassification {
	out := SideEffectClassification{
		Classification: ClassExternalWrite,
		RiskLevel:      controlplane.RiskMedium,
	}

	// Determine logical target (upstream name or http_proxy target/domain).
	if upstream, _, ok := controlplane.SplitNamespacedTool(toolName); ok {
		out.Target = upstream
	}

	// Special handling for credential-isolated http_proxy: inspect method & bound target domain.
	if toolName == "http_proxy" {
		var httpArgs struct {
			Target string `json:"target"`
			Method string `json:"method"`
		}
		if err := json.Unmarshal(args, &httpArgs); err == nil {
			out.HTTPMethod = strings.ToUpper(strings.TrimSpace(httpArgs.Method))
			target := strings.TrimSpace(httpArgs.Target)
			if domain, ok := proxyTargetDomains[target]; ok && domain != "" {
				out.Target = domain
			} else if target != "" {
				out.Target = target
			}
		}
		switch out.HTTPMethod {
		case "GET", "HEAD", "OPTIONS":
			out.Classification = ClassReadOnly
			out.RiskLevel = controlplane.RiskLow
			return out
		case "DELETE":
			out.Classification = ClassDestructiveWrite
			out.RiskLevel = controlplane.RiskHigh
			return out
		default:
			// POST / PUT / PATCH / unknown method -> conservative external write.
			out.Classification = ClassExternalWrite
			out.RiskLevel = controlplane.RiskMedium
			return out
		}
	}

	// Inspect MCP ToolAnnotations (readOnlyHint / destructiveHint / openWorldHint).
	if ann := meta.Annotations; ann != nil {
		if ann.DestructiveHint != nil && *ann.DestructiveHint {
			out.Classification = ClassDestructiveWrite
			out.RiskLevel = controlplane.RiskHigh
			return out
		}
		if ann.ReadOnlyHint != nil && *ann.ReadOnlyHint {
			out.Classification = ClassReadOnly
			out.RiskLevel = controlplane.RiskLow
			return out
		}
		if ann.OpenWorldHint != nil && !*ann.OpenWorldHint {
			out.Classification = ClassLocalCompute
			out.RiskLevel = controlplane.RiskLow
			return out
		}
	}

	// Conservative default: if the tool has RequireApproval or lacks an explicit readOnlyHint=true,
	// treat it as an external write so unannotated external tools cannot slip past staging.
	if meta.RequireApproval {
		out.Classification = ClassDestructiveWrite
		out.RiskLevel = controlplane.RiskHigh
	}
	return out
}

func defaultStagingReason(c SideEffectClassification) string {
	if c.HTTPMethod != "" {
		if c.Target != "" {
			return "external HTTP " + c.HTTPMethod + " to " + c.Target + " staged for review"
		}
		return "external HTTP " + c.HTTPMethod + " staged for review"
	}
	if c.Classification == ClassDestructiveWrite {
		return "destructive external tool call staged for review"
	}
	return "external write tool call staged for review"
}
