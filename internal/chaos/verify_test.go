package chaos

import (
	"bytes"
	"strings"
	"testing"
)

func healthyRunResult(withDB bool) *RunResult {
	sessions := []SessionOutcome{
		{
			SessionID:           "s-1",
			Tag:                 "chaos-sess-001",
			Status:              "idle",
			TerminalStatus:      "completed",
			LastSeq:             7,
			LeaseEpoch:          1,
			DurationMs:          420,
			ExpectedSideEffects: 2,
			Events: []EventRecord{
				{Seq: 1, Type: "user"},
				{Seq: 2, Type: "assistant"},
				{Seq: 3, Type: "tool-result", ToolCallID: "chaos_step_1", ToolName: "http_proxy"},
				{Seq: 4, Type: "assistant"},
				{Seq: 5, Type: "tool-result", ToolCallID: "chaos_step_2", ToolName: "http_proxy"},
				{Seq: 6, Type: "assistant"},
				{Seq: 7, Type: "turn-ended", Status: "completed"},
			},
		},
		{
			SessionID:           "s-2",
			Tag:                 "chaos-sess-002",
			Status:              "idle",
			TerminalStatus:      "completed",
			LastSeq:             7,
			LeaseEpoch:          2, // underwent failover
			DurationMs:          1250,
			ExpectedSideEffects: 2,
			Events: []EventRecord{
				{Seq: 1, Type: "user"},
				{Seq: 2, Type: "assistant"},
				{Seq: 3, Type: "tool-result", ToolCallID: "chaos_step_1", ToolName: "http_proxy"},
				{Seq: 4, Type: "assistant"},
				{Seq: 5, Type: "tool-result", ToolCallID: "chaos_step_2", ToolName: "http_proxy"},
				{Seq: 6, Type: "assistant"},
				{Seq: 7, Type: "turn-ended", Status: "completed"},
			},
		},
	}
	res := &RunResult{
		CompletedCount: 2,
		SideEffects: SideEffectStats{
			ExpectedKeys: 4,
			TotalHits:    4,
			UniqueKeys:   4,
		},
		Sessions: sessions,
	}
	if withDB {
		res.DBAudit = &DBInvariantSnapshot{
			TotalTasks:              2,
			NonTerminalTasks:        0,
			ActiveLeasedTasks:       0,
			DuplicateActiveLeases:   0,
			LiveLeaseSamples:        15,
			LiveLeaseViolations:     0,
			EventSeqViolations:      0,
			PendingIdempotencyLocks: 0,
			CompletedIdempotency:    4,
			RecoveredTasks:          1,
			MaxLeaseEpoch:           2,
		}
	}
	return res
}

func TestVerifyAllInvariantsPass(t *testing.T) {
	res := healthyRunResult(true)
	rep := Verify(res)
	if !rep.Passed {
		t.Fatalf("expected Verify to pass, got checks=%+v", rep.Checks)
	}
	if len(rep.Checks) != 7 {
		t.Fatalf("expected 7 checks with DBAudit, got %d", len(rep.Checks))
	}
	if rep.FailoverSessions != 1 || rep.RecoveryRatePct != 100 {
		t.Fatalf("unexpected failover recovery stats: failover=%d rate=%.2f", rep.FailoverSessions, rep.RecoveryRatePct)
	}
	if rep.Latency.MinMs != 420 || rep.Latency.MaxMs != 1250 || rep.Latency.P50Ms != 420 || rep.Latency.P99Ms != 1250 {
		t.Fatalf("unexpected latency stats: %+v", rep.Latency)
	}

	var buf bytes.Buffer
	res.Verification = &rep
	FormatVerificationTable(&buf, res)
	out := buf.String()
	for _, want := range []string{"[PASS] all_sessions_completed", "[PASS] contiguous_event_seq", "[PASS] zero_duplicate_side_effects", "[PASS] single_active_lease", "overall=PASS"} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected formatted report to contain %q, got:\n%s", want, out)
		}
	}
}

func TestVerifyDetectsInvariantViolations(t *testing.T) {
	findCheck := func(rep VerificationReport, name string) InvariantCheck {
		for _, c := range rep.Checks {
			if c.Name == name {
				return c
			}
		}
		t.Fatalf("missing check %q", name)
		return InvariantCheck{}
	}

	t.Run("SeqGap", func(t *testing.T) {
		res := healthyRunResult(false)
		res.Sessions[0].Events[2].Seq = 99
		rep := Verify(res)
		if rep.Passed || findCheck(rep, "contiguous_event_seq").Passed {
			t.Fatalf("expected contiguous_event_seq failure, got %+v", rep)
		}
	})

	t.Run("DuplicateSideEffect", func(t *testing.T) {
		res := healthyRunResult(false)
		res.SideEffects.TotalHits = 5
		res.SideEffects.DuplicateKeys = map[string]int{"chaos-sess-001:step1": 2}
		rep := Verify(res)
		if rep.Passed || findCheck(rep, "zero_duplicate_side_effects").Passed {
			t.Fatalf("expected zero_duplicate_side_effects failure, got %+v", rep)
		}
	})

	t.Run("MissingSideEffect", func(t *testing.T) {
		res := healthyRunResult(false)
		res.SideEffects.UniqueKeys = 3
		res.SideEffects.TotalHits = 3
		res.SideEffects.MissingKeys = []string{"chaos-sess-002:step2"}
		rep := Verify(res)
		if rep.Passed || findCheck(rep, "zero_missing_side_effects").Passed {
			t.Fatalf("expected zero_missing_side_effects failure, got %+v", rep)
		}
	})

	t.Run("LiveDualLeaseViolation", func(t *testing.T) {
		res := healthyRunResult(true)
		res.DBAudit.LiveLeaseViolations = 1
		rep := Verify(res)
		if rep.Passed || findCheck(rep, "single_active_lease").Passed {
			t.Fatalf("expected single_active_lease failure, got %+v", rep)
		}
	})

	t.Run("LeakedIdempotencyLock", func(t *testing.T) {
		res := healthyRunResult(true)
		res.DBAudit.PendingIdempotencyLocks = 1
		rep := Verify(res)
		if rep.Passed || findCheck(rep, "idempotency_table_clean").Passed {
			t.Fatalf("expected idempotency_table_clean failure, got %+v", rep)
		}
	})

	t.Run("NonTerminalDBTask", func(t *testing.T) {
		res := healthyRunResult(true)
		res.DBAudit.NonTerminalTasks = 1
		rep := Verify(res)
		if rep.Passed || findCheck(rep, "all_tasks_terminal").Passed {
			t.Fatalf("expected all_tasks_terminal failure, got %+v", rep)
		}
	})
}
