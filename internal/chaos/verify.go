package chaos

import (
	"fmt"
	"io"
	"math"
	"sort"
)

// Verify evaluates all formal reliability invariants against a completed RunResult.
func Verify(res *RunResult) VerificationReport {
	if res == nil {
		return VerificationReport{
			Passed: false,
			Checks: []InvariantCheck{{
				Name:    "non_nil_result",
				Passed:  false,
				Summary: "run result is nil",
			}},
		}
	}

	checks := make([]InvariantCheck, 0, 7)
	checks = append(checks,
		checkAllSessionsCompleted(res),
		checkContiguousEventSeq(res),
		checkZeroDuplicateSideEffects(res),
		checkZeroMissingSideEffects(res),
		checkSingleActiveLease(res),
	)
	if res.DBAudit != nil {
		checks = append(checks,
			checkDBTasksTerminal(res),
			checkDBIdempotencyClean(res),
		)
	}

	allPassed := true
	for _, c := range checks {
		if !c.Passed {
			allPassed = false
			break
		}
	}

	failoverSessions := 0
	failoverCompleted := 0
	durations := make([]int64, 0, len(res.Sessions))
	for _, s := range res.Sessions {
		if s.DurationMs > 0 {
			durations = append(durations, s.DurationMs)
		}
		if s.LeaseEpoch > 1 {
			failoverSessions++
			if s.TerminalStatus == "completed" {
				failoverCompleted++
			}
		}
	}

	recoveryPct := 0.0
	if len(res.Sessions) > 0 {
		if failoverSessions > 0 {
			recoveryPct = 100.0 * float64(failoverCompleted) / float64(failoverSessions)
		} else {
			recoveryPct = 100.0 * float64(res.CompletedCount) / float64(len(res.Sessions))
		}
	}

	return VerificationReport{
		Passed:           allPassed,
		Checks:           checks,
		Latency:          computeLatencyStats(durations),
		FailoverSessions: failoverSessions,
		RecoveryRatePct:  math.Round(recoveryPct*100) / 100,
	}
}

func checkAllSessionsCompleted(res *RunResult) InvariantCheck {
	total := len(res.Sessions)
	var details []string
	if total == 0 {
		return InvariantCheck{
			Name:    "all_sessions_completed",
			Passed:  false,
			Summary: "no sessions recorded",
		}
	}
	for _, s := range res.Sessions {
		if s.TerminalStatus != "completed" || s.Status != "idle" {
			details = append(details, fmt.Sprintf("%s (%s): status=%s terminal=%s err=%s", s.Tag, s.SessionID, s.Status, s.TerminalStatus, s.Error))
		}
	}
	passed := len(details) == 0 && res.CompletedCount == total && res.FailedCount == 0 && res.DeadLetterCount == 0 && res.TimedOutCount == 0
	return InvariantCheck{
		Name:    "all_sessions_completed",
		Passed:  passed,
		Summary: fmt.Sprintf("%d/%d completed (failed=%d, dead_letter=%d, timeout=%d)", res.CompletedCount, total, res.FailedCount, res.DeadLetterCount, res.TimedOutCount),
		Details: capDetails(details, 10),
	}
}

func checkContiguousEventSeq(res *RunResult) InvariantCheck {
	var details []string
	for _, s := range res.Sessions {
		if len(s.Events) == 0 {
			details = append(details, fmt.Sprintf("%s: empty event log", s.Tag))
			continue
		}
		for i, ev := range s.Events {
			wantSeq := int64(i + 1)
			if ev.Seq != wantSeq {
				details = append(details, fmt.Sprintf("%s: event[%d] seq=%d want=%d (type=%s)", s.Tag, i, ev.Seq, wantSeq, ev.Type))
				break
			}
		}
		if s.LastSeq != int64(len(s.Events)) {
			details = append(details, fmt.Sprintf("%s: session.lastSeq=%d != len(events)=%d", s.Tag, s.LastSeq, len(s.Events)))
		}
		if s.Events[0].Type != "user" {
			details = append(details, fmt.Sprintf("%s: first event type=%q want=user", s.Tag, s.Events[0].Type))
		}
		last := s.Events[len(s.Events)-1]
		if last.Type != "turn-ended" || last.Status != "completed" {
			details = append(details, fmt.Sprintf("%s: last event type=%q status=%q want=turn-ended/completed", s.Tag, last.Type, last.Status))
		}
		if s.ExpectedSideEffects > 0 {
			seenSteps := make(map[string]bool, s.ExpectedSideEffects)
			for _, ev := range s.Events {
				if ev.Type == "tool-result" && !ev.IsError && ev.ToolCallID != "" {
					seenSteps[ev.ToolCallID] = true
				}
			}
			for step := 1; step <= s.ExpectedSideEffects; step++ {
				wantID := fmt.Sprintf("chaos_step_%d", step)
				if !seenSteps[wantID] {
					details = append(details, fmt.Sprintf("%s: missing non-error tool-result for %s", s.Tag, wantID))
				}
			}
		}
	}
	if res.DBAudit != nil && res.DBAudit.EventSeqViolations > 0 {
		details = append(details, fmt.Sprintf("postgres events table reports %d session(s) with non-contiguous seq", res.DBAudit.EventSeqViolations))
	}
	passed := len(details) == 0
	return InvariantCheck{
		Name:    "contiguous_event_seq",
		Passed:  passed,
		Summary: fmt.Sprintf("%d/%d sessions strictly 1..N with 0 gaps/duplicates", len(res.Sessions)-minInt(len(details), len(res.Sessions)), len(res.Sessions)),
		Details: capDetails(details, 10),
	}
}

func checkZeroDuplicateSideEffects(res *RunResult) InvariantCheck {
	se := res.SideEffects
	var details []string
	if len(se.DuplicateKeys) > 0 {
		keys := make([]string, 0, len(se.DuplicateKeys))
		for k := range se.DuplicateKeys {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			details = append(details, fmt.Sprintf("%s executed %d times", k, se.DuplicateKeys[k]))
		}
	}
	if se.TotalHits != se.UniqueKeys {
		details = append(details, fmt.Sprintf("totalHits=%d != uniqueKeys=%d", se.TotalHits, se.UniqueKeys))
	}
	passed := len(se.DuplicateKeys) == 0 && se.TotalHits == se.UniqueKeys
	return InvariantCheck{
		Name:    "zero_duplicate_side_effects",
		Passed:  passed,
		Summary: fmt.Sprintf("%d hits / %d unique (duplicates=%d)", se.TotalHits, se.UniqueKeys, len(se.DuplicateKeys)),
		Details: capDetails(details, 10),
	}
}

func checkZeroMissingSideEffects(res *RunResult) InvariantCheck {
	se := res.SideEffects
	passed := len(se.MissingKeys) == 0 && se.UniqueKeys == se.ExpectedKeys
	return InvariantCheck{
		Name:    "zero_missing_side_effects",
		Passed:  passed,
		Summary: fmt.Sprintf("%d/%d expected side effects observed (missing=%d)", se.UniqueKeys, se.ExpectedKeys, len(se.MissingKeys)),
		Details: capDetails(se.MissingKeys, 10),
	}
}

func checkSingleActiveLease(res *RunResult) InvariantCheck {
	var details []string
	for _, s := range res.Sessions {
		if s.ActiveWorkerID != "" {
			details = append(details, fmt.Sprintf("%s still holds activeWorkerId=%s after terminal state", s.Tag, s.ActiveWorkerID))
		}
	}
	summary := fmt.Sprintf("0 residual active worker bindings across %d sessions", len(res.Sessions))
	if res.DBAudit != nil {
		db := res.DBAudit
		if db.LiveLeaseViolations > 0 {
			details = append(details, fmt.Sprintf("observed %d live dual-active-lease violation(s) across %d DB samples", db.LiveLeaseViolations, db.LiveLeaseSamples))
		}
		if db.DuplicateActiveLeases > 0 {
			details = append(details, fmt.Sprintf("found %d duplicate active leases at quiescence", db.DuplicateActiveLeases))
		}
		if db.ActiveLeasedTasks > 0 {
			details = append(details, fmt.Sprintf("found %d tasks still in leased state at quiescence", db.ActiveLeasedTasks))
		}
		summary = fmt.Sprintf("0 live dual-lease violations (%d samples), %d residual leased tasks", db.LiveLeaseSamples, db.ActiveLeasedTasks)
	}
	return InvariantCheck{
		Name:    "single_active_lease",
		Passed:  len(details) == 0,
		Summary: summary,
		Details: capDetails(details, 10),
	}
}

func checkDBTasksTerminal(res *RunResult) InvariantCheck {
	db := res.DBAudit
	var details []string
	if db.TotalTasks != len(res.Sessions) {
		details = append(details, fmt.Sprintf("db tasks=%d != sessions=%d", db.TotalTasks, len(res.Sessions)))
	}
	if db.NonTerminalTasks > 0 {
		details = append(details, fmt.Sprintf("%d task(s) remain non-terminal in postgres", db.NonTerminalTasks))
	}
	return InvariantCheck{
		Name:    "all_tasks_terminal",
		Passed:  len(details) == 0,
		Summary: fmt.Sprintf("%d/%d DB tasks terminal (recovered=%d, maxEpoch=%d)", db.TotalTasks-db.NonTerminalTasks, db.TotalTasks, db.RecoveredTasks, db.MaxLeaseEpoch),
		Details: capDetails(details, 10),
	}
}

func checkDBIdempotencyClean(res *RunResult) InvariantCheck {
	db := res.DBAudit
	var details []string
	if db.PendingIdempotencyLocks > 0 {
		details = append(details, fmt.Sprintf("%d leaked in_progress tool_idempotency lock(s)", db.PendingIdempotencyLocks))
	}
	if db.CompletedIdempotency != res.SideEffects.ExpectedKeys {
		details = append(details, fmt.Sprintf("completed tool_idempotency rows=%d != expected=%d", db.CompletedIdempotency, res.SideEffects.ExpectedKeys))
	}
	return InvariantCheck{
		Name:    "idempotency_table_clean",
		Passed:  len(details) == 0,
		Summary: fmt.Sprintf("%d leaked locks, %d/%d completed rows", db.PendingIdempotencyLocks, db.CompletedIdempotency, res.SideEffects.ExpectedKeys),
		Details: capDetails(details, 10),
	}
}

func computeLatencyStats(durations []int64) LatencyStats {
	if len(durations) == 0 {
		return LatencyStats{}
	}
	sorted := append([]int64(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return LatencyStats{
		Count: len(sorted),
		MinMs: sorted[0],
		P50Ms: percentileMs(sorted, 0.50),
		P95Ms: percentileMs(sorted, 0.95),
		P99Ms: percentileMs(sorted, 0.99),
		MaxMs: sorted[len(sorted)-1],
	}
}

func percentileMs(sorted []int64, p float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func capDetails(in []string, max int) []string {
	if len(in) <= max {
		return in
	}
	out := append([]string(nil), in[:max]...)
	out = append(out, fmt.Sprintf("... and %d more", len(in)-max))
	return out
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// FormatVerificationTable writes a human-readable summary of all invariant checks and latencies.
func FormatVerificationTable(w io.Writer, res *RunResult) {
	if res == nil {
		return
	}
	rep := res.Verification
	if rep == nil {
		v := Verify(res)
		rep = &v
	}
	fmt.Fprintln(w, "\n=== Invariant Verification ===")
	for _, c := range rep.Checks {
		tag := "PASS"
		if !c.Passed {
			tag = "FAIL"
		}
		fmt.Fprintf(w, "  [%s] %-28s %s\n", tag, c.Name, c.Summary)
		for _, d := range c.Details {
			fmt.Fprintf(w, "         -> %s\n", d)
		}
	}
	if rep.Latency.Count > 0 {
		fmt.Fprintf(w, "Latency (%d sess): Min=%dms  P50=%dms  P95=%dms  P99=%dms  Max=%dms\n",
			rep.Latency.Count, rep.Latency.MinMs, rep.Latency.P50Ms, rep.Latency.P95Ms, rep.Latency.P99Ms, rep.Latency.MaxMs)
	}
	fmt.Fprintf(w, "Recovery:        failoverSessions=%d  recoveryRate=%.2f%%  overall=%s\n",
		rep.FailoverSessions, rep.RecoveryRatePct, passFailWord(rep.Passed))
}

func passFailWord(passed bool) string {
	if passed {
		return "PASS"
	}
	return "FAIL"
}
