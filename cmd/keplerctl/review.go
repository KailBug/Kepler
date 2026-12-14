package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/user"
	"strings"
	"text/tabwriter"
	"time"
)

func defaultReviewer() string {
	if v := strings.TrimSpace(os.Getenv("KEPLER_REVIEWER")); v != "" {
		return v
	}
	if u, err := user.Current(); err == nil && strings.TrimSpace(u.Username) != "" {
		return strings.TrimSpace(u.Username)
	}
	return "cli-reviewer"
}

func printReviewUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage: keplerctl review [subcommand] [flags]")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Inspect and batch-commit staged external side effects (\"Morning Commit\").")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Subcommands:")
	fmt.Fprintln(w, "  list        List side-effect ledger entries (default: --status staged)")
	fmt.Fprintln(w, "  show        Show full details and redacted arguments for an entry")
	fmt.Fprintln(w, "  approve     Approve (and by default commit) one, multiple, or --all staged entries")
	fmt.Fprintln(w, "  execute     Execute one, multiple, or --all approved entries via Exactly-Once engine")
	fmt.Fprintln(w, "  drop        Drop one, multiple, or --all staged/approved entries")
	fmt.Fprintln(w, "  compensate  Mark a committed side effect as compensated")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Interactive TUI:")
	fmt.Fprintln(w, "  keplerctl review -i [--url http://127.0.0.1:8080] [--session <id>] [--reviewer <name>]")
}

func runReview(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) > 0 {
		switch args[0] {
		case "-h", "--help", "help":
			printReviewUsage(stdout)
			return nil
		case "list":
			return runReviewListOrInteractive(ctx, args[1:], stdin, stdout, stderr)
		case "show":
			return runReviewShow(ctx, args[1:], stdout, stderr)
		case "approve":
			return runReviewBatchAction(ctx, "approve", args[1:], stdout, stderr)
		case "execute", "commit":
			return runReviewBatchAction(ctx, "execute", args[1:], stdout, stderr)
		case "drop":
			return runReviewBatchAction(ctx, "drop", args[1:], stdout, stderr)
		case "compensate":
			return runReviewCompensate(ctx, args[1:], stdout, stderr)
		}
		if !strings.HasPrefix(args[0], "-") {
			printReviewUsage(stderr)
			return fmt.Errorf("unknown review subcommand %q", args[0])
		}
	}
	return runReviewListOrInteractive(ctx, args, stdin, stdout, stderr)
}

func runReviewListOrInteractive(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("review", flag.ContinueOnError)
	fs.SetOutput(stderr)
	baseURL := fs.String("url", defaultBaseURL(), "keplerd base URL")
	status := fs.String("status", "staged", "filter by status (staged | approved | executing | committed | dropped | compensated | all)")
	sessionID := fs.String("session", "", "filter by sessionId")
	toolName := fs.String("tool", "", "filter by tool name")
	limit := fs.Int("limit", 100, "max entries to return")
	interactive := fs.Bool("interactive", false, "launch interactive Morning Commit TUI review")
	interactiveShort := fs.Bool("i", false, "shorthand for --interactive")
	reviewer := fs.String("reviewer", defaultReviewer(), "reviewer name for interactive actions")
	note := fs.String("note", "", "default review note for interactive actions")
	asJSON := fs.Bool("json", false, "output JSON")
	timeout := fs.Duration("timeout", 15*time.Second, "request timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}

	client := NewClient(*baseURL, *timeout)
	entries, err := client.ListLedger(ctx, LedgerListFilter{
		Status:    *status,
		SessionID: *sessionID,
		ToolName:  *toolName,
		Limit:     *limit,
	})
	if err != nil {
		return err
	}

	if *interactive || *interactiveShort {
		return runInteractiveReview(ctx, client, entries, *reviewer, *note, stdin, stdout)
	}

	if *asJSON {
		return writePrettyJSON(stdout, entries)
	}
	return printLedgerTable(stdout, entries, *status)
}

func runInteractiveReview(ctx context.Context, client *Client, entries []SideEffectEntry, reviewer, defaultNote string, stdin io.Reader, stdout io.Writer) error {
	reviewable := make([]SideEffectEntry, 0, len(entries))
	for _, e := range entries {
		if e.Status == "staged" || e.Status == "approved" {
			reviewable = append(reviewable, e)
		}
	}
	if len(reviewable) == 0 {
		fmt.Fprintln(stdout, "No staged or approved side effects pending review.")
		return nil
	}

	fmt.Fprintf(stdout, "=== Kepler Morning Commit Review (%d pending side effect(s)) ===\n", len(reviewable))
	reader := bufio.NewReader(stdin)

	var committed, approvedOnly, dropped, skipped, failed int
	for idx, entry := range reviewable {
		fmt.Fprintf(stdout, "\n[%d/%d] %s\n", idx+1, len(reviewable), formatEntryBanner(entry))
		printEntryDetail(stdout, entry)

		for {
			if entry.Status == "approved" {
				fmt.Fprint(stdout, "Action [e]xecute  [d]rop  [s]kip  [c]ommit all remaining  [D]rop all remaining  [q]uit > ")
			} else {
				fmt.Fprint(stdout, "Action [a]pprove & commit  [A]pprove only  [d]rop  [s]kip  [c]ommit all remaining  [D]rop all remaining  [q]uit > ")
			}

			line, err := reader.ReadString('\n')
			if err != nil && !errors.Is(err, io.EOF) {
				return err
			}
			choice := strings.TrimSpace(line)
			if choice == "" && errors.Is(err, io.EOF) {
				choice = "q"
			}

			switch choice {
			case "a":
				if entry.Status == "approved" {
					_, res, execErr := client.ExecuteLedger(ctx, entry.ID)
					if execErr != nil {
						fmt.Fprintf(stdout, "  ✗ execute failed: %v\n", execErr)
						failed++
					} else {
						fmt.Fprintf(stdout, "  ✓ committed (%s)\n", previewResult(res))
						committed++
					}
					break
				}
				_, res, actErr := client.ApproveLedger(ctx, entry.ID, reviewer, firstReviewNote(defaultNote, "approved in kepler review"), true)
				if actErr != nil {
					fmt.Fprintf(stdout, "  ✗ approve & commit failed: %v\n", actErr)
					failed++
				} else {
					fmt.Fprintf(stdout, "  ✓ approved & committed (%s)\n", previewResult(res))
					committed++
				}

			case "e":
				_, res, execErr := client.ExecuteLedger(ctx, entry.ID)
				if execErr != nil {
					fmt.Fprintf(stdout, "  ✗ execute failed: %v\n", execErr)
					failed++
				} else {
					fmt.Fprintf(stdout, "  ✓ committed (%s)\n", previewResult(res))
					committed++
				}

			case "A":
				if entry.Status == "approved" {
					fmt.Fprintln(stdout, "  (already approved)")
					skipped++
					break
				}
				if _, _, actErr := client.ApproveLedger(ctx, entry.ID, reviewer, firstReviewNote(defaultNote, "approved in kepler review"), false); actErr != nil {
					fmt.Fprintf(stdout, "  ✗ approve failed: %v\n", actErr)
					failed++
				} else {
					fmt.Fprintln(stdout, "  ✓ approved (deferred execution)")
					approvedOnly++
				}

			case "d":
				if _, actErr := client.DropLedger(ctx, entry.ID, reviewer, firstReviewNote(defaultNote, "dropped in kepler review")); actErr != nil {
					fmt.Fprintf(stdout, "  ✗ drop failed: %v\n", actErr)
					failed++
				} else {
					fmt.Fprintln(stdout, "  ✓ dropped")
					dropped++
				}

			case "s", "":
				fmt.Fprintln(stdout, "  → skipped")
				skipped++

			case "c":
				var stagedIDs, approvedIDs []string
				for _, rem := range reviewable[idx:] {
					if rem.Status == "staged" {
						stagedIDs = append(stagedIDs, rem.ID)
					} else if rem.Status == "approved" {
						approvedIDs = append(approvedIDs, rem.ID)
					}
				}
				if len(stagedIDs) > 0 {
					resp, batchErr := client.BatchLedger(ctx, stagedIDs, "approve_and_execute", reviewer, firstReviewNote(defaultNote, "batch morning commit"))
					if batchErr != nil {
						return batchErr
					}
					committed += resp.Succeeded
					failed += resp.Failed
				}
				if len(approvedIDs) > 0 {
					resp, batchErr := client.BatchLedger(ctx, approvedIDs, "execute", reviewer, firstReviewNote(defaultNote, "batch morning commit"))
					if batchErr != nil {
						return batchErr
					}
					committed += resp.Succeeded
					failed += resp.Failed
				}
				fmt.Fprintf(stdout, "  ✓ batch committed remaining items (committed=%d, failed=%d)\n", committed, failed)
				fmt.Fprintf(stdout, "\nSummary: committed=%d approved_only=%d dropped=%d skipped=%d failed=%d\n",
					committed, approvedOnly, dropped, skipped, failed)
				return nil

			case "D":
				ids := make([]string, 0, len(reviewable)-idx)
				for _, rem := range reviewable[idx:] {
					ids = append(ids, rem.ID)
				}
				resp, batchErr := client.BatchLedger(ctx, ids, "drop", reviewer, firstReviewNote(defaultNote, "batch dropped in kepler review"))
				if batchErr != nil {
					return batchErr
				}
				dropped += resp.Succeeded
				failed += resp.Failed
				fmt.Fprintf(stdout, "  ✓ batch dropped remaining items (dropped=%d, failed=%d)\n", dropped, failed)
				fmt.Fprintf(stdout, "\nSummary: committed=%d approved_only=%d dropped=%d skipped=%d failed=%d\n",
					committed, approvedOnly, dropped, skipped, failed)
				return nil

			case "q":
				fmt.Fprintf(stdout, "\nReview stopped. Summary: committed=%d approved_only=%d dropped=%d skipped=%d failed=%d\n",
					committed, approvedOnly, dropped, skipped, failed)
				return nil

			default:
				fmt.Fprintf(stdout, "  Unknown choice %q. Try a, A, d, s, c, D, or q.\n", choice)
				continue
			}
			break
		}
	}

	fmt.Fprintf(stdout, "\nSummary: committed=%d approved_only=%d dropped=%d skipped=%d failed=%d\n",
		committed, approvedOnly, dropped, skipped, failed)
	return nil
}

func runReviewShow(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("review show", flag.ContinueOnError)
	fs.SetOutput(stderr)
	baseURL := fs.String("url", defaultBaseURL(), "keplerd base URL")
	asJSON := fs.Bool("json", false, "output JSON")
	timeout := fs.Duration("timeout", 15*time.Second, "request timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return errors.New("review show requires <ledger-id-or-key>")
	}
	entry, err := NewClient(*baseURL, *timeout).GetLedger(ctx, fs.Arg(0))
	if err != nil {
		return err
	}
	if *asJSON {
		return writePrettyJSON(stdout, entry)
	}
	fmt.Fprintln(stdout, formatEntryBanner(entry))
	printEntryDetail(stdout, entry)
	return nil
}

func runReviewBatchAction(ctx context.Context, verb string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("review "+verb, flag.ContinueOnError)
	fs.SetOutput(stderr)
	baseURL := fs.String("url", defaultBaseURL(), "keplerd base URL")
	all := fs.Bool("all", false, "apply to all matching entries in queue")
	execute := fs.Bool("execute", true, "for approve: immediately execute and commit via Exactly-Once engine")
	reviewer := fs.String("reviewer", defaultReviewer(), "reviewer identity recorded in ledger")
	note := fs.String("note", "", "optional review note")
	sessionID := fs.String("session", "", "filter by sessionId when --all is used")
	toolName := fs.String("tool", "", "filter by tool name when --all is used")
	asJSON := fs.Bool("json", false, "output JSON")
	timeout := fs.Duration("timeout", 30*time.Second, "request timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}

	client := NewClient(*baseURL, *timeout)
	ids := fs.Args()

	if *all {
		targetStatus := "staged"
		if verb == "execute" {
			targetStatus = "approved"
		}
		entries, err := client.ListLedger(ctx, LedgerListFilter{
			Status:    targetStatus,
			SessionID: *sessionID,
			ToolName:  *toolName,
			Limit:     500,
		})
		if err != nil {
			return err
		}
		ids = make([]string, 0, len(entries))
		for _, e := range entries {
			if e.ID != "" {
				ids = append(ids, e.ID)
			} else {
				ids = append(ids, e.IdempotencyKey)
			}
		}
		if len(ids) == 0 {
			if *asJSON {
				return writePrettyJSON(stdout, LedgerBatchResponse{Results: []LedgerBatchItemResult{}})
			}
			fmt.Fprintf(stdout, "No %s side effects found.\n", targetStatus)
			return nil
		}
	}
	if len(ids) == 0 {
		return fmt.Errorf("review %s requires one or more <id-or-key> arguments or --all", verb)
	}

	action := verb
	if verb == "approve" && *execute {
		action = "approve_and_execute"
	}

	resp, err := client.BatchLedger(ctx, ids, action, *reviewer, *note)
	if err != nil {
		return err
	}
	if *asJSON {
		return writePrettyJSON(stdout, resp)
	}

	tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tRESULT\tSTATUS\tDETAIL")
	for _, item := range resp.Results {
		status := "-"
		detail := ""
		if item.Entry != nil {
			status = item.Entry.Status
		}
		if item.OK {
			detail = previewResult(item.Result)
			fmt.Fprintf(tw, "%s\tOK\t%s\t%s\n", shortID(item.ID), status, detail)
		} else {
			fmt.Fprintf(tw, "%s\tFAILED\t%s\t%s\n", shortID(item.ID), status, item.Error)
		}
	}
	_ = tw.Flush()
	fmt.Fprintf(stdout, "\nBatch %s complete: %d succeeded, %d failed\n", action, resp.Succeeded, resp.Failed)
	if resp.Failed > 0 {
		return fmt.Errorf("%d of %d ledger item(s) failed", resp.Failed, len(resp.Results))
	}
	return nil
}

func runReviewCompensate(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("review compensate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	baseURL := fs.String("url", defaultBaseURL(), "keplerd base URL")
	reviewer := fs.String("reviewer", defaultReviewer(), "reviewer identity")
	note := fs.String("note", "", "compensation note describing the rollback/mitigation")
	asJSON := fs.Bool("json", false, "output JSON")
	timeout := fs.Duration("timeout", 15*time.Second, "request timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return errors.New("review compensate requires <ledger-id-or-key>")
	}
	entry, err := NewClient(*baseURL, *timeout).CompensateLedger(ctx, fs.Arg(0), *reviewer, *note)
	if err != nil {
		return err
	}
	if *asJSON {
		return writePrettyJSON(stdout, entry)
	}
	fmt.Fprintf(stdout, "Marked %s (%s) as compensated by %s\n", shortID(entry.ID), entry.ToolName, entry.Reviewer)
	return nil
}

func printLedgerTable(w io.Writer, entries []SideEffectEntry, statusFilter string) error {
	if len(entries) == 0 {
		fmt.Fprintf(w, "No side-effect ledger entries found (status=%s).\n", statusFilter)
		return nil
	}
	tw := tabwriter.NewWriter(w, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tRISK\tSTATUS\tTOOL\tTARGET\tAGENT/SESSION\tREASON")
	for _, e := range entries {
		id := e.ID
		if id == "" {
			id = e.IdempotencyKey
		}
		target := e.Target
		if e.HTTPMethod != "" {
			target = strings.TrimSpace(e.HTTPMethod + " " + target)
		}
		if target == "" {
			target = "-"
		}
		who := e.AgentID
		if e.SessionID != "" {
			if who != "" {
				who += "/" + shortID(e.SessionID)
			} else {
				who = shortID(e.SessionID)
			}
		}
		if who == "" {
			who = "-"
		}
		risk := strings.ToUpper(e.RiskLevel)
		if risk == "" {
			risk = "-"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			shortID(id), risk, e.Status, e.ToolName, target, who, truncateCLI(e.Reason, 48))
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	fmt.Fprintf(w, "\nTotal: %d entry(ies). Run `keplerctl review -i` for interactive Morning Commit or `keplerctl review show <id>`.\n", len(entries))
	return nil
}

func formatEntryBanner(e SideEffectEntry) string {
	risk := strings.ToUpper(e.RiskLevel)
	if risk == "" {
		risk = "MEDIUM"
	}
	target := e.Target
	if e.HTTPMethod != "" {
		target = strings.TrimSpace(e.HTTPMethod + " " + target)
	}
	if target != "" {
		return fmt.Sprintf("[%s] %s (%s) — %s", risk, e.ToolName, target, e.Status)
	}
	return fmt.Sprintf("[%s] %s — %s", risk, e.ToolName, e.Status)
}

func printEntryDetail(w io.Writer, e SideEffectEntry) {
	fmt.Fprintf(w, "  Ledger ID:      %s\n", e.ID)
	fmt.Fprintf(w, "  IdempotencyKey: %s\n", e.IdempotencyKey)
	fmt.Fprintf(w, "  Status:         %s\n", e.Status)
	if e.Classification != "" {
		fmt.Fprintf(w, "  Classification: %s (risk=%s)\n", e.Classification, e.RiskLevel)
	}
	if e.Target != "" || e.HTTPMethod != "" {
		fmt.Fprintf(w, "  Target:         %s\n", strings.TrimSpace(e.HTTPMethod+" "+e.Target))
	}
	if e.TenantID != "" || e.AgentID != "" || e.SessionID != "" {
		fmt.Fprintf(w, "  Caller:         tenant=%q agent=%q session=%q\n", e.TenantID, e.AgentID, e.SessionID)
	}
	if e.Reason != "" {
		fmt.Fprintf(w, "  Reason:         %s\n", e.Reason)
	}
	if e.Reviewer != "" || e.ReviewNote != "" {
		fmt.Fprintf(w, "  Review:         reviewer=%q note=%q\n", e.Reviewer, e.ReviewNote)
	}
	if e.CompensationNote != "" {
		fmt.Fprintf(w, "  Compensation:   %s\n", e.CompensationNote)
	}
	fmt.Fprintf(w, "  Arguments:\n%s\n", indentBlock(prettyJSONBytes(e.Arguments), "    "))
	if e.Result != nil {
		fmt.Fprintf(w, "  Result (isError=%v):\n%s\n", e.Result.IsError, indentBlock(truncateCLI(e.Result.Content, 300), "    "))
	}
}

func prettyJSONBytes(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "{}"
	}
	var buf bytes.Buffer
	if err := json.Indent(&buf, trimmed, "", "  "); err != nil {
		return string(trimmed)
	}
	return buf.String()
}

func indentBlock(s, prefix string) string {
	lines := strings.Split(s, "\n")
	for i, l := range lines {
		lines[i] = prefix + l
	}
	return strings.Join(lines, "\n")
}

func shortID(id string) string {
	if len(id) <= 12 {
		return id
	}
	return id[:12]
}

func truncateCLI(s string, maxLen int) string {
	s = strings.ReplaceAll(strings.TrimSpace(s), "\n", " ")
	if len(s) <= maxLen {
		return s
	}
	if maxLen <= 3 {
		return s[:maxLen]
	}
	return s[:maxLen-3] + "..."
}

func previewResult(res *SideEffectResult) string {
	if res == nil {
		return "ok"
	}
	if res.IsError {
		return "error: " + truncateCLI(res.Content, 60)
	}
	return truncateCLI(res.Content, 60)
}

func firstReviewNote(primary, fallback string) string {
	if strings.TrimSpace(primary) != "" {
		return strings.TrimSpace(primary)
	}
	return fallback
}
