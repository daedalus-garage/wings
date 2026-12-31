package activities

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	enums "go.temporal.io/api/enums/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/daedalus-garage/wings/internal/template"
)

// GradeStamp is one grade run's verdict, typed on a history-carried result
// (the Q1 ruling — the same shape DeliverableFileCounts rides): both
// judges' half-step scores (1–5), their sum (2–10), and the brief
// assessments the scores answer for. The grade flow's stamp activity
// records it in the grade run's own history; the dash walk resolves that
// run from the graded run's id and decodes the figures at render. A run
// never graded finds no stamp and renders nothing — old histories and
// ungraded runs alike decode to zero values, the backward-compat face.
type GradeStamp struct {
	// JudgeOne is the first judge's score: what the run delivered, judged
	// on the shared correctness anchor plus the scope-discipline lens.
	// Half steps (1, 1.5 … 5), ParseGradeScore's contract.
	JudgeOne float64
	// JudgeTwo is the challenger judge's score: how the run ran, judged on
	// the anchor plus the process-economy and test-discipline lenses.
	// Same half-step scale.
	JudgeTwo float64
	// Sum is the final grade — JudgeOne + JudgeTwo, 2–10. The two halves
	// are not interchangeable: judge one leans "what", judge two "how"
	// (the Q12 trade-off note the dash and report labels carry).
	Sum float64
	// JudgeOneReport and JudgeTwoReport are the assessments above each
	// score line — brief by prompt contract, stored so the card's fold
	// and any later re-read can show the reasoning beside the numbers.
	JudgeOneReport string
	JudgeTwoReport string
}

// StampGradeActivity records one grade: the input rides out as the result
// verbatim, so the workflow's history carries the typed stamp and every
// consumer (dash walk, report) decodes the same struct. Validation is the
// only work: a score outside the half-step scale (1–5, 0.5 steps) or a
// sum outside 2–10 fails the activity loudly — a malformed grade must
// never look like a real one downstream, and the workflow re-parses
// nothing (the scores it parsed are the scores that were stamped).
func StampGradeActivity(_ context.Context, in GradeStamp) (GradeStamp, error) {
	if err := validateJudgeScore(in.JudgeOne); err != nil {
		return GradeStamp{}, fmt.Errorf("judge one score: %w", err)
	}
	if err := validateJudgeScore(in.JudgeTwo); err != nil {
		return GradeStamp{}, fmt.Errorf("judge two score: %w", err)
	}
	if in.Sum != in.JudgeOne+in.JudgeTwo {
		return GradeStamp{}, fmt.Errorf("grade sum %v does not equal the judges' scores (%v + %v)",
			in.Sum, in.JudgeOne, in.JudgeTwo)
	}
	if in.Sum < 2 || in.Sum > 10 || math.Mod(in.Sum*2, 1) != 0 {
		return GradeStamp{}, fmt.Errorf("grade sum %v is outside the 2–10 half-step scale", in.Sum)
	}
	return in, nil
}

// validateJudgeScore enforces one judge's half-step scale: 1 through 5
// inclusive, 0.5 steps only.
func validateJudgeScore(score float64) error {
	if score < 1 || score > 5 || math.Mod(score*2, 1) != 0 {
		return fmt.Errorf("%v is outside the 1–5 half-step scale", score)
	}
	return nil
}

// scoreMarker is the judge reply's score line prefix — the machine
// contract template.GradeJudge states and ParseGradeScore reads (the
// score's parseReviewVerdict).
const scoreMarker = "SCORE:"

// ParseGradeScore reads a judge reply's score: the last non-empty line
// must be exactly the score marker followed by one number on the half-step
// scale (1–5 inclusive, 0.5 steps) — the same last-line discipline
// parseReviewVerdict applies to the verdict words. ok is false for any
// other shape, and the workflow spends its retry on a fresh round rather
// than guessing a score out of prose.
func ParseGradeScore(out string) (float64, bool) {
	lines := strings.Split(out, "\n")
	for _, raw := range slices.Backward(lines) {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		rest, ok := strings.CutPrefix(line, scoreMarker)
		if !ok {
			return 0, false
		}
		score, err := strconv.ParseFloat(strings.TrimSpace(rest), 64)
		if err != nil {
			return 0, false
		}
		if err := validateJudgeScore(score); err != nil {
			return 0, false
		}
		return score, true
	}
	return 0, false
}

// GradeScoreReport is the assessment a judge reply carries above its
// score line — the reasoning the stamp stores and the challenger reads.
// The parse contract guarantees the marker line is the reply's last
// non-empty line, so trimming everything from it leaves the assessment;
// when the marker is somehow absent the whole reply is the report (the
// workflow has already rejected the reply when this runs on a stamp path).
func GradeScoreReport(out string) string {
	lines := strings.Split(out, "\n")
	for i, raw := range slices.Backward(lines) {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		if !strings.HasPrefix(line, scoreMarker) {
			return strings.TrimRight(out, " \t\n")
		}
		return strings.TrimRight(strings.Join(lines[:i], "\n"), " \t\n")
	}
	return strings.TrimRight(out, " \t\n")
}

// BuildGradeEvidenceActivityName pins the closure activity's registration
// name — the CheckDependencyActivity pattern: the activity closes over the
// worker daemon's Temporal client (the target run's history walk dials no
// second time), so it registers under a string both ends agree on.
const BuildGradeEvidenceActivityName = "BuildGradeEvidenceActivity"

// GradeEvidenceInput names the run being graded and the grade run's
// worktree — the reading room the evidence pack is written into (the .dh
// scratch dir, git-excluded like every agent artifact).
type GradeEvidenceInput struct {
	// TargetWorkflowID is the graded run's workflow id, verbatim — the
	// grade flow's IssueID. Every execution recorded under the id is
	// walked oldest first, so a continued session grades whole.
	TargetWorkflowID string
	// WorktreePath is the grade run's own worktree, where the pack lands.
	WorktreePath string
}

// GradeEvidenceResult is the evidence activity's summary: the pack the
// judges read (path, size, digest, table of contents) plus the target
// run's face for the workflow's prompts and return value. Everything
// heavy — the diff, the brief, the metrics, the review history — lives in
// the pack file, never in workflow history.
type GradeEvidenceResult struct {
	// Handoff describes the pack file the judges read, the diff-handoff
	// shape: worktree-relative path, line count, the deliverable diff's
	// compact summary, and the section table of contents (one precomputed
	// entry per section, "lines a-b: title").
	Handoff *template.GradeEvidenceHandoff
	// Target and Flow are the graded run's workflow id and flow name, and
	// Outcome its terminal face ("approved", "parked", "failed",
	// "canceled", or "running") — the subject line both judge prompts
	// name the run by.
	Target, Flow, Outcome string
}

// gradeTargetInput is the mirror of the target run's pipeline input the
// evidence walk decodes (activities cannot import the workflows package —
// the FlowScope/registry cycle). Only the fields the pack and prompts
// need; JSON decode ignores the rest, so the mirror stays honest across
// input evolution the same way every payload decode here does.
type gradeTargetInput struct {
	RepoPath string
	IssueID  string
	Flow     string
	Prompt   string
}

// gradeReviewRecord is one review round's history face: the verdict word
// and the comments above it. Changes-requested rounds carry their full
// texts into the pack (the Q6 evidence scope); the other verdicts carry
// the word alone — never the transcript.
type gradeReviewRecord struct {
	Verdict  string
	Comments string
}

// gradeTargetWalk is everything one pass over the target's histories
// collected. Spans are per-round wall times for the average-round figure.
type gradeTargetWalk struct {
	input        gradeTargetInput
	anchor       string
	baseHead     string
	preserved    string
	counts       DeliverableFileCounts
	countsFound  bool
	reviews      []gradeReviewRecord
	changesReq   int
	agentRounds  int
	reviewRounds int
	suiteRuns    int
	suiteGreen   int
	usageIn      int64
	usageOut     int64
	usageCached  int64
	roundSpans   []time.Duration
	startedAt    time.Time
	closedAt     time.Time
	outcome      string
}

// NewBuildGradeEvidenceActivity builds the grade flow's evidence pack: it
// walks the target run's histories through the same decode shapes the
// dash's detail walk uses (started-input mirror, worktree output,
// finalize result, review results, count stamp, suite results), collects
// the deliverable diff from the target's preserved branch (the finalize
// rename; the aborted-branch fallback for a run that never finalized; the
// recorded deliverable base or, failing that, the branch point off the
// worktree's base head, as the diff range), and writes the whole pack —
// brief, diff, run metrics, review history — into the grade worktree's
// git-excluded .dh scratch dir. The pack is the judges' only evidence:
// the transcript never enters it (Q6).
func NewBuildGradeEvidenceActivity(c client.Client) func(context.Context, GradeEvidenceInput) (GradeEvidenceResult, error) {
	return func(ctx context.Context, in GradeEvidenceInput) (GradeEvidenceResult, error) {
		walk, err := walkGradeTarget(c, in.TargetWorkflowID)
		if err != nil {
			return GradeEvidenceResult{}, err
		}
		if walk.input.RepoPath == "" {
			return GradeEvidenceResult{}, fmt.Errorf("run %s's history carries no repo path — its input predates the field, and there is nothing to grade against", in.TargetWorkflowID)
		}
		res := GradeEvidenceResult{
			Target:  in.TargetWorkflowID,
			Flow:    walk.input.Flow,
			Outcome: walk.outcome,
		}
		diff, stat := gradeTargetDiff(ctx, walk)
		res.Handoff, err = writeGradeEvidence(ctx, in.WorktreePath, walk, diff, stat)
		if err != nil {
			return GradeEvidenceResult{}, err
		}
		return res, nil
	}
}

// walkGradeTarget reads every execution recorded under the target's
// workflow id, oldest first — a continued session's earlier runs included,
// its task log spanning them — and folds one gradeTargetWalk. The first
// page of the visibility list only (the listWorkflowRuns shape; a session
// restarted past 100 executions is beyond every surface's scope here
// too). A visibility failure degrades to the latest execution's history:
// the grade still stands on what the walk could see.
func walkGradeTarget(c client.Client, targetID string) (*gradeTargetWalk, error) {
	runIDs := []string{""}
	resp, err := c.ListWorkflow(context.Background(), &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: "default",
		PageSize:  100,
		Query:     fmt.Sprintf("WorkflowId = '%s'", targetID),
	})
	if err == nil {
		type runStart struct {
			id    string
			start time.Time
		}
		runs := make([]runStart, 0, len(resp.GetExecutions()))
		for _, e := range resp.GetExecutions() {
			runs = append(runs, runStart{e.GetExecution().GetRunId(), e.GetStartTime().AsTime()})
		}
		slices.SortFunc(runs, func(a, b runStart) int { return a.start.Compare(b.start) })
		if len(runs) > 0 {
			runIDs = make([]string, 0, len(runs))
			for _, r := range runs {
				runIDs = append(runIDs, r.id)
			}
		}
	}
	dc := converter.GetDefaultDataConverter()
	walk := &gradeTargetWalk{}
	for _, runID := range runIDs {
		if err := walkGradeExecution(c, targetID, runID, dc, walk); err != nil {
			return nil, err
		}
	}
	return walk, nil
}

// walkGradeExecution folds one execution's history into the walk — the
// chronological decode pass, the dash detail walk's shapes minus the
// rendering. Round spans come from the scheduled→completed event pairs.
func walkGradeExecution(c client.Client, workflowID, runID string, dc converter.DataConverter, walk *gradeTargetWalk) error {
	scheduled := map[int64]struct {
		name string
		at   time.Time
	}{}
	iter := c.GetWorkflowHistory(context.Background(), workflowID, runID,
		false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		ev, err := iter.Next()
		if err != nil {
			return fmt.Errorf("read history of %s: %w", workflowID, err)
		}
		if att := ev.GetWorkflowExecutionStartedEventAttributes(); att != nil {
			// The oldest execution's start is the session's start.
			if walk.startedAt.IsZero() {
				walk.startedAt = ev.GetEventTime().AsTime()
			}
			if ps := att.GetInput().GetPayloads(); len(ps) > 0 && walk.input.RepoPath == "" {
				var in gradeTargetInput
				if dc.FromPayload(ps[0], &in) == nil {
					walk.input = in
				}
			}
			continue
		}
		if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
			scheduled[ev.GetEventId()] = struct {
				name string
				at   time.Time
			}{a.GetActivityType().GetName(), ev.GetEventTime().AsTime()}
			continue
		}
		if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil {
			sc, ok := scheduled[a.GetScheduledEventId()]
			// Round spans cover the agentic rounds only — agent and
			// reviewer activities — the same face the dash's avg-round
			// figure renders (suite executions, worktree create/finalize,
			// and the count stamp are infrastructure, not rounds).
			if ok {
				switch sc.name {
				case "RunJailedAgentActivity", "RunJailedClaudeActivity", "RunJailedReviewerActivity":
					walk.roundSpans = append(walk.roundSpans, ev.GetEventTime().AsTime().Sub(sc.at))
				}
			}
			ps := a.GetResult().GetPayloads()
			switch sc.name {
			case "CreateWorktreeActivity":
				if len(ps) > 0 {
					var out WorktreeOutput
					if dc.FromPayload(ps[0], &out) == nil {
						walk.anchor = out.BaseDeliverableAnchor
						walk.baseHead = out.BaseHead
					}
				}
			case "FinalizeWorktreeActivity":
				if len(ps) > 0 {
					var branch string
					if dc.FromPayload(ps[0], &branch) == nil {
						walk.preserved = branch
					}
				}
			case "CountDeliverableFilesActivity":
				if len(ps) > 0 {
					var fc DeliverableFileCounts
					if dc.FromPayload(ps[0], &fc) == nil {
						walk.counts, walk.countsFound = fc, true
					}
				}
			case "RunJailedAgentActivity", "RunJailedClaudeActivity":
				walk.agentRounds++
				if len(ps) > 0 {
					var r AgentRunResult
					if dc.FromPayload(ps[0], &r) == nil {
						walk.usageIn += r.Usage.InputTokens
						walk.usageOut += r.Usage.OutputTokens
						walk.usageCached += r.Usage.CacheReadTokens
					}
				}
			case "RunJailedReviewerActivity":
				walk.reviewRounds++
				if len(ps) > 0 {
					var r ReviewResult
					if dc.FromPayload(ps[0], &r) == nil {
						walk.usageIn += r.Usage.InputTokens
						walk.usageOut += r.Usage.OutputTokens
						walk.usageCached += r.Usage.CacheReadTokens
						walk.reviews = append(walk.reviews, gradeReviewRecord{
							Verdict:  gradeVerdictWord(r),
							Comments: r.Comments,
						})
						if gradeVerdictWord(r) == "CHANGES_REQUESTED" {
							walk.changesReq++
						}
					}
				}
			case "RunTestSuiteActivity", "RunNativeTestsActivity":
				walk.suiteRuns++
				if len(ps) > 0 {
					var r TestResult
					if dc.FromPayload(ps[0], &r) == nil && r.Passed {
						walk.suiteGreen++
					}
				}
			}
			continue
		}
		if a := ev.GetActivityTaskFailedEventAttributes(); a != nil {
			// A failed round is process evidence too: the thrash story
			// includes the rounds that died. No decode — the count is
			// the face.
			if sc, ok := scheduled[a.GetScheduledEventId()]; ok {
				switch sc.name {
				case "RunJailedAgentActivity", "RunJailedClaudeActivity":
					walk.agentRounds++
				case "RunJailedReviewerActivity":
					walk.reviewRounds++
				}
			}
			continue
		}
		if ev.GetWorkflowExecutionCompletedEventAttributes() != nil {
			walk.closedAt = ev.GetEventTime().AsTime()
			walk.outcome = "approved"
			if ps := ev.GetWorkflowExecutionCompletedEventAttributes().GetResult().GetPayloads(); len(ps) > 0 {
				var result string
				if dc.FromPayload(ps[0], &result) == nil && strings.HasPrefix(result, ParkedResultPrefix) {
					walk.outcome = "parked"
				}
			}
			continue
		}
		if ev.GetWorkflowExecutionFailedEventAttributes() != nil {
			walk.closedAt = ev.GetEventTime().AsTime()
			walk.outcome = "failed"
			continue
		}
		if ev.GetWorkflowExecutionCanceledEventAttributes() != nil {
			walk.closedAt = ev.GetEventTime().AsTime()
			walk.outcome = "canceled"
			continue
		}
		if ev.GetWorkflowExecutionContinuedAsNewEventAttributes() != nil {
			// The continued execution carries the session forward; the
			// newer run's own close event decides the outcome.
			continue
		}
	}
	return nil
}

// gradeVerdictWord names a review round's verdict for the pack and the
// changes-requested count — the same mapping the dash's reviewVerdict
// renders, minus its repair-layer annotation (the annotation is
// infrastructure, not a request).
func gradeVerdictWord(r ReviewResult) string {
	switch {
	case r.Approved:
		return "APPROVED"
	case r.NeedsMaintainer:
		return "NEEDS_MAINTAINER"
	case r.Rebuild:
		return "REBUILD"
	case r.NoVerdict:
		return "NO VERDICT"
	default:
		return "CHANGES_REQUESTED"
	}
}

// gradeTargetDiff collects the target run's deliverable diff and its
// compact summary from the preserved branch. The branch is the finalize
// rename when the run approved, else the per-issue aborted branch its
// cleanup preserved (a run that parked, failed, or was stopped — its work
// survives there). The diff range is the recorded deliverable base
// (anchor...branch, the merge-base three-dot form the review collection
// uses); without one the worktree's base head stands in. A branch that no
// longer resolves (a wiped session) yields an empty diff and a note —
// the grade proceeds on the rest of the evidence.
func gradeTargetDiff(ctx context.Context, walk *gradeTargetWalk) (diff, stat string) {
	if walk.input.RepoPath == "" {
		return "", ""
	}
	branch := walk.preserved
	if branch == "" {
		aborted, err := AbortedBranchNameFor(walk.input.IssueID, walk.input.Flow)
		if err != nil {
			return "", ""
		}
		branch = aborted
	}
	if _, err := runGit(ctx, "-C", walk.input.RepoPath, "rev-parse", "--verify", "-q", branch+"^{commit}"); err != nil {
		return "", ""
	}
	anchor := walk.anchor
	if anchor == "" {
		anchor = walk.baseHead
	}
	if anchor != "" {
		diff, err := runGit(ctx, "-C", walk.input.RepoPath, "diff", anchor+"..."+branch)
		if err == nil {
			stat, _ = runGit(ctx, "-C", walk.input.RepoPath, "diff", anchor+"..."+branch, "--compact-summary")
			return diff, strings.TrimSpace(stat)
		}
	}
	return "", ""
}

// gradeEvidencePath is the pack's worktree-relative path — inside the .dh
// scratch dir (taskScratchDir), git-excluded like every agent artifact.
const gradeEvidencePath = taskScratchDir + "/grade-evidence.md"

// writeGradeEvidence renders the pack into the grade worktree and returns
// its handoff. Sections are written in a fixed order, and the table of
// contents is computed from the writer's own section boundaries: each
// section's header line is captured through the write closure's `next`
// right before it goes down, so the verbatim blocks (the task brief,
// changes-requested review texts) are never rescanned — a "## " line
// embedded in them can't become a phantom TOC entry that truncates a real
// section's range (F1).
func writeGradeEvidence(ctx context.Context, worktreePath string, walk *gradeTargetWalk, diff, stat string) (*template.GradeEvidenceHandoff, error) {
	if err := excludeAgentArtifacts(worktreePath, taskScratchDir); err != nil {
		return nil, fmt.Errorf("exclude grade scratch dir: %w", err)
	}
	var b strings.Builder
	// next is the 1-based line the next write begins on; every write below
	// ends in "\n", so it stays in sync with the pack's own line numbers.
	next := 1
	write := func(s string) {
		next += strings.Count(s, "\n")
		b.WriteString(s)
	}
	write(fmt.Sprintf("# Grade evidence — %s\n\n", walk.input.IssueID))
	write(fmt.Sprintf("Run %s, flow %s. Outcome: %s.\n", walk.input.IssueID, walk.input.Flow, walk.outcome))
	if !walk.startedAt.IsZero() {
		if !walk.closedAt.IsZero() {
			write(fmt.Sprintf("Started %s, closed %s (wall time %s).\n",
				walk.startedAt.Format(time.RFC3339), walk.closedAt.Format(time.RFC3339),
				walk.closedAt.Sub(walk.startedAt).Round(time.Second)))
		} else {
			write(fmt.Sprintf("Started %s, still running when graded.\n", walk.startedAt.Format(time.RFC3339)))
		}
	}
	type packSection struct {
		title string
		body  string
	}
	var sections []packSection
	// Task brief — verbatim, never rescanned for headers.
	{
		var bb strings.Builder
		if strings.TrimSpace(walk.input.Prompt) == "" {
			bb.WriteString("(the run carries no task text)\n")
		} else {
			bb.WriteString(walk.input.Prompt)
			bb.WriteString("\n")
		}
		sections = append(sections, packSection{"Task brief", bb.String()})
	}
	// Deliverable diff.
	{
		var bb strings.Builder
		if walk.countsFound {
			fmt.Fprintf(&bb, "Files: %d created, %d changed.\n\n", walk.counts.Created, walk.counts.Changed)
		} else {
			// A history predating the count stamp: say so rather than render
			// zeros that read as an empty deliverable.
			bb.WriteString("Files: (no count recorded in the run's history)\n\n")
		}
		if strings.TrimSpace(stat) != "" {
			bb.WriteString("Change digest (git diff --compact-summary):\n\n")
			bb.WriteString(stat)
			bb.WriteString("\n\n")
		}
		if strings.TrimSpace(diff) != "" {
			bb.WriteString("The full diff:\n\n")
			bb.WriteString(diff)
			if !strings.HasSuffix(diff, "\n") {
				bb.WriteString("\n")
			}
		} else {
			bb.WriteString("(no deliverable diff — the run delivered no change, or its preserved branch no longer resolves)\n")
		}
		sections = append(sections, packSection{"Deliverable diff", bb.String()})
	}
	// Run metrics.
	{
		var bb strings.Builder
		fmt.Fprintf(&bb, "- Agent rounds: %d (review rounds: %d, suite executions: %d)\n", walk.agentRounds, walk.reviewRounds, walk.suiteRuns)
		fmt.Fprintf(&bb, "- Changes-requested review rounds: %d\n", walk.changesReq)
		fmt.Fprintf(&bb, "- Suite: %d of %d executions green\n", walk.suiteGreen, walk.suiteRuns)
		fmt.Fprintf(&bb, "- Provider usage: %d tokens in, %d out, %d cache-read\n", walk.usageIn, walk.usageOut, walk.usageCached)
		if len(walk.roundSpans) > 0 {
			var sum time.Duration
			max := time.Duration(0)
			for _, s := range walk.roundSpans {
				sum += s
				if s > max {
					max = s
				}
			}
			avg := sum / time.Duration(len(walk.roundSpans))
			fmt.Fprintf(&bb, "- Round wall spans: average %s, longest %s, over %d rounds\n",
				avg.Round(time.Second), max.Round(time.Second), len(walk.roundSpans))
		}
		sections = append(sections, packSection{"Run metrics", bb.String()})
	}
	// Review history — changes-requested texts verbatim, never rescanned.
	{
		var bb strings.Builder
		if len(walk.reviews) == 0 {
			bb.WriteString("(no review rounds recorded)\n")
		} else {
			for i, r := range walk.reviews {
				fmt.Fprintf(&bb, "### Review %d — %s\n\n", i+1, r.Verdict)
				if r.Verdict == "CHANGES_REQUESTED" && strings.TrimSpace(r.Comments) != "" {
					// The changes-requested text is evidence (Q6): the work
					// the loop asked for, verbatim. Every other verdict
					// contributes its word above.
					bb.WriteString(r.Comments)
					bb.WriteString("\n")
				}
			}
		}
		sections = append(sections, packSection{"Review history", bb.String()})
	}
	// Render: title block, then each section as a blank-line separator, its
	// "## title" header, and its body. Each section's header line is
	// recorded (its `next` line) right before it is written; the pack ends
	// with a trailing newline. The table of contents is built from those
	// captured boundaries — internal sections end at the next header's line
	// minus one, the last at `next`, one past the final content line — so
	// the verbatim bodies are never rescanned (F1).
	var starts []int
	var titles []string
	for _, s := range sections {
		write("\n")
		starts = append(starts, next)
		titles = append(titles, s.title)
		write(fmt.Sprintf("## %s\n\n", s.title))
		write(s.body)
	}
	pack := b.String()
	// Table of contents from the captured header boundaries: each section
	// runs from its header line to the line before the next header; the
	// last section runs to `next`, one past the final content line (the
	// same over-address the pinned slice-read contract uses). Verbatim
	// bodies are never rescanned, so a "## " line inside them can't spawn
	// a phantom entry (F1).
	toc := gradeEvidenceSections(starts, next, titles)
	path := filepath.Join(worktreePath, gradeEvidencePath)
	if err := os.WriteFile(path, []byte(pack), 0o644); err != nil {
		return nil, fmt.Errorf("write grade evidence: %w", err)
	}
	return &template.GradeEvidenceHandoff{
		Path:  gradeEvidencePath,
		Lines: diffLineCount(pack),
		Stat:  stat,
		Files: toc,
	}, nil
}

// gradeEvidenceSections builds the pack's table of contents from the
// writer's recorded section boundaries — one entry per section,
// "lines a-b: title", the address a slice read (sed -n 'a,bp') takes.
// A section runs from its header line to the line before the next header
// (the last section to `end`, one past the final content line). The
// verbatim bodies (task brief, changes-requested review texts) are never
// rescanned, so a "## " line embedded in them can't become a phantom TOC
// entry that truncates a real section's range (F1).
//
// starts holds each section's header line (1-based) as captured by the
// render loop right before the header is written; end is `next`, one past
// the final content line; titles matches starts entry for entry.
func gradeEvidenceSections(starts []int, end int, titles []string) []string {
	var sections []string
	for i, start := range starts {
		e := end
		if i+1 < len(starts) {
			e = starts[i+1] - 1
		}
		sections = append(sections, fmt.Sprintf("lines %d-%d: %s", start, e, titles[i]))
	}
	return sections
}
