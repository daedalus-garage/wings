package workflows

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/daedalus-garage/wings/internal/activities"
	"github.com/daedalus-garage/wings/internal/template"
)

// gradeJudgeAttempts is the fresh-round budget per judge: an activity
// error (the provider round died) or an unparseable reply (no SCORE line)
// retries once from a brand-new conversation, and a second failure fails
// the run loudly — a grade that silently degraded to one judge, or to a
// guessed score, would be worse than no grade.
const gradeJudgeAttempts = 2

// GradeWorkflow grades one run's quality: a two-judge deliberation over an
// evidence pack built from the graded run's own history. The input is a
// standard PipelineInput whose IssueID names the graded run's workflow id
// verbatim (StartGrade passes it; the grade run's own id derives from it
// the generic flow-scoped way, "<queue>-grade-<target-id>") and whose
// RepoPath is that run's repository. The flow writes no deliverable and
// skips finalize entirely — the deferred startRun cleanup handles the
// grade worktree — and its product is the typed grade stamp the stamp
// activity records in this grade run's own history, plus the summary
// string returned as the workflow result.
//
// The deliberation is two fresh jailed judge rounds (both on the run's
// configured dev-review fleet model), no third round: judge one reads the
// evidence pack and scores what the run delivered (the shared
// correctness-and-fit anchor plus the scope-discipline lens); judge two is
// challenger-primed — it reads the same pack plus judge one's assessment,
// pokes at that reasoning, and scores on its own judgment (the anchor plus
// the process-economy and test-discipline lenses). The final grade is the
// sum, 2–10 in half steps.
func GradeWorkflow(ctx workflow.Context, input PipelineInput) (string, error) {
	run, cleanup, err := startRun(ctx, input)
	if err != nil {
		return "", err
	}
	defer cleanup()
	if err := run.createWorktree(); err != nil {
		return "", err
	}

	// The evidence pack: the graded run's brief, deliverable diff, run
	// metrics, and review history, walked out of its histories and written
	// into this worktree's git-excluded scratch dir. Everything the judges
	// read lives in the pack file; the transcript never enters it.
	var ev activities.GradeEvidenceResult
	if err := workflow.ExecuteActivity(run.ctx, activities.BuildGradeEvidenceActivityName, activities.GradeEvidenceInput{
		TargetWorkflowID: input.IssueID,
		WorktreePath:     run.worktree.WorktreePath,
	}).Get(run.ctx, &ev); err != nil {
		return "", fmt.Errorf("build grade evidence: %w", err)
	}
	flow := ev.Flow
	if flow == "" {
		flow = "feature-dev"
	}
	subject := fmt.Sprintf("run %s (flow %s, outcome %s)", ev.Target, flow, ev.Outcome)

	// Judge one — the fresh read. The subject line is the prompt's Focus
	// (the grade framing renders it as the run under judgment); judge two
	// later rides the same field-pattern with its opponent framing.
	scoreOne, reportOne, err := gradeJudgeRound(run, subject, "", false, ev.Handoff)
	if err != nil {
		return "", fmt.Errorf("judge one: %w", err)
	}
	// Judge two — the challenger. Judge one's assessment rides the reply
	// field, the same path a fix round's agent reply takes; the challenger
	// framing renders it as a peer's draft to weigh and poke at.
	scoreTwo, reportTwo, err := gradeJudgeRound(run, subject, reportOne, true, ev.Handoff)
	if err != nil {
		return "", fmt.Errorf("judge two: %w", err)
	}

	// The stamp: typed values recorded in this grade run's own history via
	// the echo-input result — the same shape the deliverable file counts
	// ride. Every consumer (the graded run's dash card, the report walk)
	// resolves this run from the graded id and decodes the stamp; a run
	// never graded finds no stamp and renders nothing.
	stamp := activities.GradeStamp{
		JudgeOne:       scoreOne,
		JudgeTwo:       scoreTwo,
		Sum:            scoreOne + scoreTwo,
		JudgeOneReport: reportOne,
		JudgeTwoReport: reportTwo,
	}
	var stamped activities.GradeStamp
	if err := workflow.ExecuteActivity(run.ctx, activities.StampGradeActivity, stamp).Get(run.ctx, &stamped); err != nil {
		return "", fmt.Errorf("stamp grade: %w", err)
	}
	run.logger.Info("Grade stamped",
		"Target", ev.Target, "JudgeOne", scoreOne, "JudgeTwo", scoreTwo, "Sum", stamped.Sum)
	return fmt.Sprintf("graded %s: %s/10 — judge one %s (what), judge two %s (how)",
		ev.Target, gradeFormat(stamped.Sum), gradeFormat(scoreOne), gradeFormat(scoreTwo)), nil
}

// gradeJudgeRound dispatches one judge's round and parses its score. The
// round is a jailed reviewer round in the grade framing (ReviewInput.
// GradeJudge): the evidence pack handoff replaces the diff, the verdict
// vocabulary does not exist, and the reply's SCORE marker is the
// contract. Fresh-review mode keeps every attempt a brand-new
// conversation — no session is ever resumed, so a retry cannot inherit a
// dead attempt's context. An activity error or a reply without a
// parseable score line consumes one of the fresh attempts; exhausting the
// budget returns the last failure for the run to fail on.
func gradeJudgeRound(run *pipelineRun, subject, opponent string, challenger bool, handoff *template.GradeEvidenceHandoff) (float64, string, error) {
	var lastErr error
	for attempt := 1; attempt <= gradeJudgeAttempts; attempt++ {
		var res activities.ReviewResult
		err := workflow.ExecuteActivity(run.reviewCtx, activities.RunJailedReviewerActivity, activities.ReviewInput{
			WorktreePath: run.worktree.WorktreePath,
			// The run under judgment — the prompt opens with it, so both
			// judges' assessments describe the same subject by name.
			Focus: subject,
			// Judge one's assessment, verbatim — judge two's challenger
			// framing renders it as the peer's draft to weigh; empty on
			// judge one.
			AgentReply: opponent,
			Agent:      run.input.Agent,
			// The dev-review seat: the run's configured reviewer chain —
			// both judges dial the same fleet model (the two-judge
			// ruling), no dedicated grade endpoint exists.
			Role:        activities.RoleDevReview,
			FreshReview: true,
			// The grade framing: judge prompt, no diff collection, no
			// verdict parse, no salvage, no repair — the raw reply rides
			// back as Comments for the score parse below.
			GradeJudge:      true,
			GradeChallenger: challenger,
			GradeEvidence:   handoff,
			// The per-project jail grants ride like every reviewer round's.
			Jail: run.input.Jail,
		}).Get(run.ctx, &res)
		if err != nil {
			lastErr = fmt.Errorf("judge round %d: %w", attempt, err)
			run.logger.Info("Grade judge round failed; retrying fresh", "Attempt", attempt, "Challenger", challenger, "Error", lastErr)
			continue
		}
		score, ok := activities.ParseGradeScore(res.Comments)
		if !ok {
			lastErr = fmt.Errorf("judge round %d: the reply carried no parseable score line (%d chars)", attempt, len(res.Comments))
			run.logger.Info("Grade judge reply had no score line; retrying fresh", "Attempt", attempt, "Challenger", challenger)
			continue
		}
		return score, activities.GradeScoreReport(res.Comments), nil
	}
	return 0, "", lastErr
}

// gradeFormat renders a grade sum without a trailing ".0" — "10", "7.5",
// "4" — the same face the dash card and the report table use.
func gradeFormat(sum float64) string {
	if sum == float64(int(sum)) {
		return fmt.Sprintf("%d", int(sum))
	}
	return fmt.Sprintf("%.1f", sum)
}
