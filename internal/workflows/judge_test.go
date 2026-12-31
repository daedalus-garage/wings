package workflows

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/daedalus-garage/wings/internal/activities"
)

// conflictFinding is the dissent's body for the n-th conflicted test review:
// every script numbers it so the identical-verdict guard (per reviewer, but
// distinct bodies by design) never trips before the routing under test.
func conflictFinding(n int) string {
	return fmt.Sprintf("handler drops the error path (conflict %d)", n)
}

// judgeRounds filters recorded reviewer inputs to the arbitration seat —
// the RoleJudge rounds the judge gate dispatches.
func judgeRounds(inputs []activities.ReviewInput) []activities.ReviewInput {
	var rounds []activities.ReviewInput
	for _, ri := range inputs {
		if ri.Role == activities.RoleJudge {
			rounds = append(rounds, ri)
		}
	}
	return rounds
}

// judgeScript scripts a two-conflict run's reviewer chain: the phase-1 code
// review approves, two full rebuild cycles run (the code reviewer approves
// every rebuilt tree, the test reviewer rebuilds it again — both under the
// judgeAfterRebuilds threshold, so no judge round may fire), then the third
// REBUILD verdict arrives. judge is the arbitration round's scripted
// ruling — the caller's routing knob. Callers append the post-ruling
// verdicts their scenario needs (the run never ends inside the gate).
func judgeScript(judge activities.ReviewResult) []reviewStep {
	return []reviewStep{
		{result: activities.ReviewResult{Approved: true}},                              // phase-1 code review
		{result: activities.ReviewResult{Rebuild: true, Comments: conflictFinding(1)}}, // conflict 1 — under the threshold
		{result: activities.ReviewResult{Approved: true}},                              // the first rebuild's code review
		{result: activities.ReviewResult{Rebuild: true, Comments: conflictFinding(2)}}, // conflict 2 — still under
		{result: activities.ReviewResult{Approved: true}},                              // the second rebuild's code review
		{result: activities.ReviewResult{Rebuild: true, Comments: conflictFinding(3)}}, // conflict 3 — the gate fires
		{result: judge}, // the arbitration's binding ruling
	}
}

// TestFeatureDevWorkflowJudgeGateArmsOnThirdRebuild pins the dispatch
// threshold and the binding APPROVED routing: the default test reviewer's
// first two REBUILD verdicts spend ordinary rebuild rounds (no judge), and
// the third — the judgeAfterRebuilds gate — dispatches exactly one
// RoleJudge arbitration round instead of a rebuild. The judge's APPROVED
// rules the finding a misclassification: the standing state stands and the
// run proceeds exactly as a test-review approval would, through the skill
// chain to finalize, without spending the rebuild the gate replaced.
func TestFeatureDevWorkflowJudgeGateArmsOnThirdRebuild(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	// The skill list doubles every code gate (default, then the skill's
	// reviewer): two full conflict cycles under the threshold, then the
	// third REBUILD verdict, the arbitration round, and the skill's suite
	// review closing the approval path the judge's APPROVED opened.
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{Approved: true}},                              // phase-1 default code review
		{result: activities.ReviewResult{Approved: true}},                              // phase-1 skill code review
		{result: activities.ReviewResult{Rebuild: true, Comments: conflictFinding(1)}}, // conflict 1 — under the threshold
		{result: activities.ReviewResult{Approved: true}},                              // the first rebuild's default code review
		{result: activities.ReviewResult{Approved: true}},                              // the first rebuild's skill code review
		{result: activities.ReviewResult{Rebuild: true, Comments: conflictFinding(2)}}, // conflict 2 — still under
		{result: activities.ReviewResult{Approved: true}},                              // the second rebuild's default code review
		{result: activities.ReviewResult{Approved: true}},                              // the second rebuild's skill code review
		{result: activities.ReviewResult{Rebuild: true, Comments: conflictFinding(3)}}, // conflict 3 — the gate fires
		{result: activities.ReviewResult{Approved: true, SessionID: "judge-sess"}},     // the arbitration's binding approval
		{result: activities.ReviewResult{Approved: true}},                              // the skill's suite review — the approval path's chain
	}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Return(nil).Once()

	in := baseInput()
	in.ReviewSkillList = []string{"/suite"}
	env.ExecuteWorkflow(FeatureDevWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "wings/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name (the judge's approval finalized the run)", branch)
	}

	// The threshold: exactly one judge round, dispatched on the third
	// REBUILD verdict — the first two conflicts ride ordinary rebuild
	// rounds, no arbitration. The three test-review rounds precede it (the
	// third conflict's verdict is what summoned the judge), and only the
	// first two spent rebuild rounds.
	if len(judgeRounds(rev.inputs)) != 1 {
		t.Fatalf("judge dispatched %d times, want 1 (the judge answers the third REBUILD, never the first or second)", len(judgeRounds(rev.inputs)))
	}
	judgeAt := -1
	for i, ri := range rev.inputs {
		if ri.Role == activities.RoleJudge {
			judgeAt = i
			break
		}
	}
	conflicts := 0
	for _, ri := range rev.inputs[:judgeAt] {
		if ri.Role == activities.RoleTestReview {
			conflicts++
		}
	}
	if conflicts != 3 {
		t.Errorf("%d test-review rounds preceded the judge, want 3 (the gate arms on the third REBUILD verdict)", conflicts)
	}

	// The arbitration seat is its own fresh conversation (never resumed
	// from either reviewer), reads the dissenting finding and the green
	// suite's evidence, and carries no test-scope flag — the shared
	// APPROVED/CHANGES_REQUESTED/NEEDS_MAINTAINER vocabulary, no REBUILD.
	j := judgeRounds(rev.inputs)[0]
	if j.SessionID != "" {
		t.Errorf("judge SessionID = %q, want empty (the judge is fresh by contract, never resumed from a reviewer's session)", j.SessionID)
	}
	if j.TestsInScope {
		t.Error("judge TestsInScope = true, want false (the shared three-marker vocabulary, no REBUILD marker)")
	}
	if j.TestLogs != "ok" {
		t.Errorf("judge TestLogs = %q, want the green suite's logs — the same evidence a code review round receives", j.TestLogs)
	}
	if !strings.HasPrefix(j.Focus, "judge arbitration:") || !strings.Contains(j.Focus, "implement the feature") {
		t.Errorf("judge Focus = %q, want the arbitration framing over the run's task", j.Focus)
	}
	if !strings.Contains(j.AgentReply, conflictFinding(3)) {
		t.Errorf("judge AgentReply = %q, want the dissenting finding quoted under arbitration", j.AgentReply)
	}

	// Binding APPROVED: the judged conflict spent no rebuild round —
	// implement, tests, and the first two rebuilds only — and the approval
	// fell through the skill chain to finalize.
	if len(rec.inputs) != 4 {
		t.Errorf("agent ran %d times, want 4 (implement + tests + 2 rebuilds; the judged conflict spent no rebuild round)", len(rec.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowJudgeChangesRequestedRoutesDevFixRound pins the
// binding CHANGES_REQUESTED routing: the judge confirming a genuine defect
// hands its finding to exactly one dev fix round — not a rebuildRound (the
// rebuild counter does not move), not the tester — and the phase re-runs
// under the standing caps, closing on the fixed tree's approval.
func TestFeatureDevWorkflowJudgeChangesRequestedRoutesDevFixRound(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	judgeVerdict := activities.ReviewResult{Comments: "the handler genuinely drops the error path: guard the nil map before the retry"}
	rev := &reviewerRecorder{env: env, script: append(judgeScript(judgeVerdict),
		reviewStep{result: activities.ReviewResult{Approved: true}}, // the code gate re-check on the fixed tree
		reviewStep{result: activities.ReviewResult{Approved: true}}, // the test review closes the run
	)}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "wings/issue-42" {
		t.Errorf("workflow result = %q, want the preserved branch name (the fixed tree's approval finalized the run)", branch)
	}
	if len(judgeRounds(rev.inputs)) != 1 {
		t.Fatalf("judge dispatched %d times, want 1", len(judgeRounds(rev.inputs)))
	}

	// One binding dev fix round on the judge's finding: the fifth agent
	// round rides the dev role carrying the judge's comments — not the
	// test reviewer's dissent, and not a rebuild prompt.
	if len(rec.inputs) != 5 {
		t.Fatalf("agent ran %d times, want 5 (implement + tests + 2 rebuilds + 1 judge fix round)", len(rec.inputs))
	}
	fix := rec.inputs[4]
	if fix.Role != activities.RoleDev {
		t.Errorf("judge fix round Role = %q, want %q (the fix rides the dev session)", fix.Role, activities.RoleDev)
	}
	if !strings.Contains(fix.Prompt, "the handler genuinely drops the error path") {
		t.Errorf("judge fix prompt %q should carry the judge's finding", fix.Prompt)
	}
	if strings.Contains(fix.Prompt, conflictFinding(3)) {
		t.Errorf("judge fix prompt %q should carry the judge's ruling, not the test reviewer's dissent", fix.Prompt)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowJudgeNeedsMaintainerParks pins the park routing: a
// judge NEEDS_MAINTAINER verdict halts the run for maintainer input with
// the judge's comments in the park reason — no fix round, no rebuild round
// for the judged conflict, and the attempt's work preserved.
func TestFeatureDevWorkflowJudgeNeedsMaintainerParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	judgeVerdict := activities.ReviewResult{NeedsMaintainer: true, Comments: "the conflict is about the task's contract, not the code"}
	rev := &reviewerRecorder{env: env, script: judgeScript(judgeVerdict)}
	rev.record()

	stubTestPhase(env)
	var cleanupCount int
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { cleanupCount++ }).
		Return(nil).Once()

	// If the park regresses into a loop, the scripted chain would exhaust
	// and error — bound the test so the regression fails fast instead of
	// hanging until the go-test timeout.
	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from the judge arbitration parking the run")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"judge arbitration halted the run — the reviewer conflict cannot be resolved as stated",
		"the conflict is about the task's contract, not the code",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// No round answered the ruling: implement + tests + the two
	// under-threshold rebuilds only.
	if len(rec.inputs) != 4 {
		t.Errorf("agent ran %d times, want 4 (implement + tests + 2 rebuilds; the judged conflict spent no round)", len(rec.inputs))
	}
	if len(judgeRounds(rev.inputs)) != 1 {
		t.Errorf("judge dispatched %d times, want 1", len(judgeRounds(rev.inputs)))
	}
	if cleanupCount != 1 {
		t.Errorf("cleanup ran %d times, want 1 (the attempt's work is preserved for continue)", cleanupCount)
	}
	env.AssertExpectations(t)
}
