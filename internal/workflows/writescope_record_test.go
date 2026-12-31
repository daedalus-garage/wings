package workflows

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/daedalus-garage/wings/internal/activities"
)

// The run's write-scope violation record (pipelineRun.scopeViolations,
// maintainer ruling 2026-12-31): every VerifyWriteScopeActivity verify that
// flags round-attributable frozen-path writes or deletions appends one
// entry, and every reviewer round the run dispatches afterwards sees the
// rendered record in its focus — whether or not the violating round was
// reverted. The scenarios drive FeatureDevWorkflow through the existing
// scripted recorders (agent, reviewer, suite, changed-files, scope), the
// scope answers standing in for the diff matching exactly the way
// TestFeatureDevWorkflowRebuildEditScopeRoutesBack does.
//
// Reader map, each side sequence-tested per the pipeline-hardening rules:
//   - writer: enforceWriteScope (internal/workflows/writescope.go) — one
//     append per violating verify, before the route-back/park logic. The
//     route-back tests below sequence it: each violating verify lands its
//     own entry (TestFeatureDevWorkflowScopeRecordSurvivesCleanVerify,
//     TestFeatureDevWorkflowScopeRecordCarriesDeletions), and the
//     round-attributable baseline suppression keeps pre-existing work out
//     (TestFeatureDevWorkflowScopeRecordRidesTestReviewFocus).
//   - reader: review() (internal/workflows/run.go) — one render site on the
//     shared seam every reviewer seat dispatches through. Its sequence test
//     is TestFeatureDevWorkflowScopeRecordRidesEveryReviewerSeat (triage,
//     code, skill, and test-review seats in one run), and every pin here
//     that asserts a dispatched round's focus exercises the same reader.

// recordHeader is the first line of the block review() appends to a
// dispatched reviewer round's focus when the record is non-empty — the
// marker every "the record rode this round" assertion keys on.
const recordHeader = "Write-scope violations recorded during this run"

// assertRecordInFocus asserts one dispatched reviewer round's focus carries
// the record: the rendered block naming each violated path.
func assertRecordInFocus(t *testing.T, in activities.ReviewInput, paths ...string) {
	t.Helper()
	if !strings.Contains(in.Focus, recordHeader) {
		t.Fatalf("%s round focus %q should carry the write-scope violation record (missing %q)", in.Role, in.Focus, recordHeader)
	}
	for _, p := range paths {
		if !strings.Contains(in.Focus, p) {
			t.Errorf("%s round focus should name the violated path %s", in.Role, p)
		}
	}
}

// TestFeatureDevWorkflowScopeViolationRidesCodeReviewFocus pins the basic
// feed-forward: the implement round writes a frozen test file, the gate
// routes the round back, the revert lands, the run completes — and the code
// reviewer judging that work still sees the violation in its focus, the
// violated path named and the entry attributed to the round that wrote it,
// framed as fixed-or-not history rather than a verdict instruction. The
// test-review seat rides the same record.
func TestFeatureDevWorkflowScopeViolationRidesCodeReviewFocus(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "reverted the test file", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}, {Approved: true}}}
	rev.record()

	stubTestPhase(env)

	// The per-round baselines: a clean worktree ahead of the implement
	// round, the round's production write ahead of the tests round.
	cf := &changedFilesRecorder{env: env, script: []changedFilesStep{
		{paths: []string{}},
		{paths: []string{"internal/handler.go"}},
	}}
	cf.record()

	scope := &scopeScriptRecorder{env: env, script: []activities.ScopeResult{
		// The implement round wrote a NEW test file — not in the round's
		// baseline — and the dev round's frozen policy flags it.
		{Violations: []string{"internal/handler_test.go: frozen path — this flow may not change it"}},
		// The route-back round reverted.
		{},
		// The tests round stays inside its allowed set.
		{},
	}}
	scope.record()

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "wings/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	// The sequence: implement, the route-back revert, tests — three verifies
	// for the three scripted answers, and both reviewer gates completed.
	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (implement, route-back revert, tests)", len(rec.inputs))
	}
	if len(scope.inputs) != 3 {
		t.Errorf("scope check ran %d times, want 3 (implement, route-back, tests)", len(scope.inputs))
	}
	if len(rev.inputs) != 2 {
		t.Fatalf("reviewer ran %d times, want 2 (code gate, test review)", len(rev.inputs))
	}
	code := rev.inputs[0]
	if code.Role != activities.RoleDevReview {
		t.Errorf("first reviewer round Role = %q, want the code gate", code.Role)
	}
	assertRecordInFocus(t, code, "internal/handler_test.go")
	if !strings.Contains(code.Focus, "implement (dev round)") {
		t.Errorf("code review focus should attribute the entry to the stage and role that wrote it: %q", code.Focus)
	}
	if !strings.Contains(code.Focus, "may have since been reverted") {
		t.Errorf("code review focus should present the record as fixed-or-not history: %q", code.Focus)
	}
	if strings.Contains(code.Focus, "CHANGES_REQUESTED") {
		t.Errorf("code review focus should carry the record as context, not instruct a verdict: %q", code.Focus)
	}
	assertRecordInFocus(t, rev.inputs[1], "internal/handler_test.go")
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowScopeRecordSurvivesCleanVerify pins the record's
// append-only contract: two consecutive violating verifies (two route-back
// iterations, one entry each), then the revert lands and the clean verify
// resets the route-back counter — never the record. Both reviewer rounds
// still carry both entries, in verify order.
func TestFeatureDevWorkflowScopeRecordSurvivesCleanVerify(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "still editing tests", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "reverted the test files", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}, {Approved: true}}}
	rev.record()

	stubTestPhase(env)

	cf := &changedFilesRecorder{env: env, script: []changedFilesStep{
		{paths: []string{}},
		{paths: []string{"internal/handler.go"}},
	}}
	cf.record()

	scope := &scopeScriptRecorder{env: env, script: []activities.ScopeResult{
		// The implement round wrote a frozen test file.
		{Violations: []string{"internal/handler_test.go: frozen path — this flow may not change it"}},
		// The first route-back wrote a different one — a fresh violating
		// set, its own entry.
		{Violations: []string{"internal/other_test.go: frozen path — this flow may not change it"}},
		// The second route-back reverted.
		{},
		// The tests round stays inside its allowed set.
		{},
	}}
	scope.record()

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	// The sequence: implement, two route-backs, tests — four verifies.
	if len(rec.inputs) != 4 {
		t.Fatalf("agent ran %d times, want 4 (implement, two route-backs, tests)", len(rec.inputs))
	}
	if len(scope.inputs) != 4 {
		t.Errorf("scope check ran %d times, want 4 (implement, both route-backs, tests)", len(scope.inputs))
	}
	if len(rev.inputs) != 2 {
		t.Fatalf("reviewer ran %d times, want 2 (code gate, test review)", len(rev.inputs))
	}
	code := rev.inputs[0]
	assertRecordInFocus(t, code, "internal/handler_test.go", "internal/other_test.go")
	// One entry per violating verify — the record accumulates, it never
	// overwrites.
	if got := strings.Count(code.Focus, "\n- "); got != 2 {
		t.Errorf("record block carried %d entries, want one per violating verify (2): %q", got, code.Focus)
	}
	// Entry order is verify order: the first violation's path precedes the
	// second's.
	if i, j := strings.Index(code.Focus, "internal/handler_test.go"), strings.Index(code.Focus, "internal/other_test.go"); i > j {
		t.Errorf("record entries out of verify order: the first violation's path first surfaces at %d, the second's at %d", i, j)
	}
	// The clean verify between the second violation and the review never
	// cleared the record — the reverted violations stay on it.
	assertRecordInFocus(t, rev.inputs[1], "internal/handler_test.go", "internal/other_test.go")
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowCleanRunCarriesNoRecord pins the null case: no
// round violates anywhere, every verify comes back clean, and no reviewer
// round's focus carries a record block.
func TestFeatureDevWorkflowCleanRunCarriesNoRecord(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}, {Approved: true}}}
	rev.record()

	stubTestPhase(env)

	cf := &changedFilesRecorder{env: env, script: []changedFilesStep{
		{paths: []string{}},
		{paths: []string{"internal/handler.go"}},
	}}
	cf.record()

	scope := &scopeScriptRecorder{env: env, script: []activities.ScopeResult{
		{},
		{},
	}}
	scope.record()

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	// The run dispatched both reviewer gates and both scope checks came back
	// clean — the absence below is a checked absence, not an unchecked gate.
	if len(rev.inputs) != 2 {
		t.Fatalf("reviewer ran %d times, want 2 (code gate, test review)", len(rev.inputs))
	}
	if len(scope.inputs) != 2 {
		t.Errorf("scope check ran %d times, want 2 (implement, tests)", len(scope.inputs))
	}
	for _, in := range rev.inputs {
		if strings.Contains(in.Focus, recordHeader) {
			t.Errorf("%s round focus carries a violation record on a clean run: %q", in.Role, in.Focus)
		}
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowScopeRecordRidesTestReviewFocus pins the tester
// face: a tests-fix round (the TEST_DEFECT route) writes production code,
// the gate routes it back, the revert lands, and the test reviewer — the
// seat whose implementer violated — still sees the record in its focus. The
// tests round's pre-existing production write is suppressed by that round's
// baseline and never enters the record: the append counts this round's
// writes only.
func TestFeatureDevWorkflowScopeRecordRidesTestReviewFocus(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}},
		{result: activities.AgentRunResult{Text: "updated the tests and tweaked internal/config.go", SessionID: "test-s1"}},
		{result: activities.AgentRunResult{Text: "reverted the production file", SessionID: "test-s1"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{TriageVerdict: "TEST_DEFECT"},
		{Approved: true},
		{Approved: true},
	}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline, the entry red classified TEST_DEFECT, then
	// the reverted fix round goes green.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestStale"}},
	}

	cf := &changedFilesRecorder{env: env, script: []changedFilesStep{
		{paths: []string{}},
		{paths: []string{"internal/handler.go"}},
		{paths: []string{"internal/handler.go", "internal/handler_test.go"}},
	}}
	cf.record()

	scope := &scopeScriptRecorder{env: env, script: []activities.ScopeResult{
		// The implement round's production write matches no allowed policy.
		{},
		// The tests round: the tester's allowed policy flags the implement
		// round's production file — the workflow filters it as the round's
		// pre-existing baseline, so it never enters the record.
		{Violations: []string{"internal/handler.go: outside this flow's allowed paths"}},
		// The tests-fix round wrote a NEW production file — not in the
		// round's baseline — and that is the entry the record carries.
		{Violations: []string{"internal/config.go: outside this flow's allowed paths"}},
		// The route-back round reverted.
		{},
	}}
	scope.record()

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	// The sequence: implement, tests, the violating tests-fix, the route-back
	// revert; the reviewer seats triage, code gate, test review.
	if len(rec.inputs) != 4 {
		t.Fatalf("agent ran %d times, want 4 (implement, tests, tests-fix, route-back revert)", len(rec.inputs))
	}
	if len(scope.inputs) != 4 {
		t.Errorf("scope check ran %d times, want 4 (implement, tests, tests-fix, route-back)", len(scope.inputs))
	}
	if len(rev.inputs) != 3 {
		t.Fatalf("reviewer ran %d times, want 3 (triage, code gate, test review)", len(rev.inputs))
	}
	if rev.inputs[0].Role != activities.RoleTriage {
		t.Errorf("first reviewer round Role = %q, want the entry classification", rev.inputs[0].Role)
	}
	testReview := rev.inputs[2]
	if testReview.Role != activities.RoleTestReview {
		t.Errorf("last reviewer round Role = %q, want the test review", testReview.Role)
	}
	assertRecordInFocus(t, testReview, "internal/config.go")
	if !strings.Contains(testReview.Focus, "tests-fix (test round)") {
		t.Errorf("test review focus should attribute the entry to the tests-fix round that wrote it: %q", testReview.Focus)
	}
	// The baseline-suppressed tests round never entered the record: the
	// pre-existing production write is not this round's write.
	if strings.Contains(testReview.Focus, "tests (test round)") {
		t.Errorf("test review focus should not carry the baseline-suppressed tests round as a record entry: %q", testReview.Focus)
	}
	if got := strings.Count(testReview.Focus, "\n- "); got != 1 {
		t.Errorf("record block carried %d entries, want exactly the tests-fix entry (1): %q", got, testReview.Focus)
	}
	// The code gate rides the same record — the seam renders for every seat.
	assertRecordInFocus(t, rev.inputs[1], "internal/config.go")
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowScopeRecordCarriesDeletions pins the Deletions
// face: a dev round that removes a frozen test file — the removal that
// surfaces in the before-listing comparison, not the diff — produces a
// record entry carrying the deletion string, and the reviewer focus names
// the deleted path.
func TestFeatureDevWorkflowScopeRecordCarriesDeletions(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "restored the deleted test file", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}, {Approved: true}}}
	rev.record()

	stubTestPhase(env)

	// The per-round baselines: a clean worktree ahead of the implement
	// round, the round's production write ahead of the tests round.
	cf := &changedFilesRecorder{env: env, script: []changedFilesStep{
		{paths: []string{}},
		{paths: []string{"internal/handler.go"}},
	}}
	cf.record()

	scope := &scopeScriptRecorder{env: env, script: []activities.ScopeResult{
		// The implement round deleted a frozen test file — the deletion
		// rides the activity's before-listing comparison (the scripted
		// answer stands in for it here, the same as every scope scripting
		// above), and Deletions bypass the workflow's baseline filter:
		// the removal is this round's write by construction.
		{Deletions: []string{"internal/handler_test.go: deleted during the round — frozen path — this flow may not change it"}},
		// The route-back round restored it.
		{},
		// The tests round stays inside its allowed set.
		{},
	}}
	scope.record()

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (implement, route-back restore, tests)", len(rec.inputs))
	}
	if len(scope.inputs) != 3 {
		t.Errorf("scope check ran %d times, want 3 (implement, route-back, tests)", len(scope.inputs))
	}
	if len(rev.inputs) != 2 {
		t.Fatalf("reviewer ran %d times, want 2 (code gate, test review)", len(rev.inputs))
	}
	code := rev.inputs[0]
	assertRecordInFocus(t, code, "internal/handler_test.go")
	if !strings.Contains(code.Focus, "implement (dev round)") {
		t.Errorf("code review focus should attribute the entry to the stage and role that wrote it: %q", code.Focus)
	}
	if !strings.Contains(code.Focus, "deleted during the round") {
		t.Errorf("code review focus should carry the deletion string, not just the path: %q", code.Focus)
	}
	// The deletion routed the round back through the same violating set the
	// record entry was appended from — the directive named it too.
	if !strings.Contains(rec.inputs[1].Prompt, "internal/handler_test.go") {
		t.Errorf("route-back prompt %q should name the deleted path", rec.inputs[1].Prompt)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowScopeRecordRidesEveryReviewerSeat pins the reader
// seam's uniformity — the sequence test of the reader map's reader:
// review() renders the record into every reviewer round it dispatches. One
// run whose implement round violated dispatches the triage seat (the entry
// red's classification), the code gate's default and skill seats, and the
// test review's default and skill seats — all five dispatched rounds' focus
// carries the record, naming the violated path. The unchanged-diff swift
// path never enters the picture: every seat approves on its first round.
func TestFeatureDevWorkflowScopeRecordRidesEveryReviewerSeat(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "reverted the test file", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}},
		{result: activities.AgentRunResult{Text: "updated the stale test", SessionID: "test-s1"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{TriageVerdict: "TEST_DEFECT"},
		{Approved: true},
		{Approved: true},
		{Approved: true},
		{Approved: true},
	}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline, the entry red classified TEST_DEFECT, then
	// every later execution green.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestStale"}},
	}

	cf := &changedFilesRecorder{env: env, script: []changedFilesStep{
		{paths: []string{}},
		{paths: []string{"internal/handler.go"}},
		{paths: []string{"internal/handler.go", "internal/handler_test.go"}},
	}}
	cf.record()

	scope := &scopeScriptRecorder{env: env, script: []activities.ScopeResult{
		// The implement round wrote a NEW test file — the record's entry.
		{Violations: []string{"internal/handler_test.go: frozen path — this flow may not change it"}},
		// The route-back round reverted.
		{},
		// The tests round: the implement round's production file is
		// pre-existing work the baseline filters.
		{Violations: []string{"internal/handler.go: outside this flow's allowed paths"}},
		// The tests-fix round stays inside its allowed set.
		{},
	}}
	scope.record()

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.SetTestTimeout(30 * time.Second)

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
	// The sequence: implement, route-back revert, tests, tests-fix; the
	// dispatched seats in order: triage, code gate (default, skill), test
	// review (default, skill).
	if len(rec.inputs) != 4 {
		t.Fatalf("agent ran %d times, want 4 (implement, route-back revert, tests, tests-fix)", len(rec.inputs))
	}
	if len(rev.inputs) != 5 {
		t.Fatalf("reviewer ran %d times, want 5 (triage, code gate default and skill, test review default and skill)", len(rev.inputs))
	}
	wantRoles := []activities.SessionRole{
		activities.RoleTriage,
		activities.RoleDevReview, activities.RoleDevReview,
		activities.RoleTestReview, activities.RoleTestReview,
	}
	for i, want := range wantRoles {
		if got := rev.inputs[i].Role; got != want {
			t.Errorf("reviewer round %d Role = %q, want %q", i, got, want)
		}
	}
	if got := rev.inputs[1].SkillEntry; got != "" {
		t.Errorf("code gate default seat SkillEntry = %q, want empty", got)
	}
	if got := rev.inputs[2].SkillEntry; got != "/suite" {
		t.Errorf("code gate skill seat SkillEntry = %q, want the skill's entry", got)
	}
	if got := rev.inputs[3].SkillEntry; got != "" {
		t.Errorf("test review default seat SkillEntry = %q, want empty", got)
	}
	if got := rev.inputs[4].SkillEntry; got != "/suite" {
		t.Errorf("test review skill seat SkillEntry = %q, want the skill's entry", got)
	}
	for _, ri := range rev.inputs {
		assertRecordInFocus(t, ri, "internal/handler_test.go")
	}
	env.AssertExpectations(t)
}
