package workflows

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/testsuite"

	"github.com/daedalus-garage/wings/internal/activities"
)

// The typed triage verdict suite (triage.md's TEST_DEFECT /
// IMPLEMENTATION_DEFECT / INFRA_FAILURE / MAINTAINER_REQUIRED contract) and
// the two structural guards around it: the MISROUTED_PHASE no-progress
// circuit breaker (misroute.go) and the phase write-scope gate
// (writescope.go). The sequence tests drive FeatureDevWorkflow through
// scripted agent, reviewer, suite, and scope outcomes — the typed verdicts
// arrive as the reviewer stubs' parsed form (TriageVerdict plus the
// standing booleans parseReviewVerdict derives, TestParseReviewVerdict
// pinning that mapping), so the pins here are the workflow's routing, not
// the parse.

var (
	errChangedStub = errors.New("changed files is not scripted in this test")
	errDigestStub  = errors.New("production diff digest is not scripted in this test")
)

// changedFilesStep is one scripted changed-path capture: the baseline the
// phase write-scope gate measures a round's delta against, or an error for
// the fail-open capture (a failed listing leaves the round's scope
// unchecked).
type changedFilesStep struct {
	paths []string
	err   error
}

// changedFilesRecorder captures every ChangedFilesActivity call — the
// per-round baseline capture the phase write-scope gate dispatches before
// an agent round — and plays its script in order before falling back to a
// failed capture.
type changedFilesRecorder struct {
	env    *testsuite.TestWorkflowEnvironment
	inputs []string
	script []changedFilesStep
}

func (r *changedFilesRecorder) record() {
	r.env.OnActivity(activities.ChangedFilesActivity, mock.Anything, mock.Anything).Maybe().
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(string); ok {
					r.inputs = append(r.inputs, in)
				}
			}
		}).
		Return(func(ctx context.Context, worktreePath string) ([]string, error) {
			if len(r.script) > 0 {
				step := r.script[0]
				r.script = r.script[1:]
				return step.paths, step.err
			}
			return nil, errChangedStub
		})
}

// scopeScriptRecorder captures every VerifyWriteScopeActivity call — the
// phase write-scope gate's structural check — and plays its scripted
// ScopeResults in order before falling back to a clean result. The scripted
// answers stand in for the diff matching (scope_test.go pins the activity's
// own contract); the route-back decision — violations minus the round's
// baseline — is the workflow's, and the pins here exercise exactly that.
type scopeScriptRecorder struct {
	env    *testsuite.TestWorkflowEnvironment
	inputs []activities.ScopeCheckInput
	script []activities.ScopeResult
}

func (r *scopeScriptRecorder) record() {
	r.env.OnActivity(activities.VerifyWriteScopeActivity, mock.Anything, mock.Anything).Maybe().
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.ScopeCheckInput); ok {
					r.inputs = append(r.inputs, in)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.ScopeCheckInput) (activities.ScopeResult, error) {
			if len(r.script) > 0 {
				step := r.script[0]
				r.script = r.script[1:]
				return step, nil
			}
			return activities.ScopeResult{}, nil
		})
}

// prodDigestRecorder captures every ProductionDiffDigestActivity call —
// the MISROUTED_PHASE breaker's per-red-round production-diff capture — and
// plays its script in order before falling back to a failed capture (the
// no-evidence posture: a failed digest resets the breaker, never a match).
type prodDigestRecorder struct {
	env    *testsuite.TestWorkflowEnvironment
	inputs []activities.ProdDiffDigestInput
	script []digestStep
}

func (r *prodDigestRecorder) record() {
	r.env.OnActivity(activities.ProductionDiffDigestActivity, mock.Anything, mock.Anything).Maybe().
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.ProdDiffDigestInput); ok {
					r.inputs = append(r.inputs, in)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.ProdDiffDigestInput) (string, error) {
			if len(r.script) > 0 {
				step := r.script[0]
				r.script = r.script[1:]
				return step.digest, step.err
			}
			return "", errDigestStub
		})
}

// TestFeatureDevWorkflowMisrouteBreakerParks pins the no-progress circuit
// breaker: the same failure signature across two red rounds with no
// production diff between them parks the run as MISROUTED_PHASE instead of
// relaunching the same phase a third time — wherever the reds surface, the
// classified entry red being the first half of the pair here. The signature
// is the failing-test inventory, order-normalized: red two names the same
// failures in the opposite order (and different noise) and still trips,
// while a moved production digest buys the loop its next life — the
// relevant-production-diff half of the trip. The parked run preserves the
// attempt's work (cleanup, no finalize) like every park.
func TestFeatureDevWorkflowMisrouteBreakerParks(t *testing.T) {
	t.Run("same failure signature twice with no production diff parks as MISROUTED_PHASE", func(t *testing.T) {
		env := newTestEnv(t)
		env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
			Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

		rec := &agentRecorder{env: env, script: []agentStep{
			{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
			{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}},
			{result: activities.AgentRunResult{Text: "updated the stale test", SessionID: "test-s1"}},
		}}
		rec.record()
		// The entry classification rides the typed verdict the tester's way
		// (TEST_DEFECT — the tester's changes-requested route); the breaker
		// trips on the second red before anything else spends a round on it.
		rev := &reviewerRecorder{env: env, script: []reviewStep{
			{result: activities.ReviewResult{TriageVerdict: "TEST_DEFECT"}},
		}, stub: []activities.ReviewResult{{Approved: true}}}
		rev.record()

		_, suiteRec := stubTestPhase(env)
		// Green preflight baseline, then two red rounds naming the same
		// failures — in opposite orders, with different noise: the signature
		// is the failure inventory, not the output bytes.
		suiteRec.script = []suiteStep{
			{result: activities.TestResult{Passed: true, Logs: "ok"}},
			{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestA\n--- FAIL: TestB\noutput text round 1"}},
			{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestB\n--- FAIL: TestA\noutput text round 2"}},
		}

		// The breaker captures the production diff once per red round, both
		// times over the same unchanged tree.
		digest := &prodDigestRecorder{env: env, script: []digestStep{
			{digest: "prod-digest-1"},
			{digest: "prod-digest-1"},
		}}
		digest.record()

		var cleanupCount int
		env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
			Run(func(args mock.Arguments) { cleanupCount++ }).
			Return(nil).Once()

		// If the breaker regresses, the repeating green default feeds the
		// loop to completion — bound the test so a regression fails fast
		// instead of hanging until the go-test timeout.
		env.SetTestTimeout(30 * time.Second)

		env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

		err := env.GetWorkflowError()
		if err == nil {
			t.Fatal("want workflow error from the MISROUTED_PHASE breaker parking the run")
		}
		for _, want := range []string{
			ErrAwaitingMaintainer.Error(),
			"MISROUTED_PHASE",
			"the same failure signature repeated across two red rounds with no production diff",
			"--- FAIL: TestA",
			"--- FAIL: TestB",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		// Agent rounds: implement, tests, and the entry red's one fix round
		// — the park precedes any relaunch of the second red.
		if len(rec.inputs) != 3 {
			t.Errorf("agent ran %d times, want 3 (implement, tests, one tests-fix; none after the park)", len(rec.inputs))
		}
		if len(rev.inputs) != 1 {
			t.Errorf("reviewer ran %d times, want 1 (the entry classification only)", len(rev.inputs))
		}
		if len(suiteRec.runs) != 3 {
			t.Errorf("suite ran %d times, want 3 (baseline and the two red rounds)", len(suiteRec.runs))
		}
		if len(digest.inputs) != 2 {
			t.Errorf("breaker captured the production digest %d times, want 2 (one per red round)", len(digest.inputs))
		}
		if cleanupCount != 1 {
			t.Errorf("cleanup ran %d times, want 1 (the attempt's work is preserved for continue)", cleanupCount)
		}
		env.AssertExpectations(t)
	})

	t.Run("a production diff between the reds buys the loop its next life", func(t *testing.T) {
		env := newTestEnv(t)
		env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
			Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

		rec := &agentRecorder{env: env, script: []agentStep{
			{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
			{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}},
			{result: activities.AgentRunResult{Text: "updated the stale test", SessionID: "test-s1"}},
			{result: activities.AgentRunResult{Text: "moved the assertion", SessionID: "test-s1"}},
		}}
		rec.record()
		rev := &reviewerRecorder{env: env, script: []reviewStep{
			{result: activities.ReviewResult{
				TriageVerdict: "TEST_DEFECT",
				Comments:      "TestStale is allowed to fail: update it to the renamed handler.",
			}},
		}, stub: []activities.ReviewResult{{Approved: true}}}
		rev.record()

		_, suiteRec := stubTestPhase(env)
		// Same failure inventory both rounds — the signature matches; the
		// production diff moved between them, and that is the discriminator.
		suiteRec.script = []suiteStep{
			{result: activities.TestResult{Passed: true, Logs: "ok"}},
			{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestReal"}},
			{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestReal"}},
		}

		digest := &prodDigestRecorder{env: env, script: []digestStep{
			{digest: "prod-digest-1"},
			{digest: "prod-digest-2"},
		}}
		digest.record()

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
		// The typed verdict's directives rode the tester's fix round (the
		// TEST_DEFECT route), and the second red spent one more tester round
		// instead of parking: the loop got its next life.
		if len(rec.inputs) != 4 {
			t.Errorf("agent ran %d times, want 4 (implement, tests, two tests-fix rounds)", len(rec.inputs))
		}
		if got := rec.inputs[2].Role; got != activities.RoleTest {
			t.Errorf("entry route round Role = %q, want %q (TEST_DEFECT rides the tester's fix round)", got, activities.RoleTest)
		}
		if !strings.Contains(rec.inputs[2].Prompt, "TestStale is allowed to fail") {
			t.Errorf("fix prompt %q should carry the typed classification's move-forward-green directives", rec.inputs[2].Prompt)
		}
		if len(rev.inputs) != 3 {
			t.Errorf("reviewer ran %d times, want 3 (triage, code gate, test review)", len(rev.inputs))
		}
		if len(suiteRec.runs) != 5 {
			t.Errorf("suite ran %d times, want 5 (baseline, the two red rounds, the fixed round, the code gate's own re-validation)", len(suiteRec.runs))
		}
		if len(digest.inputs) != 2 {
			t.Errorf("breaker captured the production digest %d times, want 2 (one per red round)", len(digest.inputs))
		}
		env.AssertExpectations(t)
	})
}

// TestFeatureDevWorkflowTriageInfraFailureRecovers pins the one typed
// verdict with no standing route: INFRA_FAILURE — the suite never judged
// the change — takes the provider/worker recovery posture and the loop
// re-runs the suite, with no dev or tester round spent on the infra red.
// The recovery re-entry does not re-arm the classification gate: the next
// red rides the ungated post-entry path (the tester), one classification
// round total. The suite surviving recovery and going green completes the
// run through both reviews.
func TestFeatureDevWorkflowTriageInfraFailureRecovers(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}},
		{result: activities.AgentRunResult{Text: "updated the test", SessionID: "test-s1"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{TriageVerdict: "INFRA_FAILURE"}},
	}, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline; the entry red is infra-caused (no failure
	// inventory — an infra face no source-level failure could produce);
	// the recovery re-run lands a real red, which rides the ungated path;
	// the fixed round goes green.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "suite runner crashed: exit 137"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestReal"}},
	}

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
	// The infra red spent no round: implement and tests are the only rounds
	// ahead of it, and the third is the second red's tester fix round — no
	// dev round after the implementation, no rebuild, no park.
	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (implement, tests, one tests-fix)", len(rec.inputs))
	}
	if got := rec.inputs[0].Role; got != activities.RoleDev {
		t.Errorf("first round Role = %q, want %q", got, activities.RoleDev)
	}
	if got := rec.inputs[2].Role; got != activities.RoleTest {
		t.Errorf("post-recovery red's round Role = %q, want %q (the ungated tester path)", got, activities.RoleTest)
	}
	// One classification round total: the recovery re-entry did not re-arm
	// the gate, so the second red re-classified nothing.
	if len(rev.inputs) != 3 {
		t.Fatalf("reviewer ran %d times, want 3 (triage, code gate, test review)", len(rev.inputs))
	}
	if got := rev.inputs[0].Role; got != activities.RoleTriage {
		t.Errorf("first review Role = %q, want %q", got, activities.RoleTriage)
	}
	if got := rev.inputs[1].Role; got != activities.RoleDevReview {
		t.Errorf("second review Role = %q, want %q (no second classification)", got, activities.RoleDevReview)
	}
	if len(suiteRec.runs) != 5 {
		t.Errorf("suite ran %d times, want 5 (baseline, the infra red, the recovery re-run, the fixed round, the code gate's own re-validation)", len(suiteRec.runs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowTriageMaintainerRequiredParks pins the typed
// MAINTAINER_REQUIRED verdict at the entry gate: the classification round's
// maintainer halt parks the run for a maintainer instead of handing the red
// to the tester or dev. MAINTAINER_REQUIRED is the one typed verdict whose
// standing route is the park itself (it sets NeedsMaintainer), so no fix
// round, no rebuild, and no recovery ride it — the breaker never even gets a
// second red to compare.
func TestFeatureDevWorkflowTriageMaintainerRequiredParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		// The standing booleans mirror the parse mapping (agentstream.go
		// parseReviewVerdict): MAINTAINER_REQUIRED arrives at the workflow
		// already mapped onto NeedsMaintainer, exactly as a real
		// RunJailedReviewerActivity output does.
		{result: activities.ReviewResult{TriageVerdict: "MAINTAINER_REQUIRED", NeedsMaintainer: true, Comments: "the intent is stated nowhere"}},
	}, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline, then the entry red the classification
	// judges maintainer-owned.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestReal"}},
	}

	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from the MAINTAINER_REQUIRED park")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"test-phase entry classification halted the run",
		"the intent is stated nowhere",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// No tester fix round: the maintainer park precedes any phase-2 round
	// past entry. Implement and tests ran, then the entry classification.
	if len(rec.inputs) != 2 {
		t.Errorf("agent ran %d times, want 2 (implement, tests; no fix round after the park)", len(rec.inputs))
	}
	if got := rec.inputs[0].Role; got != activities.RoleDev {
		t.Errorf("first round Role = %q, want %q", got, activities.RoleDev)
	}
	if got := rec.inputs[1].Role; got != activities.RoleTest {
		t.Errorf("second round Role = %q, want %q", got, activities.RoleTest)
	}
	// Exactly one classification round: the triage round. There is no code
	// gate review (the run never reaches a green suite to review) and no
	// hand-off review ("stub agent output" is not a test-only hand-off).
	if len(rev.inputs) != 1 || rev.inputs[0].Role != activities.RoleTriage {
		t.Errorf("reviewer inputs = %+v, want exactly the one triage round", rev.inputs)
	}
	if len(suiteRec.runs) != 2 {
		t.Errorf("suite ran %d times, want 2 (baseline and the entry red)", len(suiteRec.runs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowRebuildEditScopeRoutesBack pins the dev direction
// of the phase write scope: a rebuild round (the triage
// IMPLEMENTATION_DEFECT route's dev round) that writes a test file routes
// back into its own session with the CHANGES_REQUESTED directive — the
// offending path named, the revert demanded — instead of the suite
// re-validating the crossed scope. A pre-existing test file (the tester's
// earlier round) is never re-flagged: the delta against the round's
// baseline is what the gate judges. The reverted retry completes the run
// through both reviews.
func TestFeatureDevWorkflowRebuildEditScopeRoutesBack(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}},
		{result: activities.AgentRunResult{Text: "rebuilt the handler and added handler_extra_test.go", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "reverted the test file", SessionID: "dev-s1"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{
			TriageVerdict: "IMPLEMENTATION_DEFECT",
			Rebuild:       true,
			Comments:      "TestReal is not allowed: the handler drops the error path — rebuild the implementation.",
		}},
	}, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline, the entry red classified
	// IMPLEMENTATION_DEFECT, then the reverted rebuild goes green.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestReal"}},
	}

	// The per-round baselines: a clean worktree ahead of the implement
	// round, the implement round's production write ahead of the tests
	// round, both phases' writes ahead of the rebuild.
	cf := &changedFilesRecorder{env: env, script: []changedFilesStep{
		{paths: []string{}},
		{paths: []string{"internal/handler.go"}},
		{paths: []string{"internal/handler.go", "internal/handler_test.go"}},
	}}
	cf.record()

	scope := &scopeScriptRecorder{env: env, script: []activities.ScopeResult{
		// The implement round's production write matches no frozen pattern.
		{},
		// The tests round: the tester's allowed policy flags the production
		// file — the workflow filters it as the round's pre-existing
		// baseline.
		{Violations: []string{"internal/handler.go: outside this flow's allowed paths"}},
		// The rebuild wrote a NEW test file — not in the round's baseline —
		// and the dev round's frozen policy flags it alongside the tester's
		// pre-existing test file, which the round's baseline must filter.
		{Violations: []string{
			"internal/handler_test.go: frozen path — this flow may not change it",
			"internal/handler_extra_test.go: frozen path — this flow may not change it",
		}},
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
	if branch != "wings/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	// Agent rounds: implement, tests, the violating rebuild, the route-back
	// retry — the route-back ran before the suite re-validated anything.
	if len(rec.inputs) != 4 {
		t.Fatalf("agent ran %d times, want 4 (implement, tests, rebuild, route-back retry)", len(rec.inputs))
	}
	retry := rec.inputs[3]
	if got := retry.Role; got != activities.RoleDev {
		t.Errorf("route-back round Role = %q, want %q (the violating round rides back into its own session)", got, activities.RoleDev)
	}
	if retry.SessionID != "dev-s1" {
		t.Errorf("route-back round SessionID = %q, want the dev session resumed", retry.SessionID)
	}
	for _, want := range []string{"CHANGES_REQUESTED", "edited test files", "internal/handler_extra_test.go"} {
		if !strings.Contains(retry.Prompt, want) {
			t.Errorf("route-back prompt %q should contain %q", retry.Prompt, want)
		}
	}
	// The delta rule: the tester's pre-existing test file is not this
	// round's write and must not ride the directive.
	if strings.Contains(retry.Prompt, "internal/handler_test.go") {
		t.Errorf("route-back prompt %q should not flag the pre-existing test file", retry.Prompt)
	}
	// The scope checks: the rebuild ran under the dev policy (the test-file
	// set frozen), the tests round under the tester's (only test files
	// allowed) — the role selects the direction.
	if len(scope.inputs) != 4 {
		t.Fatalf("scope check ran %d times, want 4 (implement, tests, rebuild, route-back)", len(scope.inputs))
	}
	if len(scope.inputs[2].Frozen) == 0 || len(scope.inputs[2].Allowed) != 0 {
		t.Errorf("rebuild scope check Frozen/Allowed = %v/%v, want the dev direction (test files frozen, nothing allowed-listed)", scope.inputs[2].Frozen, scope.inputs[2].Allowed)
	}
	if len(scope.inputs[1].Allowed) == 0 || len(scope.inputs[1].Frozen) != 0 {
		t.Errorf("tests round scope check Allowed/Frozen = %v/%v, want the tester direction (test files allowed, nothing frozen)", scope.inputs[1].Allowed, scope.inputs[1].Frozen)
	}
	if len(cf.inputs) != 3 {
		t.Errorf("baseline capture ran %d times, want 3 (one per scoped round: implement, tests, rebuild)", len(cf.inputs))
	}
	// Reviewer rounds: triage, code gate, test review — the reverted retry
	// completed both gates.
	if len(rev.inputs) != 3 {
		t.Errorf("reviewer ran %d times, want 3 (triage, code gate, test review)", len(rev.inputs))
	}
	if len(suiteRec.runs) != 4 {
		t.Errorf("suite ran %d times, want 4 (baseline, the entry red, the reverted rebuild, the code gate's own re-validation)", len(suiteRec.runs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowTestFixEditScopeRoutesBack pins the tester
// direction of the phase write scope: a tests-fix round (the typed
// TEST_DEFECT route's tester round) that writes production code routes back
// into its own session with the CHANGES_REQUESTED directive — the offending
// path named, the revert demanded, and the escalation hand-off offered as
// the route a genuinely-needed production change must take instead. The
// implement round's pre-existing production file is never re-flagged. The
// reverted retry completes the run through both reviews.
func TestFeatureDevWorkflowTestFixEditScopeRoutesBack(t *testing.T) {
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
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{
			TriageVerdict: "TEST_DEFECT",
			Comments:      "TestStale is allowed to fail: update it to the renamed handler.",
		}},
	}, stub: []activities.ReviewResult{{Approved: true}}}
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
		{},
		{Violations: []string{"internal/handler.go: outside this flow's allowed paths"}},
		// The fix round wrote a NEW production file — not in the round's
		// baseline — outside the tester's allowed set; the implement round's
		// production file is pre-existing work the delta filters.
		{Violations: []string{
			"internal/handler.go: outside this flow's allowed paths",
			"internal/config.go: outside this flow's allowed paths",
		}},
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
	if len(rec.inputs) != 4 {
		t.Fatalf("agent ran %d times, want 4 (implement, tests, violating tests-fix, route-back retry)", len(rec.inputs))
	}
	retry := rec.inputs[3]
	if got := retry.Role; got != activities.RoleTest {
		t.Errorf("route-back round Role = %q, want %q (the violating round rides back into its own session)", got, activities.RoleTest)
	}
	if retry.SessionID != "test-s1" {
		t.Errorf("route-back round SessionID = %q, want the test session resumed", retry.SessionID)
	}
	for _, want := range []string{"CHANGES_REQUESTED", "edited production code", "internal/config.go", "TEST-ESCALATION HANDOFF"} {
		if !strings.Contains(retry.Prompt, want) {
			t.Errorf("route-back prompt %q should contain %q", retry.Prompt, want)
		}
	}
	// The delta rule: the implement round's production file is pre-existing
	// work, not this round's write.
	if strings.Contains(retry.Prompt, "internal/handler.go") {
		t.Errorf("route-back prompt %q should not flag the pre-existing production file", retry.Prompt)
	}
	if len(scope.inputs) != 4 {
		t.Fatalf("scope check ran %d times, want 4 (implement, tests, tests-fix, route-back)", len(scope.inputs))
	}
	if len(scope.inputs[2].Allowed) == 0 || len(scope.inputs[2].Frozen) != 0 {
		t.Errorf("tests-fix scope check Allowed/Frozen = %v/%v, want the tester direction (test files allowed, nothing frozen)", scope.inputs[2].Allowed, scope.inputs[2].Frozen)
	}
	if len(cf.inputs) != 3 {
		t.Errorf("baseline capture ran %d times, want 3 (one per scoped round: implement, tests, tests-fix)", len(cf.inputs))
	}
	if len(rev.inputs) != 3 {
		t.Errorf("reviewer ran %d times, want 3 (triage, code gate, test review)", len(rev.inputs))
	}
	if len(suiteRec.runs) != 4 {
		t.Errorf("suite ran %d times, want 4 (baseline, the entry red, the reverted fix round, the code gate's own re-validation)", len(suiteRec.runs))
	}
	env.AssertExpectations(t)
}
