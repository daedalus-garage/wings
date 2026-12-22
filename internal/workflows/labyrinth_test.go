package workflows

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/testsuite"

	"github.com/daedalus-garage/wings/internal/activities"
)

// labyrinthRecorder captures every LabyrinthStatusActivity dispatch — the
// run's labyrinth status stamps — and plays its err field (read at dispatch
// time, so a test arms the fail-open script after record()). Maybe: the
// write gate means runs without a -l/--labyrinth ref legitimately never
// dispatch it, and the zero-stamps assertions live in the tests.
type labyrinthRecorder struct {
	env    *testsuite.TestWorkflowEnvironment
	err    error
	inputs []activities.LabyrinthStatusInput
}

func (r *labyrinthRecorder) record() {
	r.env.OnActivity(activities.LabyrinthStatusActivity, mock.Anything, mock.Anything).Maybe().
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.LabyrinthStatusInput); ok {
					r.inputs = append(r.inputs, in)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.LabyrinthStatusInput) error {
			return r.err
		})
}

// stampsOf counts the recorded writes carrying one state.
func (r *labyrinthRecorder) stampsOf(state string) int {
	n := 0
	for _, in := range r.inputs {
		if in.State == state {
			n++
		}
	}
	return n
}

// stubLabyrinthWorktree is the shared opening stub for the labyrinth
// sequence tests: the worktree creation captured (the run's branch name
// rides the opener's attach) and answered, cleanup deferred.
func stubLabyrinthWorktree(t *testing.T, env *testsuite.TestWorkflowEnvironment) *activities.WorktreeInput {
	t.Helper()
	var created activities.WorktreeInput
	// A real per-test directory, never a host path: the tiny flow's
	// plan-artifact face reads PLAN.md under the worktree, so the stub
	// stages the shared prose plan as the artifact.
	wt := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt, "PLAN.md"), []byte(twoSubtaskProsePlan), 0o600); err != nil {
		t.Fatalf("write PLAN.md: %v", err)
	}
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.WorktreeInput); ok {
					created = in
				}
			}
		}).
		Return(activities.WorktreeOutput{WorktreePath: wt}, nil)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	return &created
}

// TestFeatureDevWorkflowLabyrinthStampsLifecycle pins the feature-dev
// flow's stamp sequence on a plain converging run: the opening agent-round
// dispatch attaches the run's branch and stamps started — exactly once,
// whatever review and fix rounds follow — and the implementation-loop exit
// (the code gate's approval inside the green branch) stamps implemented,
// with no branch (the attach already bound it). The project every write
// carries is the repo root's basename — the input's override is empty, and
// the derivation is labyrinth's own project convention.
func TestFeatureDevWorkflowLabyrinthStampsLifecycle(t *testing.T) {
	env := newTestEnv(t)
	created := stubLabyrinthWorktree(t, env)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()

	lab := &labyrinthRecorder{env: env}
	lab.record()

	in := baseInput()
	in.LabyrinthTask = "task-9"
	env.ExecuteWorkflow(FeatureDevWorkflow, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "wings/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch — the stamps never touched control flow", branch)
	}

	if len(lab.inputs) != 2 {
		t.Fatalf("labyrinth stamped %d times, want 2 (started at the opening dispatch, implemented at the loop exit)", len(lab.inputs))
	}
	if in := lab.inputs[0]; in.TaskRef != "task-9" || in.State != "started" || in.Branch != created.BranchName || in.Project != "repo" {
		t.Errorf("opening stamp = %+v, want task-9 started with the run's branch (%q) attached and the derived project", in, created.BranchName)
	}
	if in := lab.inputs[1]; in.TaskRef != "task-9" || in.State != "implemented" || in.Branch != "" {
		t.Errorf("loop-exit stamp = %+v, want task-9 implemented, no re-attach", in)
	}
	if lab.stampsOf("started") != 1 {
		t.Errorf("started stamped %d times, want 1 — the implement round's review and the test phase never re-enter the opener", lab.stampsOf("started"))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowLabyrinthRebuildRestampsImplemented pins the
// idempotent re-stamp ruling: a test-phase REBUILD sends the run back
// through the dev cycle, and the re-entered loop's approval re-stamps
// implemented — the same value, no guard state, both stamps on the record.
// The opener still fired exactly once for the attempt.
func TestFeatureDevWorkflowLabyrinthRebuildRestampsImplemented(t *testing.T) {
	env := newTestEnv(t)
	stubLabyrinthWorktree(t, env)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-sess"}},
		{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-sess"}},
		{result: activities.AgentRunResult{Text: "rebuilt the handler", SessionID: "dev-sess"}},
		{result: activities.AgentRunResult{Text: "updated the stale test", SessionID: "test-sess"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{Approved: true, SessionID: "code-sess"}},          // the code gate's approval
		{result: activities.ReviewResult{Rebuild: true, Comments: "drops the error path"}}, // the test review's rebuild
		{result: activities.ReviewResult{Comments: "TestReal is not allowed."}},            // the restart's fresh classification
		{result: activities.ReviewResult{Approved: true, SessionID: "code-sess"}},          // the re-entered gate's approval
		{result: activities.ReviewResult{Approved: true, SessionID: "test-sess"}},          // the resumed test review
	}}
	rev.record()
	_, suiteRec := stubTestPhase(env)
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestReal"}},
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
	}
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42", nil).Once()

	lab := &labyrinthRecorder{env: env}
	lab.record()

	in := baseInput()
	in.LabyrinthTask = "task-9"
	env.ExecuteWorkflow(FeatureDevWorkflow, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(rec.inputs) != 4 {
		t.Fatalf("agent ran %d times, want 4 (implement + tests + rebuild + tests-fix) — the script must converge", len(rec.inputs))
	}
	if got := lab.stampsOf("started"); got != 1 {
		t.Errorf("started stamped %d times, want 1 (the rebuild never re-enters the opener)", got)
	}
	if got := lab.stampsOf("implemented"); got != 2 {
		t.Errorf("implemented stamped %d times, want 2 — the rebuild's re-entered loop re-stamps the same value, idempotently", got)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowLabyrinthPreflightParkStampsFailed pins the
// filed → failed edge: a run that parks before any opening dispatch — the
// preflight gate's stuck discovery, here — stamps failed as its only
// labyrinth write. No started stamp exists to undo; labyrinth's
// any-transition machine takes the straight shot.
func TestFeatureDevWorkflowLabyrinthPreflightParkStampsFailed(t *testing.T) {
	env := newTestEnv(t)
	stubLabyrinthWorktree(t, env)

	// The stuck preflight parks ahead of the first agent round, so no
	// dispatch happens — the registration is optional and the count below
	// is the pin.
	rec := &agentRecorder{env: env, maybe: true}
	rec.record()
	rev := &reviewerRecorder{env: env, maybe: true, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	disc, _ := stubTestPhase(env)
	disc.script = []discoveryStep{
		{err: errStuckStub},
	}

	lab := &labyrinthRecorder{env: env}
	lab.record()

	in := baseInput()
	in.LabyrinthTask = "task-9"
	env.ExecuteWorkflow(FeatureDevWorkflow, in)

	err := env.GetWorkflowError()
	if err == nil || !strings.Contains(err.Error(), ErrAwaitingMaintainer.Error()) {
		t.Fatalf("park error = %v, want the discovery-stuck park", err)
	}
	if len(rec.inputs) != 0 {
		t.Errorf("agent ran %d times, want 0 — the preflight park precedes the opening dispatch", len(rec.inputs))
	}
	if len(lab.inputs) != 1 {
		t.Fatalf("labyrinth stamped %d times, want exactly the failed stamp", len(lab.inputs))
	}
	if in := lab.inputs[0]; in.TaskRef != "task-9" || in.State != "failed" || in.Branch != "" {
		t.Errorf("park stamp = %+v, want task-9 failed with no attach — the run never dispatched a round to bind", in)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowLabyrinthFailOpen pins the fail-open contract at
// the workflow seam: every labyrinth write failing leaves the run's control
// flow untouched — the run converges, finalizes, and returns its branch
// exactly as a green unstamped run does. Status bookkeeping is derived
// decoration, never a gate.
func TestFeatureDevWorkflowLabyrinthFailOpen(t *testing.T) {
	env := newTestEnv(t)
	stubLabyrinthWorktree(t, env)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()

	lab := &labyrinthRecorder{env: env}
	lab.record()
	// Armed after record(): every stamp dispatch fails — the shape an
	// installed labyrinth without the new states produces.
	lab.err = errors.New("labyrinth state task-9 started: labyrinth: unknown state 'started'")

	in := baseInput()
	in.LabyrinthTask = "task-9"
	env.ExecuteWorkflow(FeatureDevWorkflow, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v, want the run green — a labyrinth failure never fails the run", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "wings/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch", branch)
	}
	if len(lab.inputs) != 2 {
		t.Errorf("labyrinth dispatches = %d, want both attempted (the failure is absorbed, not skipped)", len(lab.inputs))
	}
	if len(rec.inputs) != 2 || rev.devReviewCount() != 1 {
		t.Errorf("rounds = (%d agent, %d code review), want the unstamped run's exact shape — fail-open costs no rounds", len(rec.inputs), rev.devReviewCount())
	}
	env.AssertExpectations(t)
}

// TestTinyWorkflowLabyrinthStamps pins the tiny flow's stamp sequence: the
// planner's opening dispatch stamps started once, and every accepted
// sub-task's impl↔review exit stamps implemented — twice for a two-subtask
// plan, the per-sub-task re-stamp the design calls for (no guard state).
func TestTinyWorkflowLabyrinthStamps(t *testing.T) {
	env := newTestEnv(t)
	created := stubLabyrinthWorktree(t, env)

	agents := &agentRecorder{env: env}
	agents.record()
	reviews := &reviewerRecorder{env: env}
	reviews.record()
	_, suites := stubTestPhase(env)
	scope := &scopeRecorder{env: env}
	scope.record()

	// The two-subtask convergence script from the tiny happy path: plan,
	// parse, step 1 (red then green through two reviews), step 2 (green).
	agents.script = []agentStep{
		{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
		{result: activities.AgentRunResult{Text: twoSubtaskPlan, SessionID: "dev-2"}},
		{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
		{result: activities.AgentRunResult{Text: "fixed the failure", SessionID: "dev-4"}},
		{result: activities.AgentRunResult{Text: "fixed the shape", SessionID: "dev-5"}},
		{result: activities.AgentRunResult{Text: "step two done", SessionID: "dev-6"}},
	}
	reviews.script = []reviewStep{
		{result: activities.ReviewResult{Approved: true}},
		{result: activities.ReviewResult{Approved: true, Comments: "verdict yes despite the red suite"}},
		{result: activities.ReviewResult{Approved: false, Comments: "the shape is wrong"}},
		{result: activities.ReviewResult{Approved: true}},
	}
	reviews.stub = []activities.ReviewResult{{Approved: true}}
	suites.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestAdd"}},
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
	}
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()

	lab := &labyrinthRecorder{env: env}
	lab.record()

	in := baseInput()
	in.Flow = "tiny"
	in.LabyrinthTask = "task-9"
	var branch string
	env.ExecuteWorkflow(TinyWorkflow, in)
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if branch != "wings/issue-42-1" {
		t.Errorf("branch = %q, want the finalize deliverable", branch)
	}

	if len(lab.inputs) != 3 {
		t.Fatalf("labyrinth stamped %d times, want 3 (started at the planner dispatch, implemented per accepted sub-task)", len(lab.inputs))
	}
	if in := lab.inputs[0]; in.State != "started" || in.Branch != created.BranchName || in.TaskRef != "task-9" {
		t.Errorf("opening stamp = %+v, want task-9 started with the run's branch (%q) attached", in, created.BranchName)
	}
	for i := 1; i < len(lab.inputs); i++ {
		if in := lab.inputs[i]; in.State != "implemented" || in.Branch != "" {
			t.Errorf("sub-task %d stamp = %+v, want task-9 implemented, no re-attach", i, lab.inputs[i])
		}
	}
	if lab.stampsOf("started") != 1 {
		t.Errorf("started stamped %d times, want 1 — the parse and sub-task rounds never re-enter the opener", lab.stampsOf("started"))
	}
	env.AssertExpectations(t)
}

// TestDevOnlyWorkflowLabyrinthStampsLifecycle pins the dev-only flow's
// stamps: the opening dispatch's attach+started, and the run-finish exit's
// implemented — dev-only's implementation-loop exit is the run's finish —
// with the config's project override riding every write verbatim.
func TestDevOnlyWorkflowLabyrinthStampsLifecycle(t *testing.T) {
	env := newTestEnv(t)
	created := stubLabyrinthWorktree(t, env)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/dev-only-issue-42-1", nil).Once()

	lab := &labyrinthRecorder{env: env}
	lab.record()

	in := baseInput()
	in.Flow = "dev-only"
	in.LabyrinthTask = "task-9"
	in.LabyrinthProject = "proj-x"
	var branch string
	env.ExecuteWorkflow(DevOnlyWorkflow, in)
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if branch != "wings/dev-only-issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch", branch)
	}
	if len(lab.inputs) != 2 {
		t.Fatalf("labyrinth stamped %d times, want 2 (started, implemented)", len(lab.inputs))
	}
	if in := lab.inputs[0]; in.TaskRef != "task-9" || in.State != "started" || in.Branch != created.BranchName || in.Project != "proj-x" {
		t.Errorf("opening stamp = %+v, want task-9 started with the branch attached and the override verbatim", in)
	}
	if in := lab.inputs[1]; in.TaskRef != "task-9" || in.State != "implemented" || in.Branch != "" || in.Project != "proj-x" {
		t.Errorf("finish stamp = %+v, want task-9 implemented under the override — dev-only's loop exit is the run's finish", in)
	}
	env.AssertExpectations(t)
}

// TestDevOnlyWorkflowLabyrinthFixLoopStampsOnce pins the fix loop's shape:
// a changes-requested round drives a fix round and a second review, and the
// approval that ends the loop stamps implemented exactly once — the fix
// round's re-dispatch never re-enters the opener.
func TestDevOnlyWorkflowLabyrinthFixLoopStampsOnce(t *testing.T) {
	env := newTestEnv(t)
	stubLabyrinthWorktree(t, env)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "rename foo to bar"},
		{Approved: true},
	}}
	rev.record()
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/dev-only-issue-42-1", nil).Once()

	lab := &labyrinthRecorder{env: env}
	lab.record()

	in := baseInput()
	in.Flow = "dev-only"
	in.LabyrinthTask = "task-9"
	var branch string
	env.ExecuteWorkflow(DevOnlyWorkflow, in)
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (implement plus one fix round)", len(rec.inputs))
	}
	if got := lab.stampsOf("started"); got != 1 {
		t.Errorf("started stamped %d times, want 1 — the fix round re-dispatches the dev seat, never the opener", got)
	}
	if got := lab.stampsOf("implemented"); got != 1 {
		t.Errorf("implemented stamped %d times, want 1 — the loop's exit stamps once", got)
	}
	env.AssertExpectations(t)
}

// TestDevOnlyWorkflowLabyrinthParkStampsFailed pins the park site: a
// NEEDS_MAINTAINER verdict parks the run, and the park stamps failed after
// the opener's started — the attempt got as far as its opening round.
func TestDevOnlyWorkflowLabyrinthParkStampsFailed(t *testing.T) {
	env := newTestEnv(t)
	stubLabyrinthWorktree(t, env)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "the shape is wrong"},
		{NeedsMaintainer: true, Comments: "the fix needs a secret only the maintainer can provide"},
	}}
	rev.record()

	lab := &labyrinthRecorder{env: env}
	lab.record()

	in := baseInput()
	in.Flow = "dev-only"
	in.LabyrinthTask = "task-9"
	env.ExecuteWorkflow(DevOnlyWorkflow, in)

	err := env.GetWorkflowError()
	if err == nil || !strings.Contains(err.Error(), ErrAwaitingMaintainer.Error()) {
		t.Fatalf("park error = %v, want the NEEDS_MAINTAINER park", err)
	}
	if len(lab.inputs) != 2 {
		t.Fatalf("labyrinth stamped %d times, want 2 (started at the opener, failed at the park)", len(lab.inputs))
	}
	if in := lab.inputs[1]; in.State != "failed" || in.TaskRef != "task-9" || in.Branch != "" {
		t.Errorf("park stamp = %+v, want task-9 failed with no attach", in)
	}
	env.AssertExpectations(t)
}

// TestDevOnlyWorkflowLabyrinthContinuedAttemptRestampsStarted pins the
// continue edge's convergence: a continued run is a fresh execution whose
// input carries the inherited ref (the continue seam's carry is pinned at
// the dispatch in cmd/wings) and the aborted attempt's preserved work —
// its opening dispatch re-stamps started exactly once. Idempotent in
// labyrinth, so the repeat is the contract, not a double-fire bug.
func TestDevOnlyWorkflowLabyrinthContinuedAttemptRestampsStarted(t *testing.T) {
	env := newTestEnv(t)
	stubLabyrinthWorktree(t, env)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/dev-only-issue-42-1", nil).Once()

	lab := &labyrinthRecorder{env: env}
	lab.record()

	in := baseInput()
	in.Flow = "dev-only"
	in.BaseBranch = "aborted/issue-42"
	in.LabyrinthTask = "task-9"
	var branch string
	env.ExecuteWorkflow(DevOnlyWorkflow, in)
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if got := lab.stampsOf("started"); got != 1 {
		t.Errorf("started stamped %d times, want exactly 1 — the continued attempt's opener re-stamps once", got)
	}
	if got := lab.stampsOf("implemented"); got != 1 {
		t.Errorf("implemented stamped %d times, want 1 (the continued run converges like any attempt)", got)
	}
	env.AssertExpectations(t)
}

// TestDevOnlyWorkflowWithoutRefStampsNothing pins the write gate from the
// negative side: a run whose input carries no -l ref — the dashboard's form
// submit, every pre-field chain — dispatches no labyrinth write at all,
// however far the flow runs.
func TestDevOnlyWorkflowWithoutRefStampsNothing(t *testing.T) {
	env := newTestEnv(t)
	stubLabyrinthWorktree(t, env)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/dev-only-issue-42-1", nil).Once()

	lab := &labyrinthRecorder{env: env}
	lab.record()

	env.ExecuteWorkflow(DevOnlyWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(lab.inputs) != 0 {
		t.Errorf("labyrinth stamped %d times, want 0 — an empty ref stamps nothing", len(lab.inputs))
	}
	env.AssertExpectations(t)
}
