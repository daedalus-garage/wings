package workflows

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"

	"github.com/daedalus-garage/wings/internal/activities"
	"github.com/daedalus-garage/wings/internal/template"
)

// stubBuildGradeEvidence stands in for the evidence pack activity: the
// grade flow reads only the activity's summary (target, flow, outcome,
// handoff), never the pack file itself, so a stubbed result keeps the test
// off the real history walk and the real git worktree.
func stubBuildGradeEvidence(_ context.Context, _ activities.GradeEvidenceInput) (activities.GradeEvidenceResult, error) {
	return activities.GradeEvidenceResult{
		Target:  "42",
		Flow:    "feature-dev",
		Outcome: "approved",
		Handoff: &template.GradeEvidenceHandoff{
			Path:  ".dh/grade-evidence.md",
			Lines: 10,
			Stat:  " src/feat.go | 3 ++-",
			Files: []string{"lines 1-6: Task brief", "lines 8-10: Review history"},
		},
	}, nil
}

// TestGradeWorkflow pins the grade flow's two-judge deliberation through
// the real TestWorkflowEnvironment harness: BuildGradeEvidenceActivity is
// stubbed, StampGradeActivity runs for real (it is pure and already
// unit-pinned), and the two judge rounds ride mocked
// RunJailedReviewerActivity calls. The assertions cover judge-one ->
// challenger sequencing with the first assessment riding AgentReply,
// GradeChallenger on round two only, the summed grade, and the result
// message shape.
func TestGradeWorkflow(t *testing.T) {
	env := newTestEnv(t)
	env.RegisterWorkflow(GradeWorkflow)
	env.RegisterActivity(activities.StampGradeActivity)
	env.RegisterActivityWithOptions(stubBuildGradeEvidence,
		activity.RegisterOptions{Name: activities.BuildGradeEvidenceActivityName})

	in := baseInput()

	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/grade-42"}, nil).Once()

	rev := &reviewerRecorder{env: env}
	rev.record()
	rev.script = []reviewStep{
		{result: activities.ReviewResult{Comments: "the diff fits the brief\nSCORE: 3\n"}},
		{result: activities.ReviewResult{Comments: "judge one over-weights scope\nSCORE: 4\n"}},
	}

	env.ExecuteWorkflow(GradeWorkflow, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("grade workflow error: %v", err)
	}

	var result string
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("grade workflow result: %v", err)
	}
	want := "graded 42: 7/10 — judge one 3 (what), judge two 4 (how)"
	if result != want {
		t.Errorf("workflow result = %q, want %q", result, want)
	}

	if len(rev.inputs) != 2 {
		t.Fatalf("judge ran %d rounds, want 2 (judge one, then judge two)", len(rev.inputs))
	}
	for i, ri := range rev.inputs {
		if !ri.GradeJudge {
			t.Errorf("judge round %d GradeJudge = false, want true", i)
		}
		if ri.Role != activities.RoleDevReview {
			t.Errorf("judge round %d Role = %v, want RoleDevReview", i, ri.Role)
		}
		if !ri.FreshReview {
			t.Errorf("judge round %d FreshReview = false, want true", i)
		}
		if ri.GradeEvidence == nil {
			t.Errorf("judge round %d GradeEvidence = nil, want the pack handoff", i)
		}
	}
	if rev.inputs[0].GradeChallenger {
		t.Errorf("judge one carries GradeChallenger = true, want false")
	}
	if rev.inputs[0].AgentReply != "" {
		t.Errorf("judge one AgentReply = %q, want empty", rev.inputs[0].AgentReply)
	}
	if !rev.inputs[1].GradeChallenger {
		t.Errorf("judge two GradeChallenger = false, want true")
	}
	if rev.inputs[1].AgentReply != "the diff fits the brief" {
		t.Errorf("judge two AgentReply = %q, want judge one's assessment verbatim", rev.inputs[1].AgentReply)
	}
	env.AssertExpectations(t)
}

// TestGradeWorkflowJudgeRetry pins the retry budget: a judge round whose
// reply carries no parseable score line consumes one fresh attempt and the
// round is retried on a new conversation instead of degrading to a guessed
// score — the exhaustion path (lastErr) still fails the run loudly.
func TestGradeWorkflowJudgeRetry(t *testing.T) {
	env := newTestEnv(t)
	env.RegisterWorkflow(GradeWorkflow)
	env.RegisterActivity(activities.StampGradeActivity)
	env.RegisterActivityWithOptions(stubBuildGradeEvidence,
		activity.RegisterOptions{Name: activities.BuildGradeEvidenceActivityName})

	in := baseInput()

	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/grade-42"}, nil).Once()

	rev := &reviewerRecorder{env: env}
	rev.record()
	rev.script = []reviewStep{
		{result: activities.ReviewResult{Comments: "pondering...\n"}}, // unparseable: consumes attempt one
		{result: activities.ReviewResult{Comments: "the diff fits the brief\nSCORE: 3.5\n"}},
		{result: activities.ReviewResult{Comments: "judge one over-weights scope\nSCORE: 4.5\n"}},
	}

	env.ExecuteWorkflow(GradeWorkflow, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("grade workflow error: %v", err)
	}

	var result string
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("grade workflow result: %v", err)
	}
	want := "graded 42: 8/10 — judge one 3.5 (what), judge two 4.5 (how)"
	if result != want {
		t.Errorf("workflow result = %q, want %q", result, want)
	}

	if len(rev.inputs) != 3 {
		t.Fatalf("judge ran %d rounds, want 3 (judge one retried once, then judge two)", len(rev.inputs))
	}
	for i := 0; i < 2; i++ {
		if rev.inputs[i].GradeChallenger {
			t.Errorf("judge one attempt %d carries GradeChallenger = true, want false", i+1)
		}
	}
	if !rev.inputs[2].GradeChallenger {
		t.Errorf("judge two GradeChallenger = false, want true")
	}
	if rev.inputs[2].AgentReply != "the diff fits the brief" {
		t.Errorf("judge two AgentReply = %q, want judge one's assessment verbatim", rev.inputs[2].AgentReply)
	}
	env.AssertExpectations(t)
}

// TestGradeFormat pins the grade sum's face: whole sums render without a
// trailing ".0", half steps keep their digit — the card's and the report's
// shared rendering (gradeFigure on the UI side carries the same face).
func TestGradeFormat(t *testing.T) {
	cases := []struct {
		sum  float64
		want string
	}{
		{10, "10"},
		{7.5, "7.5"},
		{6, "6"},
		{4, "4"},
		{2, "2"},
		{3.5, "3.5"},
	}
	for _, c := range cases {
		if got := gradeFormat(c.sum); got != c.want {
			t.Errorf("gradeFormat(%v) = %q, want %q", c.sum, got, c.want)
		}
	}
}
