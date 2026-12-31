package runstart

import (
	"errors"
	"strings"
	"testing"

	historypb "go.temporal.io/api/history/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"

	"github.com/daedalus-garage/wings/internal/workflows"
)

// TestRegistryGradeEntry pins the grade flow's registration contract: the
// registry carries "grade" dispatching the GradeWorkflow function, and the
// grade id segment everything derives from is the same constant.
func TestRegistryGradeEntry(t *testing.T) {
	spec, ok := Registry[GradeWorkflowName]
	if !ok {
		t.Fatalf("Registry has no %q entry — wings grade must dispatch the grade deliberation", GradeWorkflowName)
	}
	if spec.Fn == nil {
		t.Error("Registry[grade].Fn is nil — the entry must dispatch the grade workflow")
	}
	if got, want := workflows.WorkflowTypeName(spec.Fn), "GradeWorkflow"; got != want {
		t.Errorf("Registry[grade].Fn reflects to %q, want %q", got, want)
	}
}

// TestStartGradeDispatch pins the grade submit's seam: the target is
// addressed by its workflow id verbatim, the grade run derives the generic
// flow-scoped id "<queue>-grade-<target-id>" on the target's own task
// queue (whatever queue the invoking config names), and the input carries
// the target id as IssueID with the target's recorded repo path — the repo
// the evidence walk grades against. Every refusal fires before anything is
// submitted: zero starts.
func TestStartGradeDispatch(t *testing.T) {
	targetID := "listq-iss9"

	t.Run("a valid target dispatches on the target's queue with the target's repo", func(t *testing.T) {
		repo := gitRepo(t, "main")
		fake := &fakeFrontend{
			describes: map[string]*workflowservice.DescribeWorkflowExecutionResponse{
				targetID: describeRunning(targetID, "listq"),
			},
			histories: map[string][]*historypb.HistoryEvent{
				targetID: {startedEventWithFolders(t, workflows.PipelineInput{
					RepoPath: repo,
					IssueID:  "9",
					Flow:     "feature-dev",
				})},
			},
		}
		cfg := startFake(t, fake)

		run, err := StartGrade(cfg, targetID, nil)
		if err != nil {
			t.Fatalf("StartGrade: %v", err)
		}
		if want := "listq-grade-listq-iss9"; run.WorkflowID != want || run.RunID != "run-1" {
			t.Errorf("StartGrade = %+v, want workflow %s / run run-1", run, want)
		}
		if len(fake.starts) != 1 {
			t.Fatalf("the fake served %d starts, want 1", len(fake.starts))
		}
		req := fake.starts[0]
		if req.GetWorkflowId() != "listq-grade-listq-iss9" {
			t.Errorf("workflow id = %q, want listq-grade-listq-iss9 (the flow-scoped derivation)", req.GetWorkflowId())
		}
		// The grade run serves on the target's own queue — the workers
		// holding the target's repo state and provider environment.
		if got := req.GetTaskQueue().GetName(); got != "listq" {
			t.Errorf("task queue = %q, want the target's listq (the invoking config's startq must not win)", got)
		}
		if want := workflows.WorkflowTypeName(workflows.GradeWorkflow); req.GetWorkflowType().GetName() != want {
			t.Errorf("workflow type = %q, want %q", req.GetWorkflowType().GetName(), want)
		}
		in := dispatchInput(t, req)
		if in.IssueID != targetID {
			t.Errorf("input IssueID = %q, want the target id verbatim %q", in.IssueID, targetID)
		}
		if in.RepoPath != repo {
			t.Errorf("input RepoPath = %q, want the target's recorded repo %q", in.RepoPath, repo)
		}
		if in.Flow != GradeWorkflowName {
			t.Errorf("input Flow = %q, want %q", in.Flow, GradeWorkflowName)
		}
		if in.TaskQueue != "listq" {
			t.Errorf("input TaskQueue = %q, want the retargeted listq", in.TaskQueue)
		}
		// cfg is a value copy: the retarget must not write back to the
		// caller's config.
		if cfg.Temporal.TaskQueue != "startq" {
			t.Errorf("cfg.Temporal.TaskQueue = %q after StartGrade, want the untouched startq", cfg.Temporal.TaskQueue)
		}
	})

	t.Run("an unknown target refuses as the not-found usage error", func(t *testing.T) {
		fake := &fakeFrontend{
			describes: map[string]*workflowservice.DescribeWorkflowExecutionResponse{},
		}
		cfg := startFake(t, fake)

		_, err := StartGrade(cfg, "listq-ghost", nil)
		if !errors.Is(err, ErrGradeTargetNotFound) {
			t.Fatalf("StartGrade err = %v, want ErrGradeTargetNotFound", err)
		}
		if !strings.Contains(err.Error(), "listq-ghost") {
			t.Errorf("err = %v, want it to name the target", err)
		}
		if len(fake.starts) != 0 {
			t.Errorf("the fake served %d starts, want 0 — nothing is submitted for an unknown target", len(fake.starts))
		}
	})

	t.Run("a malformed target id refuses at the id gate before any RPC", func(t *testing.T) {
		fake := &fakeFrontend{}
		cfg := startFake(t, fake)

		_, err := StartGrade(cfg, "listq iss'9", nil)
		if err == nil || !strings.Contains(err.Error(), "not allowed") {
			t.Fatalf("StartGrade err = %v, want the id-gate refusal", err)
		}
		if fake.describeN != 0 {
			t.Errorf("the fake served %d describes, want 0 — the gate fires before any RPC", fake.describeN)
		}
		if len(fake.starts) != 0 {
			t.Errorf("the fake served %d starts, want 0", len(fake.starts))
		}
	})

	t.Run("a grade run refuses as a target — a grade judges work, not a grade", func(t *testing.T) {
		repo := gitRepo(t, "main")
		gradeID := "listq-grade-listq-iss3"
		fake := &fakeFrontend{
			describes: map[string]*workflowservice.DescribeWorkflowExecutionResponse{
				gradeID: describeRunning(gradeID, "listq"),
			},
			histories: map[string][]*historypb.HistoryEvent{
				gradeID: {startedEventWithFolders(t, workflows.PipelineInput{
					RepoPath: repo,
					IssueID:  "iss3",
					Flow:     GradeWorkflowName,
				})},
			},
		}
		cfg := startFake(t, fake)

		_, err := StartGrade(cfg, gradeID, nil)
		if err == nil || !strings.Contains(err.Error(), "itself a grade run") {
			t.Fatalf("StartGrade err = %v, want the grade-on-grade refusal", err)
		}
		if len(fake.starts) != 0 {
			t.Errorf("the fake served %d starts, want 0", len(fake.starts))
		}
	})

	t.Run("a target whose history carries no repo path refuses", func(t *testing.T) {
		fake := &fakeFrontend{
			describes: map[string]*workflowservice.DescribeWorkflowExecutionResponse{
				targetID: describeRunning(targetID, "listq"),
			},
			histories: map[string][]*historypb.HistoryEvent{
				// An input predating the repo-path field: nothing to
				// grade against.
				targetID: {startedEventWithFolders(t, workflows.PipelineInput{IssueID: "9"})},
			},
		}
		cfg := startFake(t, fake)

		_, err := StartGrade(cfg, targetID, nil)
		if err == nil || !strings.Contains(err.Error(), "no repo path") {
			t.Fatalf("StartGrade err = %v, want the repo-path refusal", err)
		}
		if len(fake.starts) != 0 {
			t.Errorf("the fake served %d starts, want 0", len(fake.starts))
		}
	})
}
