package main

import (
	"os/exec"
	"testing"

	historypb "go.temporal.io/api/history/v1"

	"github.com/daedalus-garage/wings/internal/workflows"
)

// TestContinuePipelineLabyrinthThreading pins the continue seam's
// labyrinth carry: the restarted run inherits the aborted attempt's
// -l/--labyrinth task ref beside its TaskFile record — its opening dispatch
// re-stamps the task started, which only works if the ref rides the new
// input — and the project override stays frozen at start, so a continue
// cannot retarget the stamps at another labyrinth project. A plain prior
// (every pre-field chain) restarts with both fields empty, stamping
// nothing.
func TestContinuePipelineLabyrinthThreading(t *testing.T) {
	repo := initGitRepo(t)
	git := func(args ...string) {
		t.Helper()
		full := append([]string{"-C", repo, "-c", "user.email=test@example.com", "-c", "user.name=test"}, args...)
		if out, err := exec.Command("git", full...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	// The preserved aborted branch is verifyBranch's precondition — the
	// resume path's own gate, not this pin's subject.
	git("commit", "--allow-empty", "--quiet", "-m", "seed")
	git("branch", "aborted/issue-42")

	// continueRun dispatches a continue of workflow wf whose history
	// carries a prior input with (or without) the recorded labyrinth
	// fields, and returns the input the restart was dispatched with.
	continueRun := func(t *testing.T, ref, project string) workflows.PipelineInput {
		t.Helper()
		in := workflows.PipelineInput{
			RepoPath:   repo,
			IssueID:    "42",
			Prompt:     "implement the feature",
			BaseBranch: "aborted/issue-42",
			TaskFile:   "/tasks/20261220-2135-labyrinth-task-integration.md",
		}
		in.LabyrinthTask = ref
		in.LabyrinthProject = project
		history := startedInputEvent(t, in)
		fake := &continueFrontend{histories: map[string][]*historypb.HistoryEvent{"wf": {history}}}
		cfg := serveContinueFake(t, fake)
		captureStdout(t, func() {
			if err := continuePipeline(cfg, "wf", "carry on", true, ""); err != nil {
				t.Fatalf("continuePipeline: %v", err)
			}
		})
		if len(fake.starts) != 1 {
			t.Fatalf("continue issued %d starts, want 1", len(fake.starts))
		}
		return dispatchedInput(t, fake.starts[0])
	}

	t.Run("the aborted attempt's ref rides beside the TaskFile record", func(t *testing.T) {
		got := continueRun(t, "task-9", "proj-x")
		if got.LabyrinthTask != "task-9" {
			t.Errorf("dispatched LabyrinthTask = %q, want task-9 — the continued run's opening dispatch stamps the task started only when the ref rides the restart", got.LabyrinthTask)
		}
		if got.LabyrinthProject != "proj-x" {
			t.Errorf("dispatched LabyrinthProject = %q, want proj-x — the override is frozen at start, never re-consulted", got.LabyrinthProject)
		}
		if got.TaskFile != "/tasks/20261220-2135-labyrinth-task-integration.md" {
			t.Errorf("dispatched TaskFile = %q, want the record the -l ref travels beside", got.TaskFile)
		}
	})

	t.Run("a plain prior continues stamping nothing", func(t *testing.T) {
		got := continueRun(t, "", "")
		if got.LabyrinthTask != "" || got.LabyrinthProject != "" {
			t.Errorf("dispatched labyrinth fields = (%q, %q), want both empty — a chain without the flag stamps nothing", got.LabyrinthTask, got.LabyrinthProject)
		}
	})
}
