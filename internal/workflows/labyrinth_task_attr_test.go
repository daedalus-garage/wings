package workflows

import (
	"testing"

	"github.com/stretchr/testify/mock"

	"github.com/daedalus-garage/wings/internal/activities"
)

// TestStartRunStampsLabyrinthTaskID pins the -l run's numeric task id
// attribute: a run whose input carries LabyrinthTaskID stamps
// WingsLabyrinthTask with that id (the string form the keyword attribute
// carries, `wings list`'s TASK column) beside the labyrinth lifecycle
// stamps it already fires — the attribute is metadata, the write gate and
// its stamp sequence untouched — and an input without the id stamps
// nothing. That second face is the replay contract: the upsert is
// input-conditioned with no fresh version marker, so a history recorded
// before this field existed replays with its old input, upserts no
// attribute, and old runs simply render `-` in the TASK column.
func TestStartRunStampsLabyrinthTaskID(t *testing.T) {
	t.Run("a -l run stamps the numeric id beside the lifecycle stamps", func(t *testing.T) {
		env := newTestEnv(t)
		stubWorktree(t, env)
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
		in.LabyrinthTask = "task-9" // the ref — the lifecycle stamps' write gate
		in.LabyrinthTaskID = 307    // the numeric id the submit resolution carries
		final := runVisProbe(t, env, in, FeatureDevWorkflow)

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if !final.HasTaskID || final.TaskID != 307 {
			t.Errorf("WingsLabyrinthTask = %d (present %v), want the input's id 307 stamped for `wings list`'s TASK column", final.TaskID, final.HasTaskID)
		}
		if got := lab.stampsOf("started"); got != 1 {
			t.Errorf("started stamped %d times, want 1 — the attribute rides beside the stamps, never instead of them", got)
		}
		env.AssertExpectations(t)
	})

	t.Run("an input without the id stamps no attribute — the replay face", func(t *testing.T) {
		env := newTestEnv(t)
		stubWorktree(t, env)
		rec := &agentRecorder{env: env}
		rec.record()
		rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
		rev.record()
		stubTestPhase(env)
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()

		// baseInput() carries no LabyrinthTaskID — the exact input shape
		// every pre-field history decodes to on replay.
		final := runVisProbe(t, env, baseInput(), FeatureDevWorkflow)

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if final.HasTaskID {
			t.Errorf("WingsLabyrinthTask = %d, want absent — a zero id never stamps an empty keyword", final.TaskID)
		}
		env.AssertExpectations(t)
	})
}
