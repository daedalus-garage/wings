package activities

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
)

// LabyrinthStatusInput carries one labyrinth status write. TaskRef is the
// -l/--labyrinth task reference (numeric id, slug, or unique prefix —
// labyrinth resolves it); Project is the -p value every call passes
// explicitly (the config override, or the repo-root basename derived by
// the caller); Branch, when non-empty, is attached to the task before the
// state write (the run's branch, which the worktree creation has already
// made to exist); State is the lifecycle state to stamp ("started",
// "implemented", "failed").
type LabyrinthStatusInput struct {
	TaskRef string
	Project string
	Branch  string
	State   string
}

// LabyrinthStatusActivity performs one labyrinth status write for a run
// carrying -l/--labyrinth: `labyrinth state <ref> <state> -p <project>`,
// preceded by `labyrinth attach <ref> <branch> -p <project>` when Branch
// is set. Both commands are silent on success (any stderr on exit 0 is
// the retention sweep and is ignored); a `labyrinth: `-prefixed stderr
// line on exit 1 is the error, and so is every other failure — a missing
// binary, a locked database, an unknown task, a state the installed
// labyrinth does not know yet. The caller's contract is fail-open: the
// error is appended to the task log here and returned, and the workflow
// caller logs and continues — status bookkeeping never fails a run. The
// jailed agents never reach labyrinth: this runs in the worker process,
// the only writer of the labyrinth database.
func LabyrinthStatusActivity(ctx context.Context, in LabyrinthStatusInput) error {
	if in.TaskRef == "" {
		return nil
	}
	if in.Branch != "" {
		if err := labyrinthStatusCmd(ctx, "attach", in.TaskRef, in.Branch, in.Project); err != nil {
			appendTaskLog(ctx, fmt.Sprintf("labyrinth attach %s %s failed (fail-open)", in.TaskRef, in.Branch), err.Error())
			return err
		}
	}
	if err := labyrinthStatusCmd(ctx, "state", in.TaskRef, in.State, in.Project); err != nil {
		appendTaskLog(ctx, fmt.Sprintf("labyrinth state %s %s failed (fail-open)", in.TaskRef, in.State), err.Error())
		return err
	}
	return nil
}

// labyrinthStatusCmd execs one silent labyrinth command —
// `labyrinth <cmd> <args…> -p <project>` — and surfaces any failure
// through the one error channel. Only the machine face is consumed:
// nothing is parsed from stdout (both commands print nothing on
// success).
func labyrinthStatusCmd(ctx context.Context, cmd, ref, value, project string) error {
	out, err := exec.CommandContext(ctx, "labyrinth", cmd, ref, value, "-p", project).CombinedOutput()
	if err == nil {
		return nil
	}
	msg := strings.TrimSpace(string(out))
	var ee *exec.ExitError
	if errors.As(err, &ee) && len(ee.Stderr) > 0 {
		if s := strings.TrimSpace(string(ee.Stderr)); s != "" {
			msg = s
		}
	}
	if msg == "" {
		return fmt.Errorf("labyrinth %s %s: %v", cmd, ref, err)
	}
	return fmt.Errorf("labyrinth %s %s: %s", cmd, ref, msg)
}
