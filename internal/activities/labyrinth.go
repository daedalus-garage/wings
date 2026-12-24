package activities

import (
	"bytes"
	"context"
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
// made to exist); Commit, when non-empty, rides the attach as
// `--commit <hash>` — the branch-tip hash that makes the binding merge
// evidence (empty on every stamp except the finalize seam's re-stamp,
// where the preserved branch's tip is known); State is the lifecycle
// state to stamp ("started", "implemented", "failed").
type LabyrinthStatusInput struct {
	TaskRef string
	Project string
	Branch  string
	Commit  string
	State   string
}

// LabyrinthStatusActivity performs one labyrinth status write for a run
// carrying -l/--labyrinth: `labyrinth state <ref> <state> -p <project>`,
// preceded by `labyrinth attach <ref> <branch> -p <project>` when Branch
// is set (the attach carries `--commit <hash>` too when Commit is). Both commands are silent on success (any stderr on exit 0 is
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
		if err := labyrinthStatusCmd(ctx, "attach", in.TaskRef, in.Branch, in.Commit, in.Project); err != nil {
			appendTaskLog(ctx, fmt.Sprintf("labyrinth attach %s %s failed (fail-open)", in.TaskRef, in.Branch), err.Error())
			return err
		}
	}
	if err := labyrinthStatusCmd(ctx, "state", in.TaskRef, in.State, "", in.Project); err != nil {
		appendTaskLog(ctx, fmt.Sprintf("labyrinth state %s %s failed (fail-open)", in.TaskRef, in.State), err.Error())
		return err
	}
	return nil
}

// labyrinthStatusCmd execs one silent labyrinth command —
// `labyrinth <cmd> <args…> -p <project>` — and surfaces any failure
// through the one error channel. Only the machine face is consumed:
// nothing is parsed from stdout (both commands print nothing on
// success). commit, when non-empty, rides an `--commit <hash>` flag
// between the command's value and -p (the attach path's branch+hash
// evidence); empty — the state write's only face — leaves the argv
// byte-identical to the pre-hash shape.
func labyrinthStatusCmd(ctx context.Context, cmd, ref, value, commit, project string) error {
	var stderr bytes.Buffer
	argv := []string{cmd, ref, value}
	if commit != "" {
		argv = append(argv, "--commit", commit)
	}
	argv = append(argv, "-p", project)
	command := exec.CommandContext(ctx, "labyrinth", argv...)
	command.Stderr = &stderr
	err := command.Run()
	if err == nil {
		return nil
	}
	msg := strings.TrimSpace(stderr.String())
	if msg == "" {
		return fmt.Errorf("labyrinth %s %s: %v", cmd, ref, err)
	}
	return fmt.Errorf("labyrinth %s %s: %s", cmd, ref, msg)
}
