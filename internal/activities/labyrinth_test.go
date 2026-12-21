package activities

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// stubLabyrinth installs a `labyrinth` stub on a temp PATH — the package's
// subprocess-stub pattern — and returns the file it records every
// invocation in, one space-joined argv per line. The stub's face is driven
// by env vars (each test t.Setenvs its own): WINGS_TEST_LABYRINTH_FAIL_ON
// names the subcommand that exits 1 (its WINGS_TEST_LABYRINTH_ERR line goes
// to stderr first), WINGS_TEST_LABYRINTH_STDOUT and
// WINGS_TEST_LABYRINTH_STDERR are printed on the success path, so the
// retention-sweep shape (stderr on exit 0) is reproducible without a live
// labyrinth.
func stubLabyrinth(t *testing.T) string {
	t.Helper()
	bin := t.TempDir()
	log := filepath.Join(t.TempDir(), "labyrinth-calls.txt")
	script := "#!/bin/sh\n" +
		"printf '%s\\n' \"$*\" >> \"$WINGS_TEST_LABYRINTH_LOG\"\n" +
		"if [ -n \"$WINGS_TEST_LABYRINTH_FAIL_ON\" ] && [ \"$1\" = \"$WINGS_TEST_LABYRINTH_FAIL_ON\" ]; then\n" +
		"  if [ -n \"$WINGS_TEST_LABYRINTH_STDOUT\" ]; then printf '%s\\n' \"$WINGS_TEST_LABYRINTH_STDOUT\"; fi\n" +
		"  if [ -n \"$WINGS_TEST_LABYRINTH_ERR\" ]; then printf '%s\\n' \"$WINGS_TEST_LABYRINTH_ERR\" >&2; fi\n" +
		"  exit 1\n" +
		"fi\n" +
		"if [ -n \"$WINGS_TEST_LABYRINTH_STDOUT\" ]; then printf '%s\\n' \"$WINGS_TEST_LABYRINTH_STDOUT\"; fi\n" +
		"if [ -n \"$WINGS_TEST_LABYRINTH_STDERR\" ]; then printf '%s\\n' \"$WINGS_TEST_LABYRINTH_STDERR\" >&2; fi\n" +
		"exit 0\n"
	if err := os.WriteFile(filepath.Join(bin, "labyrinth"), []byte(script), 0o755); err != nil {
		t.Fatalf("seed stub labyrinth: %v", err)
	}
	// A private PATH, so the stub shadows whatever the host carries — and
	// a test that wants the missing-binary face points PATH at an empty
	// dir instead.
	t.Setenv("PATH", bin)
	t.Setenv("WINGS_TEST_LABYRINTH_LOG", log)
	return log
}

// stubCalls reads a stub's record file back into its argv lines; an absent
// or empty record is zero calls.
func stubCalls(t *testing.T, log string) []string {
	t.Helper()
	b, err := os.ReadFile(log)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("read the stub's call log: %v", err)
	}
	if len(b) == 0 {
		return nil
	}
	return strings.Split(strings.TrimRight(string(b), "\n"), "\n")
}

// TestLabyrinthStatusActivityAttachThenState pins the opening-dispatch
// shape: with a branch the activity attaches the run's branch to the task
// first and stamps the state second, and every call carries the project
// explicitly as -p — the one flag the invocation contract guarantees.
func TestLabyrinthStatusActivityAttachThenState(t *testing.T) {
	log := stubLabyrinth(t)
	in := LabyrinthStatusInput{
		TaskRef: "task-9",
		Project: "proj-x",
		Branch:  "feat/issue-42-20261220-2135",
		State:   "started",
	}
	if err := LabyrinthStatusActivity(context.Background(), in); err != nil {
		t.Fatalf("LabyrinthStatusActivity: %v", err)
	}
	want := []string{
		"attach task-9 feat/issue-42-20261220-2135 -p proj-x",
		"state task-9 started -p proj-x",
	}
	if got := stubCalls(t, log); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("labyrinth calls = %v, want %v (attach first, then state, -p on both)", got, want)
	}
}

// TestLabyrinthStatusActivityStateOnly pins the branchless shape — every
// stamp after the opener: one state write, no attach, -p still present.
func TestLabyrinthStatusActivityStateOnly(t *testing.T) {
	log := stubLabyrinth(t)
	in := LabyrinthStatusInput{TaskRef: "task-9", Project: "proj-x", State: "implemented"}
	if err := LabyrinthStatusActivity(context.Background(), in); err != nil {
		t.Fatalf("LabyrinthStatusActivity: %v", err)
	}
	want := []string{"state task-9 implemented -p proj-x"}
	if got := stubCalls(t, log); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("labyrinth calls = %v, want %v", got, want)
	}
}

// TestLabyrinthStatusActivityEmptyRefStampsNothing pins the write gate
// living in the activity too: an empty ref dispatches nothing at all, so a
// caller that slips past its own gate still cannot shell out.
func TestLabyrinthStatusActivityEmptyRefStampsNothing(t *testing.T) {
	log := stubLabyrinth(t)
	in := LabyrinthStatusInput{Project: "proj-x", State: "failed"}
	if err := LabyrinthStatusActivity(context.Background(), in); err != nil {
		t.Fatalf("LabyrinthStatusActivity(empty ref) = %v, want a no-op nil", err)
	}
	if got := stubCalls(t, log); len(got) != 0 {
		t.Errorf("labyrinth calls = %v, want none (an empty ref stamps nothing)", got)
	}
}

// TestLabyrinthStatusActivityLabyrinthStderrIsTheError pins the one error
// face: a `labyrinth: `-prefixed stderr line on exit 1 surfaces in the
// activity's error — the text a workflow's fail-open task-log note carries.
func TestLabyrinthStatusActivityLabyrinthStderrIsTheError(t *testing.T) {
	stubLabyrinth(t)
	t.Setenv("WINGS_TEST_LABYRINTH_FAIL_ON", "state")
	t.Setenv("WINGS_TEST_LABYRINTH_STDOUT", "stdout must not be surfaced")
	t.Setenv("WINGS_TEST_LABYRINTH_ERR", "labyrinth: unknown state 'started'")
	in := LabyrinthStatusInput{TaskRef: "task-9", Project: "proj-x", State: "started"}
	err := LabyrinthStatusActivity(context.Background(), in)
	if err == nil {
		t.Fatal("LabyrinthStatusActivity = nil error, want the labyrinth stderr surfaced")
	}
	if got, want := err.Error(), "labyrinth state task-9: labyrinth: unknown state 'started'"; got != want {
		t.Errorf("error = %q, want stderr-only diagnostic %q", got, want)
	}
}

// TestLabyrinthStatusActivityOtherFailureIsTheSameChannel pins the other
// nonzero-exit face: diagnostics that are not the normal `labyrinth: ` line
// are still failures, rather than being mistaken for a successful stamp.
func TestLabyrinthStatusActivityOtherFailureIsTheSameChannel(t *testing.T) {
	stubLabyrinth(t)
	t.Setenv("WINGS_TEST_LABYRINTH_FAIL_ON", "state")
	t.Setenv("WINGS_TEST_LABYRINTH_ERR", "database is locked")
	in := LabyrinthStatusInput{TaskRef: "task-9", Project: "proj-x", State: "implemented"}
	err := LabyrinthStatusActivity(context.Background(), in)
	if err == nil {
		t.Fatal("LabyrinthStatusActivity = nil error, want the non-prefixed stderr surfaced")
	}
	if !strings.Contains(err.Error(), "labyrinth state task-9:") || !strings.Contains(err.Error(), "database is locked") {
		t.Errorf("error = %v, want the command named and the raw non-prefixed diagnostic carried", err)
	}
}

// TestLabyrinthStatusActivityAttachFailureSkipsState pins the ordering's
// failure half: an attach that fails ends the activity — the state write
// never dispatches, so a task whose branch binding failed is not also
// stamped with a state the binding contradicts.
func TestLabyrinthStatusActivityAttachFailureSkipsState(t *testing.T) {
	log := stubLabyrinth(t)
	t.Setenv("WINGS_TEST_LABYRINTH_FAIL_ON", "attach")
	t.Setenv("WINGS_TEST_LABYRINTH_ERR", "labyrinth: branch not found in repo")
	in := LabyrinthStatusInput{
		TaskRef: "task-9",
		Project: "proj-x",
		Branch:  "feat/gone",
		State:   "started",
	}
	err := LabyrinthStatusActivity(context.Background(), in)
	if err == nil {
		t.Fatal("LabyrinthStatusActivity = nil error, want the attach failure surfaced")
	}
	if !strings.Contains(err.Error(), "labyrinth attach task-9:") {
		t.Errorf("error = %v, want the attach command named", err)
	}
	if got := stubCalls(t, log); len(got) != 1 {
		t.Errorf("labyrinth calls = %v, want exactly the failed attach (the state write must not dispatch)", got)
	}
}

// TestLabyrinthStatusActivityIgnoresRetentionStderr pins the success face:
// stderr on exit 0 is the retention sweep talking (`pruned N task(s) past
// retention`), not an error — the activity's silent-success contract reads
// the exit code alone.
func TestLabyrinthStatusActivityIgnoresRetentionStderr(t *testing.T) {
	stubLabyrinth(t)
	t.Setenv("WINGS_TEST_LABYRINTH_STDERR", "pruned 3 task(s) past retention")
	in := LabyrinthStatusInput{TaskRef: "task-9", Project: "proj-x", State: "implemented"}
	if err := LabyrinthStatusActivity(context.Background(), in); err != nil {
		t.Fatalf("LabyrinthStatusActivity = %v, want the retention-style stderr on exit 0 ignored", err)
	}
}

// TestLabyrinthStatusActivityMissingBinaryIsTheSameChannel pins the
// fail-open channel's other face: an absent labyrinth binary is an error
// through the same "labyrinth <cmd> <ref>: …" face — the caller's fail-open
// contract only ever sees one error shape, whatever failed underneath.
func TestLabyrinthStatusActivityMissingBinaryIsTheSameChannel(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	in := LabyrinthStatusInput{TaskRef: "task-9", Project: "proj-x", State: "failed"}
	err := LabyrinthStatusActivity(context.Background(), in)
	if err == nil {
		t.Fatal("LabyrinthStatusActivity = nil error, want the missing binary surfaced")
	}
	if !strings.HasPrefix(err.Error(), "labyrinth state task-9: ") {
		t.Errorf("error = %v, want the same labyrinth <cmd> <ref>: prefix the stderr failures carry", err)
	}
}
