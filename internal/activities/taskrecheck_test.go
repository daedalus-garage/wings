package activities

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/daedalus-garage/wings/internal/config"
)

// resolvedLabyrinthTask is the shape the CLI resolves for a -l run: the
// task's title, brief, and full description — the text the opening prompt
// embeds and the snapshot the run's worktree must carry.
const resolvedLabyrinthTask = `Open the mid-work recheck gate

Brief: a round whose prompt lost the task text must still recheck it.

Full description:
1. Resolve the labyrinth task at submit.
2. Write the snapshot where every mid-work round can read it.
3. Never let the snapshot reach the branch or a review diff.
`

// createLabyrinthWorktree creates one real worktree carrying the given
// resolved task text (empty — a run without -l), the fixture both round
// subtests build on: the file's presence is what gates the mount and the
// standing prompt line, so the fixture must be the creation's own output,
// not a hand-placed stand-in.
func createLabyrinthWorktree(t *testing.T, taskText string) string {
	t.Helper()
	fakeHome(t)
	repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
	out, err := CreateWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:          repo,
		TaskQueue:         "wings",
		IssueID:           "42",
		BranchName:        "feat/issue-42-123",
		LabyrinthTaskText: taskText,
	})
	if err != nil {
		t.Fatalf("CreateWorktreeActivity: %v", err)
	}
	return out.WorktreePath
}

// TestLabyrinthTaskRecheckFile pins the -l run's in-run recheck artifact at
// the creation seam: a run carrying the resolved task text writes it
// verbatim into <worktree>/.dh/task.md, and .dh/ rides the worktree's
// info/exclude — git itself agrees (check-ignore), the tree stays clean
// even after the preserve path's add -A (the snapshot can never reach a
// preserved branch or a review diff), and the hands stage's later
// re-exclusion of the shared scratch dir appends nothing. A run without
// -l writes nothing at all: no file, no scratch dir, no exclude entry.
func TestLabyrinthTaskRecheckFile(t *testing.T) {
	t.Run("a -l run writes the verbatim snapshot and hides .dh from git", func(t *testing.T) {
		wt := createLabyrinthWorktree(t, resolvedLabyrinthTask)

		data, err := os.ReadFile(taskRecheckPath(wt))
		if err != nil {
			t.Fatalf("read task recheck file: %v", err)
		}
		if string(data) != resolvedLabyrinthTask {
			t.Errorf("task file = %q, want the resolved task text verbatim (title, brief, full description)", data)
		}

		exData, err := os.ReadFile(gitInfoExclude(t, wt))
		if err != nil {
			t.Fatalf("read exclude: %v", err)
		}
		if got := strings.Count(string(exData), taskScratchDir+"/\n"); got != 1 {
			t.Errorf("exclude carries %s/ %d times, want exactly once: %q", taskScratchDir, got, exData)
		}
		ignOut, err := exec.Command("git", "-C", wt, "check-ignore", "-q", filepath.Join(taskScratchDir, "task.md")).CombinedOutput()
		if err != nil {
			t.Errorf("git check-ignore %s/task.md failed: %v: %s", taskScratchDir, err, ignOut)
		}
		// The preserve path stages with add -A — the exclusion must keep
		// the snapshot out of the index and the status it feeds.
		fixtureGit(t, wt, "add", "-A")
		if staged, err := runGit(context.Background(), "-C", wt, "diff", "--cached", "--name-only"); err != nil || strings.TrimSpace(staged) != "" {
			t.Errorf("add -A staged %q (%v), want nothing — the snapshot must never reach a commit", staged, err)
		}
		if status, err := runGit(context.Background(), "-C", wt, "status", "--porcelain"); err != nil || strings.TrimSpace(status) != "" {
			t.Errorf("git status after the write = %q (%v), want a clean tree", status, err)
		}

		// The hands provider stages into the same scratch dir later in the
		// run and re-asks for the same exclusion — still exactly once.
		if err := excludeAgentArtifacts(wt, handsScratchDir); err != nil {
			t.Fatalf("excludeAgentArtifacts(hands stage): %v", err)
		}
		exData, err = os.ReadFile(gitInfoExclude(t, wt))
		if err != nil {
			t.Fatalf("reread exclude: %v", err)
		}
		if got := strings.Count(string(exData), taskScratchDir+"/\n"); got != 1 {
			t.Errorf("exclude carries %s/ %d times after the hands stage, want still exactly once: %q", taskScratchDir, got, exData)
		}
	})

	t.Run("a run without -l writes nothing and excludes nothing", func(t *testing.T) {
		wt := createLabyrinthWorktree(t, "")

		if _, err := os.Stat(taskRecheckPath(wt)); !os.IsNotExist(err) {
			t.Errorf("task file stat err = %v, want nothing written without -l", err)
		}
		if _, err := os.Stat(filepath.Join(wt, taskScratchDir)); !os.IsNotExist(err) {
			t.Errorf("scratch dir stat err = %v, want no dir without -l", err)
		}
		exData, err := os.ReadFile(gitInfoExclude(t, wt))
		if err != nil {
			t.Fatalf("read exclude: %v", err)
		}
		if strings.Contains(string(exData), taskScratchDir+"/") {
			t.Errorf("exclude gained %s/ without -l: %q", taskScratchDir, exData)
		}
		if status, err := runGit(context.Background(), "-C", wt, "status", "--porcelain"); err != nil || strings.TrimSpace(status) != "" {
			t.Errorf("git status = %q (%v), want a clean tree", status, err)
		}
	})
}

// TestLabyrinthTaskRecheckRound pins the jailed-round channel: on a -l
// run's worktree the round's jail maps the snapshot read-only over its own
// worktree path (--map <path>:<path> — the demotion that keeps one round
// from clobbering the snapshot a later round rechecks) ahead of the "--"
// terminator, and the prompt carries the standing line naming .dh/task.md,
// so a mid-work round whose prompt no longer carries the task rechecks it
// from the file. On a run without -l nothing rides: no map, and the
// prompt stays byte-identical to the round's own text.
func TestLabyrinthTaskRecheckRound(t *testing.T) {
	t.Run("a -l round mounts the snapshot read-only and the prompt names it", func(t *testing.T) {
		scrubBugFilingEnv(t)
		t.Setenv(config.AIMemoryStateEnv, "")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")
		wt := createLabyrinthWorktree(t, resolvedLabyrinthTask)

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		taskFile := taskRecheckPath(wt)
		specs := flagValues(calls[0].Args, "--map")
		if len(specs) != 1 || specs[0] != taskFile+":"+taskFile {
			t.Fatalf("--map = %v, want exactly the snapshot demotion %q", specs, taskFile+":"+taskFile)
		}
		if term := slices.Index(calls[0].Args, "--"); term == -1 || term < slices.Index(calls[0].Args, "--map") {
			t.Errorf("the snapshot --map is not before the -- terminator in %v", calls[0].Args)
		}
		if !strings.HasPrefix(calls[0].Stdin, "fix the bug") {
			t.Errorf("prompt %q does not start with the round's own prompt", calls[0].Stdin)
		}
		if !strings.Contains(calls[0].Stdin, taskRecheckNote) {
			t.Errorf("prompt %q carries no task-recheck line", calls[0].Stdin)
		}
	})

	t.Run("a round without the snapshot mounts nothing and the prompt stays bare", func(t *testing.T) {
		scrubBugFilingEnv(t)
		t.Setenv(config.AIMemoryStateEnv, "")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")
		wt := createLabyrinthWorktree(t, "")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		calls := readCalls(t, log)
		if len(calls) == 0 {
			t.Fatalf("ai-jail not called — the bare round must launch for the no-map/no-note pins to be real")
		}
		for _, call := range calls {
			if slices.Contains(call.Args, "--map") {
				t.Errorf("args %v carry --map without -l", call.Args)
			}
			if call.Stdin != "fix the bug" {
				t.Errorf("stdin = %q, want the bare prompt — no task, no note", call.Stdin)
			}
		}
	})
}

// TestLabyrinthTaskRecheckHandsGrants pins the daemon-side demotion: a
// hands serve composed on a -l run's worktree carries the same read-only
// --map of the snapshot the one-shot builder appends, so hands rounds get
// the identical guard — and the file's presence is the gate, not a run
// input: the file exists from worktree creation (before any ensure), so
// the grant key stays stable across the run's rounds. Without the
// snapshot the grants carry no map.
func TestLabyrinthTaskRecheckHandsGrants(t *testing.T) {
	roundEnv := func(wt string) []string {
		return []string{"PATH=/bin", "HOME=" + wt, "OPENAI_BASE_URL=https://api.example/v1", "OPENAI_API_KEY=sk"}
	}

	t.Run("hands rounds carry the read-only snapshot map", func(t *testing.T) {
		t.Setenv(config.AIMemoryStateEnv, "")
		wt := gitRepo(t)
		if err := os.MkdirAll(filepath.Join(wt, taskScratchDir), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(taskRecheckPath(wt), []byte(resolvedLabyrinthTask), 0o644); err != nil {
			t.Fatal(err)
		}
		args, _, err := handsServeGrants(context.Background(), wt, roundEnv(wt), "", nil)
		if err != nil {
			t.Fatalf("handsServeGrants: %v", err)
		}
		taskFile := taskRecheckPath(wt)
		specs := flagValues(args, "--map")
		if len(specs) != 1 || specs[0] != taskFile+":"+taskFile {
			t.Errorf("--map = %v, want exactly the snapshot demotion %q", specs, taskFile+":"+taskFile)
		}
	})

	t.Run("no snapshot, no map", func(t *testing.T) {
		t.Setenv(config.AIMemoryStateEnv, "")
		wt := gitRepo(t)
		args, _, err := handsServeGrants(context.Background(), wt, roundEnv(wt), "", nil)
		if err != nil {
			t.Fatalf("handsServeGrants: %v", err)
		}
		if specs := flagValues(args, "--map"); len(specs) != 0 {
			t.Errorf("--map = %v, want none without -l", specs)
		}
	})
}
