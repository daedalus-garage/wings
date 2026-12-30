package activities

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestBranchTipActivityResolvesNamedBranchTip pins the evidence ask: the
// activity answers the named branch's tip hash from the repository —
// refs/heads/<branch>, not wherever HEAD happens to sit — the hash that
// survives the landing as merge evidence. The fixture leaves HEAD on the
// base branch while the named branch sits one commit ahead, so a HEAD
// answer could not pass.
func TestBranchTipActivityResolvesNamedBranchTip(t *testing.T) {
	repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
	base := fixtureBaseBranch(t, repo)
	fixtureGit(t, repo, "checkout", "-q", "-b", "wings/issue-42-1")
	if err := os.WriteFile(filepath.Join(repo, "feature.go"), []byte("the deliverable\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	fixtureGit(t, repo, "add", "-A")
	fixtureGit(t, repo, "-c", "user.name=wings", "-c", "user.email=wings@local", "commit", "-q", "-m", "wings: issue 42")
	fixtureGit(t, repo, "checkout", "-q", base)

	want, err := runGit(context.Background(), "-C", repo, "rev-parse", "--verify", "refs/heads/wings/issue-42-1")
	if err != nil {
		t.Fatalf("fixture rev-parse: %v", err)
	}
	got, err := BranchTipActivity(context.Background(), BranchTipInput{RepoPath: repo, Branch: "wings/issue-42-1"})
	if err != nil {
		t.Fatalf("BranchTipActivity: %v", err)
	}
	if got != strings.TrimSpace(want) {
		t.Errorf("BranchTipActivity = %q, want the branch tip %q", got, strings.TrimSpace(want))
	}
	// The base branch resolves to its own tip — a distinct commit, so the
	// answer above was decided by the branch name, not by HEAD.
	baseTip, err := BranchTipActivity(context.Background(), BranchTipInput{RepoPath: repo, Branch: base})
	if err != nil {
		t.Fatalf("BranchTipActivity(base): %v", err)
	}
	if baseTip == got {
		t.Errorf("BranchTipActivity(base) = %q, want the base tip — a commit distinct from the branch tip", baseTip)
	}
}

// TestBranchTipActivityUnknownBranchIsTheErrorFace pins the error face: a
// branch the repository does not carry fails the resolve with the branch
// named and an empty result — the fail-open caller logs it and re-stamps
// branch-only, never a wrong hash.
func TestBranchTipActivityUnknownBranchIsTheErrorFace(t *testing.T) {
	repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
	got, err := BranchTipActivity(context.Background(), BranchTipInput{RepoPath: repo, Branch: "wings/gone"})
	if err == nil {
		t.Fatal("BranchTipActivity(unknown branch) = nil error, want the resolve to fail")
	}
	if !strings.Contains(err.Error(), "wings/gone") {
		t.Errorf("error = %v, want the branch named", err)
	}
	if got != "" {
		t.Errorf("result = %q, want empty on the error face", got)
	}
}

// TestCommitAcceptedWorkActivity pins the acceptance-commit activity's git
// face: the worktree's whole diff is staged and committed with the forced
// wings identity and the workflow-composed message, the new HEAD coming
// back for the workflow's diff base to follow — and a clean tree (the
// approved no-op round) is a completed round, not a failure: the commit is
// skipped and the branch stays where it was.
func TestCommitAcceptedWorkActivity(t *testing.T) {
	t.Run("the accepted diff commits as wings", func(t *testing.T) {
		repo := gitRepoWithCommit(t, map[string]string{"adder.go": "package main\n"})
		// The accepted round's face: a tracked edit plus an untracked new
		// file — the add -A staging must carry both.
		if err := os.WriteFile(filepath.Join(repo, "adder.go"), []byte("package main // accepted\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(repo, "notes.md"), []byte("notes\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		base, err := runGit(context.Background(), "-C", repo, "rev-parse", "HEAD")
		if err != nil {
			t.Fatalf("fixture rev-parse: %v", err)
		}

		head, err := CommitAcceptedWorkActivity(context.Background(), CommitAcceptedWorkInput{
			WorktreePath: repo,
			Authorship:   true,
			Message:      "wings: tiny subtask 1 accepted",
		})
		if err != nil {
			t.Fatalf("CommitAcceptedWorkActivity: %v", err)
		}
		if head == "" || head == strings.TrimSpace(base) {
			t.Fatalf("head = %q, want the new commit's sha (base %s)", head, strings.TrimSpace(base))
		}
		out, err := runGit(context.Background(), "-C", repo, "log", "-1", "--format=%an|%ae|%s")
		if err != nil {
			t.Fatalf("git log: %v", err)
		}
		if got, want := strings.TrimSpace(out), "wings|wings@local|wings: tiny subtask 1 accepted"; got != want {
			t.Errorf("HEAD commit = %q, want %q (the forced wings identity and the sub-task-naming message)", got, want)
		}
		names, err := runGit(context.Background(), "-C", repo, "show", "--name-only", "--format=", "HEAD")
		if err != nil {
			t.Fatalf("git show: %v", err)
		}
		for _, want := range []string{"adder.go", "notes.md"} {
			if !strings.Contains(names, want) {
				t.Errorf("commit files = %q, want %q carried (the add -A staging face)", names, want)
			}
		}
	})

	t.Run("a clean tree skips the commit and keeps HEAD", func(t *testing.T) {
		repo := gitRepoWithCommit(t, map[string]string{"adder.go": "package main\n"})
		base, err := runGit(context.Background(), "-C", repo, "rev-parse", "HEAD")
		if err != nil {
			t.Fatalf("fixture rev-parse: %v", err)
		}

		head, err := CommitAcceptedWorkActivity(context.Background(), CommitAcceptedWorkInput{
			WorktreePath: repo,
			Authorship:   true,
			Message:      "wings: tiny subtask 1 accepted",
		})
		if err != nil {
			t.Fatalf("CommitAcceptedWorkActivity: %v", err)
		}
		if head == "" || head != strings.TrimSpace(base) {
			t.Errorf("head = %q, want the unchanged base %q — a clean tree is a completed round, not a failure", head, strings.TrimSpace(base))
		}
		count, err := runGit(context.Background(), "-C", repo, "rev-list", "--count", "HEAD")
		if err != nil {
			t.Fatalf("git rev-list: %v", err)
		}
		if got := strings.TrimSpace(count); got != "1" {
			t.Errorf("commit count = %s, want 1 — the clean tree committed nothing", got)
		}
	})
}
