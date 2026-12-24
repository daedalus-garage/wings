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
