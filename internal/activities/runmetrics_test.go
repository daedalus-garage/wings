package activities

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestCountDeliverableFilesActivityCounts pins the completion-time file
// stamp's figures on a real worktree carrying every shape the ruling
// names: new files (a root text file, a nested one, a binary one) count
// as created; a modification, a deletion, a same-content rename (delete +
// identical new file — git's rename detection folds it into R100 at diff
// time, no staging needed), and a modified binary count inside changed —
// deletions and renames deliberately never broken out. The collection
// must also hand the worktree back exactly as it measured it: the index
// empty (the intent-to-add entries dropped by the reset) and the status
// byte-identical to before the call, the new files back to plain
// untracked — the finalize commit that follows stages from a clean index.
func TestCountDeliverableFilesActivityCounts(t *testing.T) {
	ctx := context.Background()
	dir := gitRepoWithCommit(t, map[string]string{
		"main.go":     "package main\n",
		"gone.txt":    "delete me\n",
		"renamer.txt": "rename me\n",
		"keeper.bin":  "\x00\x01binary base\x00",
	})
	rewrite := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rewrite("main.go", "package main // changed\n")
	rewrite("keeper.bin", "\x00\x01binary changed\x00\x02")
	if err := os.Remove(filepath.Join(dir, "gone.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "renamer.txt")); err != nil {
		t.Fatal(err)
	}
	rewrite("renamed.txt", "rename me\n") // byte-identical to the deleted side → R100
	rewrite("new.go", "package new\n")
	rewrite("brand.bin", "\x00\x09new binary\x00")
	if err := os.MkdirAll(filepath.Join(dir, "pkg", "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	rewrite(filepath.Join("pkg", "nested", "deep.go"), "package deep\n")

	// The reference status is captured before the call: the collection may
	// stage intent-to-add entries while measuring, but must leave the
	// worktree's index and status exactly as it found them.
	statusBefore, err := runGit(ctx, "-C", dir, "status", "--porcelain")
	if err != nil {
		t.Fatalf("git status: %v", err)
	}

	counts, err := CountDeliverableFilesActivity(ctx, DeliverableCountInput{WorktreePath: dir})
	if err != nil {
		t.Fatalf("CountDeliverableFilesActivity: %v", err)
	}
	if counts.Created != 3 || counts.Changed != 4 {
		t.Errorf("counts = %d created, %d changed; want 3 created (new.go, pkg/nested/deep.go, brand.bin) and 4 changed (main.go, gone.txt's deletion, renamer.txt → renamed.txt, keeper.bin) — deletions and renames count inside changed",
			counts.Created, counts.Changed)
	}

	staged, err := runGit(ctx, "-C", dir, "diff", "--cached")
	if err != nil {
		t.Fatalf("git diff --cached: %v", err)
	}
	if staged != "" {
		t.Errorf("the index kept staged entries after counting: %q — the reset must restore it", staged)
	}
	statusAfter, err := runGit(ctx, "-C", dir, "status", "--porcelain")
	if err != nil {
		t.Fatalf("git status after the count: %v", err)
	}
	if statusAfter != statusBefore {
		t.Errorf("the worktree's status changed across the count:\nbefore: %q\nafter:  %q", statusBefore, statusAfter)
	}
	if !strings.Contains(statusAfter, "?? new.go") {
		t.Errorf("status = %q, want the new files back to plain untracked (??), not intent-to-add", statusAfter)
	}
}

// TestCountDeliverableFilesActivityFallsBackToTheBranchDiff pins the
// deliverable-base fallback on a real repository: a clean worktree whose
// deliverable lives wholly in branch commits — the continued-run shape —
// counts from anchor...HEAD, exactly the range its reviewer saw. The
// same clean worktree without a recorded anchor is the legitimate no-op
// (an approved round whose diff is empty): zeros, never an error. Either
// way the worktree comes back clean.
func TestCountDeliverableFilesActivityFallsBackToTheBranchDiff(t *testing.T) {
	ctx := context.Background()
	dir := gitRepoWithCommit(t, map[string]string{"main.go": "package main\n"})
	base, err := runGit(ctx, "-C", dir, "rev-parse", "HEAD")
	if err != nil {
		t.Fatalf("rev-parse HEAD: %v", err)
	}

	counts, err := CountDeliverableFilesActivity(ctx, DeliverableCountInput{WorktreePath: dir})
	if err != nil {
		t.Fatalf("CountDeliverableFilesActivity without an anchor: %v", err)
	}
	if counts != (DeliverableFileCounts{}) {
		t.Errorf("a clean no-anchor worktree counted %+v, want zeros — an empty diff is a no-op round here, never the uncollectable sentinel", counts)
	}

	// The deliverable moves into branch commits: HEAD's diff empties out,
	// and only the anchor range still sees the work.
	if err := os.WriteFile(filepath.Join(dir, "committed.go"), []byte("package committed\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"add", "-A"},
		{"-c", "user.name=wings", "-c", "user.email=wings@local", "commit", "-q", "-m", "branch work"},
	} {
		if _, err := runGit(ctx, append([]string{"-C", dir}, args...)...); err != nil {
			t.Fatalf("git %v: %v", args, err)
		}
	}

	counts, err = CountDeliverableFilesActivity(ctx, DeliverableCountInput{WorktreePath: dir, Anchor: strings.TrimSpace(base)})
	if err != nil {
		t.Fatalf("CountDeliverableFilesActivity with the anchor: %v", err)
	}
	if counts.Created != 1 || counts.Changed != 0 {
		t.Errorf("fallback counts = %+v, want the branch commit's committed.go as 1 created", counts)
	}
	status, err := runGit(ctx, "-C", dir, "status", "--porcelain")
	if err != nil {
		t.Fatalf("git status: %v", err)
	}
	if strings.TrimSpace(status) != "" {
		t.Errorf("the anchored count left worktree state behind: %q", status)
	}
}

// TestParseNameStatus pins the listing's classification: only A creates;
// M, D, T, and the score-suffixed rename/copy forms (R100, C75, R093)
// all count inside changed — the deletion-counts-as-changed ruling's
// face. Blank lines contribute nothing and an empty listing is zeros.
func TestParseNameStatus(t *testing.T) {
	got := parseNameStatus("" +
		"A\tnew.go\n" +
		"M\tmain.go\n" +
		"D\tgone.txt\n" +
		"T\ttype.txt\n" +
		"R100\told.txt\trenamed.txt\n" +
		"C75\torig.txt\tcopy.txt\n" +
		"R093\tpartial.txt\tmoved.txt\n" +
		"\n")
	want := DeliverableFileCounts{Created: 1, Changed: 6}
	if got != want {
		t.Errorf("parseNameStatus = %+v, want %+v — only A creates; D/T/R/C (score-suffixed or not) count inside changed", got, want)
	}
	if got := parseNameStatus(""); got != (DeliverableFileCounts{}) {
		t.Errorf("parseNameStatus(empty) = %+v, want zeros", got)
	}
}
