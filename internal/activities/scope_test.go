package activities

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// testFilePatterns is the tests' name for the production test-file policy:
// the scope and digest tests judge paths against exactly the set the flows
// carry (repro.go TestPathPatterns is the single source), so the alias
// keeps the two from drifting.
var testFilePatterns = TestPathPatterns

// TestMatchPathPolicy pins the glob semantics the write-scope policy and
// the test-path policy both lean on: a trailing slash matches the whole
// subtree, a pattern containing a slash matches the full path, and a bare
// pattern matches the file name at any depth.
func TestMatchPathPolicy(t *testing.T) {
	for _, c := range []struct {
		path     string
		patterns []string
		want     bool
	}{
		{"docs/design.md", []string{"docs/"}, true},
		{"docs/deep/design.md", []string{"docs/"}, true},
		{"docs/design.md", []string{"docs/*.md"}, true},
		{"docs/deep/design.md", []string{"docs/*.md"}, false},
		{"src/util/Makefile", []string{"Makefile"}, true},
		{"main.go", []string{"*.go"}, true},
		{"main.go", []string{"docs/"}, false},
		{"main.go", nil, false},
	} {
		if got := matchPathPolicy(c.path, c.patterns); got != c.want {
			t.Errorf("matchPathPolicy(%q, %v) = %v, want %v", c.path, c.patterns, got, c.want)
		}
	}
}

// TestFlowScopedNames pins the flow segment in every per-issue derived
// name: a flow-scoped run namespaces its worktree directory and aborted
// branch so concurrent flows on one issue can neither collide with nor
// clean up each other's state; the empty flow keeps the legacy unscoped
// names.
func TestFlowScopedNames(t *testing.T) {
	aborted, err := AbortedBranchNameFor("42", "investigate")
	if err != nil || aborted != "aborted/investigate-issue-42" {
		t.Errorf("AbortedBranchNameFor(42, investigate) = %q, %v, want aborted/investigate-issue-42", aborted, err)
	}
	legacy, err := AbortedBranchNameFor("42", "")
	if err != nil || legacy != "aborted/issue-42" {
		t.Errorf("AbortedBranchNameFor(42, \"\") = %q, %v, want the legacy aborted/issue-42", legacy, err)
	}

	home := fakeHome(t)
	p, err := worktreePathFor("wings", "42", "test-only")
	if err != nil {
		t.Fatalf("worktreePathFor: %v", err)
	}
	if want := filepath.Join(home, ".wings", "worktrees", "wings", "test-only-issue-42"); p != want {
		t.Errorf("worktreePathFor flow-scoped = %q, want %q", p, want)
	}
	if _, err := worktreePathFor("wings", "42", "bad/flow"); err == nil {
		t.Error("flow segment bad/flow should be rejected like any path component")
	}
}

// gitRepoWithCommit turns a temp dir into a git repository with one commit
// carrying the given files — the base tree the gates diff against.
func gitRepoWithCommit(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := gitRepo(t)
	for name, content := range files {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	git("add", "-A")
	git("-c", "user.name=wings", "-c", "user.email=wings@local", "commit", "-q", "-m", "base")
	return dir
}

// registeredWorktrees counts the worktrees git still lists for a repo —
// a teardown leak would leave more than the one main entry.
func registeredWorktrees(t *testing.T, repo string) int {
	t.Helper()
	out, err := exec.Command("git", "-C", repo, "worktree", "list", "--porcelain").CombinedOutput()
	if err != nil {
		t.Fatalf("git worktree list: %v: %s", err, out)
	}
	n := 0
	for line := range strings.SplitSeq(string(out), "\n") {
		if strings.HasPrefix(line, "worktree ") {
			n++
		}
	}
	return n
}

// TestVerifyWriteScopeActivity pins the structural write-scope gate: the
// diff (tracked changes plus untracked files) is judged against the flow's
// frozen and allowed path sets, wings's own sandbox litter never counts,
// and an empty policy leaves any diff untouched.
func TestVerifyWriteScopeActivity(t *testing.T) {
	setup := func(t *testing.T) string {
		repo := gitRepoWithCommit(t, map[string]string{
			"main.go":        "package main\n",
			"docs/readme.md": "docs\n",
		})
		// A tracked change outside the allowed set, an untracked new test
		// file inside the frozen set, and wings's own litter.
		if err := os.WriteFile(filepath.Join(repo, "main.go"), []byte("package main // changed\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(repo, "new_test.go"), []byte("package main\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(repo, ".ai-jail"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(repo, ".ai-jail", "junk"), []byte("litter\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		return repo
	}

	t.Run("violations", func(t *testing.T) {
		repo := setup(t)
		res, err := VerifyWriteScopeActivity(context.Background(), ScopeCheckInput{
			WorktreePath: repo,
			Allowed:      []string{"docs/"},
			Frozen:       []string{"*_test.go"},
		})
		if err != nil {
			t.Fatalf("VerifyWriteScopeActivity: %v", err)
		}
		want := []string{
			"main.go: outside this flow's allowed paths",
			"new_test.go: frozen path — this flow may not change it",
		}
		if len(res.Violations) != len(want) {
			t.Fatalf("violations = %v, want %v", res.Violations, want)
		}
		for i, w := range want {
			if res.Violations[i] != w {
				t.Errorf("violation %d = %q, want %q", i, res.Violations[i], w)
			}
		}
	})

	t.Run("unrestricted", func(t *testing.T) {
		repo := setup(t)
		res, err := VerifyWriteScopeActivity(context.Background(), ScopeCheckInput{WorktreePath: repo})
		if err != nil {
			t.Fatalf("VerifyWriteScopeActivity: %v", err)
		}
		if len(res.Violations) != 0 {
			t.Errorf("violations = %v, want none without a policy", res.Violations)
		}
	})

	// The folder-grant split's contract at the gate it feeds: a diff
	// confined to a granted in-repo directory sits outside the flow's base
	// policy (the pre-split shape that parked runs at finalize), and the
	// policy extended by the grant's repo-relative prefix — the exact list
	// the submit seam ships in the run input — admits exactly that diff.
	t.Run("a diff under an in-repo grant passes the extended policy", func(t *testing.T) {
		repo := gitRepoWithCommit(t, map[string]string{
			"main.go":        "package main\n",
			"docs/readme.md": "docs\n",
		})
		spec := filepath.Join(repo, "specs", "round.md")
		if err := os.MkdirAll(filepath.Dir(spec), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(spec, []byte("# round\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		base, err := VerifyWriteScopeActivity(context.Background(), ScopeCheckInput{
			WorktreePath: repo,
			Allowed:      []string{"docs/"},
		})
		if err != nil {
			t.Fatalf("VerifyWriteScopeActivity(base): %v", err)
		}
		if len(base.Violations) != 1 || !strings.Contains(base.Violations[0], "specs/round.md") {
			t.Fatalf("base-policy violations = %v, want exactly the granted file flagged", base.Violations)
		}

		extended, err := VerifyWriteScopeActivity(context.Background(), ScopeCheckInput{
			WorktreePath: repo,
			Allowed:      []string{"docs/", "specs/"},
		})
		if err != nil {
			t.Fatalf("VerifyWriteScopeActivity(extended): %v", err)
		}
		if len(extended.Violations) != 0 {
			t.Errorf("extended-policy violations = %v, want none — the grant licenses its own directory", extended.Violations)
		}
	})
}

// TestVerifyWriteScopeActivityPlanArtifact pins the plan-artifact
// exemption's activity face — the regression that parked
// dino-tiny-bootstrap at its first acceptance. The tiny planner writes
// TINY-PLAN.md into the same worktree every sub-task's gate checks (the
// tiny_plan contract): untracked, no sub-task's target, and not in the
// run's AllowedPaths — the flow's own delivery tripped its own gate. The
// flow's allowed set (the sub-task's targets plus the plan artifact) must
// admit exactly that diff against a real git worktree, and the same
// worktree with an extra out-of-scope file must still violate.
func TestVerifyWriteScopeActivityPlanArtifact(t *testing.T) {
	// The incident's diff face: a committed base, the planner's TINY-PLAN.md
	// and the sub-task's new target file untracked on top.
	repo := gitRepoWithCommit(t, map[string]string{"main.go": "package main\n"})
	files := map[string]string{
		"TINY-PLAN.md": "Sub-task 1 (implement, adder.go): add the adder.\n",
		"adder.go":     "package main\n",
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(repo, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("the plan artifact and the sub-task's targets pass", func(t *testing.T) {
		res, err := VerifyWriteScopeActivity(context.Background(), ScopeCheckInput{
			WorktreePath: repo,
			// The tiny flow's allowed set at the first acceptance: the
			// sub-task's targets plus the flow's own plan artifact.
			Allowed: []string{"adder.go", "TINY-PLAN.md"},
		})
		if err != nil {
			t.Fatalf("VerifyWriteScopeActivity: %v", err)
		}
		if len(res.Violations) != 0 {
			t.Errorf("violations = %v, want none — the flow's own plan artifact must never trip its own gate", res.Violations)
		}
	})

	t.Run("an out-of-scope extra file in the same worktree still violates", func(t *testing.T) {
		if err := os.WriteFile(filepath.Join(repo, "extra.go"), []byte("package main\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		res, err := VerifyWriteScopeActivity(context.Background(), ScopeCheckInput{
			WorktreePath: repo,
			Allowed:      []string{"adder.go", "TINY-PLAN.md"},
		})
		if err != nil {
			t.Fatalf("VerifyWriteScopeActivity: %v", err)
		}
		want := []string{"extra.go: outside this flow's allowed paths"}
		if len(res.Violations) != len(want) || res.Violations[0] != want[0] {
			t.Errorf("violations = %v, want exactly %v — only the out-of-scope file flags, the plan artifact and the target stay clean", res.Violations, want)
		}
	})
}

// TestVerifyWriteScopeActivityDeletions pins the deletion face of the
// structural write-scope gate: a Before-listed path gone from the worktree is
// judged by the same policy as a written one and reported as Deletions, while
// a path still present and a removal that breaches no policy yield none.
func TestVerifyWriteScopeActivityDeletions(t *testing.T) {
	t.Run("a before-listed test file that vanished is a frozen-path deletion", func(t *testing.T) {
		repo := gitRepoWithCommit(t, map[string]string{
			"main.go": "package main\n",
		})
		// an untracked test file that existed before the round, removed during it
		p := filepath.Join(repo, "extra_test.go")
		if err := os.WriteFile(p, []byte("package main\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(p); err != nil {
			t.Fatal(err)
		}
		res, err := VerifyWriteScopeActivity(context.Background(), ScopeCheckInput{
			WorktreePath: repo,
			Before:       []string{"extra_test.go"},
			Frozen:       testFilePatterns,
		})
		if err != nil {
			t.Fatalf("VerifyWriteScopeActivity: %v", err)
		}
		want := []string{"extra_test.go: deleted during the round — frozen path — this flow may not change it"}
		if len(res.Deletions) != len(want) {
			t.Fatalf("Deletions = %v, want %v", res.Deletions, want)
		}
		if res.Deletions[0] != want[0] {
			t.Errorf("Deletions[0] = %q, want %q", res.Deletions[0], want[0])
		}
	})

	t.Run("a before-listed production file vanished outside the allowed set is a deletion", func(t *testing.T) {
		repo := gitRepoWithCommit(t, map[string]string{
			"main.go": "package main\n",
		})
		p := filepath.Join(repo, "extra.go")
		if err := os.WriteFile(p, []byte("package main\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(p); err != nil {
			t.Fatal(err)
		}
		// tester direction: only test files allowed; a production file is outside
		res, err := VerifyWriteScopeActivity(context.Background(), ScopeCheckInput{
			WorktreePath: repo,
			Before:       []string{"extra.go"},
			Allowed:      testFilePatterns,
		})
		if err != nil {
			t.Fatalf("VerifyWriteScopeActivity: %v", err)
		}
		want := []string{"extra.go: deleted during the round — outside this flow's allowed paths"}
		if len(res.Deletions) != len(want) {
			t.Fatalf("Deletions = %v, want %v", res.Deletions, want)
		}
		if res.Deletions[0] != want[0] {
			t.Errorf("Deletions[0] = %q, want %q", res.Deletions[0], want[0])
		}
	})

	t.Run("a before-listed path still present is not a deletion", func(t *testing.T) {
		repo := gitRepoWithCommit(t, map[string]string{
			"main.go": "package main\n",
		})
		p := filepath.Join(repo, "extra.go")
		if err := os.WriteFile(p, []byte("package main\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		res, err := VerifyWriteScopeActivity(context.Background(), ScopeCheckInput{
			WorktreePath: repo,
			Before:       []string{"extra.go"},
			Frozen:       testFilePatterns,
		})
		if err != nil {
			t.Fatalf("VerifyWriteScopeActivity: %v", err)
		}
		if len(res.Deletions) != 0 {
			t.Errorf("Deletions = %v, want none — the before-listed path is still present", res.Deletions)
		}
	})

	t.Run("a deletion breaching no policy yields none", func(t *testing.T) {
		repo := gitRepoWithCommit(t, map[string]string{
			"main.go": "package main\n",
		})
		p := filepath.Join(repo, "extra.go")
		if err := os.WriteFile(p, []byte("package main\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(p); err != nil {
			t.Fatal(err)
		}
		// dev direction: test files frozen, nothing allowed-listed; a non-test
		// file's removal breaches no policy
		res, err := VerifyWriteScopeActivity(context.Background(), ScopeCheckInput{
			WorktreePath: repo,
			Before:       []string{"extra.go"},
			Frozen:       testFilePatterns,
		})
		if err != nil {
			t.Fatalf("VerifyWriteScopeActivity: %v", err)
		}
		if len(res.Deletions) != 0 {
			t.Errorf("Deletions = %v, want none — the removal breaches no policy", res.Deletions)
		}
	})
}

// TestChangedFilesActivity pins the policy-free changed-path listing: untracked
// files are listed and wings's own sandbox litter (.ai-jail, coverage.out) is
// excluded so the gate never fails over the jail's litter.
func TestChangedFilesActivity(t *testing.T) {
	repo := gitRepoWithCommit(t, map[string]string{
		"main.go": "package main\n",
	})
	// an untracked new file the round added
	if err := os.WriteFile(filepath.Join(repo, "new.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// wings's own litter, excluded from the listing
	if err := os.MkdirAll(filepath.Join(repo, ".ai-jail"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, ".ai-jail", "junk"), []byte("litter\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "coverage.out"), []byte("coverage\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := ChangedFilesActivity(context.Background(), repo)
	if err != nil {
		t.Fatalf("ChangedFilesActivity: %v", err)
	}
	want := []string{"new.go"}
	if len(got) != len(want) {
		t.Fatalf("ChangedFilesActivity = %v, want %v", got, want)
	}
	if got[0] != want[0] {
		t.Errorf("ChangedFilesActivity = %v, want %v", got, want)
	}
}

// TestProductionDiffDigestActivity pins the MISROUTED_PHASE breaker's
// evidence engine: the digest excludes test files, moves on a production
// content change, and moves on a production deletion. An empty digest is the
// no-evidence posture, never a match.
func TestProductionDiffDigestActivity(t *testing.T) {
	t.Run("unchanged when only a test file changes", func(t *testing.T) {
		repo := gitRepoWithCommit(t, map[string]string{
			"main.go":   "package main\n",
			"a_test.go": "package main\n",
		})
		if err := os.WriteFile(filepath.Join(repo, "a_test.go"), []byte("package main\n// v1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		d1, err := ProductionDiffDigestActivity(context.Background(), ProdDiffDigestInput{
			WorktreePath: repo,
			Exclude:      testFilePatterns,
		})
		if err != nil {
			t.Fatalf("ProductionDiffDigestActivity: %v", err)
		}
		if err := os.WriteFile(filepath.Join(repo, "a_test.go"), []byte("package main\n// v2\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		d2, err := ProductionDiffDigestActivity(context.Background(), ProdDiffDigestInput{
			WorktreePath: repo,
			Exclude:      testFilePatterns,
		})
		if err != nil {
			t.Fatalf("ProductionDiffDigestActivity: %v", err)
		}
		if d1 != d2 {
			t.Errorf("digest = %q, want unchanged across test-file-only edits", d1)
		}
		if d1 == "" {
			t.Error("digest is empty; an empty digest is the no-evidence posture, not a match")
		}
	})

	t.Run("moves on a production content change", func(t *testing.T) {
		repo := gitRepoWithCommit(t, map[string]string{
			"main.go": "package main\n// v1\n",
		})
		d1, err := ProductionDiffDigestActivity(context.Background(), ProdDiffDigestInput{
			WorktreePath: repo,
			Exclude:      testFilePatterns,
		})
		if err != nil {
			t.Fatalf("ProductionDiffDigestActivity: %v", err)
		}
		if err := os.WriteFile(filepath.Join(repo, "main.go"), []byte("package main\n// v2\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		d2, err := ProductionDiffDigestActivity(context.Background(), ProdDiffDigestInput{
			WorktreePath: repo,
			Exclude:      testFilePatterns,
		})
		if err != nil {
			t.Fatalf("ProductionDiffDigestActivity: %v", err)
		}
		if d1 == d2 {
			t.Errorf("digest = %q, want it to move on a production content change", d1)
		}
	})

	t.Run("moves on a production deletion", func(t *testing.T) {
		repo := gitRepoWithCommit(t, map[string]string{
			"main.go": "package main\n",
		})
		d1, err := ProductionDiffDigestActivity(context.Background(), ProdDiffDigestInput{
			WorktreePath: repo,
			Exclude:      testFilePatterns,
		})
		if err != nil {
			t.Fatalf("ProductionDiffDigestActivity: %v", err)
		}
		if err := os.Remove(filepath.Join(repo, "main.go")); err != nil {
			t.Fatal(err)
		}
		d2, err := ProductionDiffDigestActivity(context.Background(), ProdDiffDigestInput{
			WorktreePath: repo,
			Exclude:      testFilePatterns,
		})
		if err != nil {
			t.Fatalf("ProductionDiffDigestActivity: %v", err)
		}
		if d1 == d2 {
			t.Errorf("digest = %q, want it to move on a production deletion", d1)
		}
	})
}
