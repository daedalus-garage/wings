package activities

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
)

// ScopeCheckInput names a worktree and the flow's write-scope policy — the
// typed path sets the workflow carries in its input (workflows.Flow).
type ScopeCheckInput struct {
	WorktreePath string
	// Allowed, when non-empty: the diff may touch nothing outside these
	// patterns.
	Allowed []string
	// Frozen: the diff may touch nothing in these patterns.
	Frozen []string
	// Before, when non-empty: the changed-path listing captured before
	// the round this check judges. A listed path gone from the worktree
	// now was deleted during the round — an untracked file's removal
	// surfaces in no listing (git diff lists tracked deletions against
	// HEAD; ls-files lists only present files), so the before listing is
	// the only face a deletion has. Deleted paths are judged by the same
	// policy as written ones and reported as Deletions.
	Before []string
}

// ScopeResult lists the diff's write-scope violations, one entry per
// offending path ("<path>: <why>"), plus the round's deletions when the
// input carried a Before listing. Both empty means the diff satisfies the
// policy.
type ScopeResult struct {
	Violations []string
	// Deletions lists the removed paths, one entry per deleted path
	// ("<path>: <why>"), judged by the same policy as Violations.
	Deletions []string
}

// changedPaths lists the worktree's changed paths — the collection every
// scope surface gathers. Tracked changes against the base (staged and
// unstaged — the finalize commit comes later) plus untracked new files,
// which `git diff` never lists. The untracked listing excludes wings's
// own sandbox artifacts (the same trio the repo template's .gitignore
// carries): the jail drops .ai-jail into every worktree it runs in, and a
// target repo that does not ignore it must not fail its flow's scope gate
// over wings's own litter.
func changedPaths(ctx context.Context, worktreePath string) ([]string, error) {
	out, err := runGit(ctx, "-C", worktreePath, "diff", "--name-only", "HEAD")
	if err != nil {
		return nil, fmt.Errorf("write-scope check: diff the run's changes: %w", err)
	}
	others, err := runGit(ctx, "-C", worktreePath,
		"ls-files", "--others", "--exclude-standard",
		"--exclude=.ai-jail", "--exclude=.aider*", "--exclude=.wings-aider/", "--exclude=coverage.out")
	if err != nil {
		return nil, fmt.Errorf("write-scope check: list untracked files: %w", err)
	}
	var paths []string
	for _, listing := range []string{out, others} {
		for line := range strings.SplitSeq(listing, "\n") {
			if p := strings.TrimSpace(line); p != "" {
				paths = append(paths, p)
			}
		}
	}
	return paths, nil
}

// ChangedFilesActivity lists the worktree's changed paths — the same
// collection VerifyWriteScopeActivity gathers (changedPaths, above) — as
// plain names, policy-free. The workflow's per-phase write-scope gate
// (enforceWriteScope's before/after delta) captures it before an agent
// round and classifies the names itself; the activity stays out of
// policy.
func ChangedFilesActivity(ctx context.Context, worktreePath string) ([]string, error) {
	return changedPaths(ctx, worktreePath)
}

// ProdDiffDigestInput names a production-diff digest capture.
type ProdDiffDigestInput struct {
	WorktreePath string
	// Exclude: changed paths matching any pattern (the scope patterns'
	// rules — matchPathPolicy, below) stay out of the digest. The
	// workflow passes the test-file set, so the digest covers the
	// production diff alone.
	Exclude []string
}

// ProductionDiffDigestActivity digests the worktree's production change:
// the changed paths (changedPaths, above) minus the excluded set, hashed
// as sorted (path, content) pairs over the current on-disk state, a
// deleted path hashed as a marker. The MISROUTED_PHASE breaker compares
// one red round's digest against the previous red round's: equal digests
// mean no production path's set or content moved between the rounds — the
// "no relevant production diff" half of the no-progress trip. The digest
// is only ever empty on a failed capture: no evidence, never a match.
func ProductionDiffDigestActivity(ctx context.Context, input ProdDiffDigestInput) (string, error) {
	paths, err := changedPaths(ctx, input.WorktreePath)
	if err != nil {
		return "", err
	}
	var prod []string
	for _, p := range paths {
		if !matchPathPolicy(p, input.Exclude) {
			prod = append(prod, p)
		}
	}
	sort.Strings(prod)
	h := sha256.New()
	for _, p := range prod {
		data, err := os.ReadFile(filepath.Join(input.WorktreePath, p))
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return "", fmt.Errorf("production diff digest: read %s: %w", p, err)
			}
			fmt.Fprintf(h, "%s\x00deleted\x00", p)
			continue
		}
		fmt.Fprintf(h, "%s\x00%d\x00", p, len(data))
		h.Write(data)
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

// VerifyWriteScopeActivity checks the run's diff against its flow's
// write-scope policy — the structural half of scope enforcement (the
// prompt is the primary half; this one does not depend on obedience). It
// lists, and never strips: a violating diff parks the run for the
// maintainer, who decides whether the files belong.
//
// The diff is taken against the worktree's HEAD. The jail bars every agent
// from git writes, so HEAD moves only at workflow-sanctioned commits: the
// tiny flow commits each accepted sub-task at its acceptance point
// (CommitAcceptedWorkActivity, behind its own version marker) and finalize
// commits the approved deliverable — each check therefore judges exactly
// the work no sanctioned acceptance point has committed yet. ponytail: a
// bypass that committed outside those sanctioned points would hide those
// commits from this gate.
func VerifyWriteScopeActivity(ctx context.Context, input ScopeCheckInput) (ScopeResult, error) {
	// Tracked changes against the base (staged and unstaged — the
	// sanctioned acceptance and finalize commits come later) plus
	// untracked new files, which `git diff` never lists. The untracked
	// listing excludes wings's own sandbox artifacts (the same trio the
	// repo template's .gitignore carries): the jail drops .ai-jail into
	// every worktree it runs in, and a target repo that does not ignore
	// it must not fail its flow's scope gate over wings's own litter.
	paths, err := changedPaths(ctx, input.WorktreePath)
	if err != nil {
		return ScopeResult{}, err
	}
	var res ScopeResult
	for _, p := range paths {
		switch {
		case matchPathPolicy(p, input.Frozen):
			res.Violations = append(res.Violations, p+": frozen path — this flow may not change it")
		case len(input.Allowed) > 0 && !matchPathPolicy(p, input.Allowed):
			res.Violations = append(res.Violations, p+": outside this flow's allowed paths")
		}
	}
	// Deletions: a before-listed path gone from the worktree was removed
	// during the round the Before listing was captured ahead of. Presence
	// on disk, not listing membership, is the test — a deleted tracked
	// file still rides the diff listing against HEAD, and a deleted
	// untracked file rides nothing at all. The same policy judges a
	// removal as a write.
	for _, p := range input.Before {
		if _, err := os.Stat(filepath.Join(input.WorktreePath, p)); !errors.Is(err, os.ErrNotExist) {
			continue // present — or unreadable, and a deletion needs proof of absence
		}
		why := "outside this flow's allowed paths"
		if matchPathPolicy(p, input.Frozen) {
			why = "frozen path — this flow may not change it"
		} else if len(input.Allowed) == 0 || matchPathPolicy(p, input.Allowed) {
			continue // the removal breaches no policy
		}
		res.Deletions = append(res.Deletions, p+": deleted during the round — "+why)
	}
	return res, nil
}

// matchPathPolicy reports whether a repo-relative path matches any pattern:
// a pattern ending in "/" matches everything under that directory ("docs/");
// a pattern containing a slash matches the full path as a glob ("docs/*.md");
// a bare pattern matches the file name at any depth ("*.md", "Makefile").
func matchPathPolicy(p string, patterns []string) bool {
	for _, pat := range patterns {
		switch {
		case strings.HasSuffix(pat, "/"):
			if strings.HasPrefix(p, pat) {
				return true
			}
		case strings.Contains(pat, "/"):
			if ok, _ := path.Match(pat, p); ok {
				return true
			}
		default:
			if ok, _ := path.Match(pat, path.Base(p)); ok {
				return true
			}
		}
	}
	return false
}
