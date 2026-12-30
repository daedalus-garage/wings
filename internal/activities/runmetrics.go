package activities

import (
	"context"
	"fmt"
	"strings"
)

// DeliverableFileCounts carries one run's completion-time file counts —
// typed ints on a history-carried result (the Q1 ruling), so the dash's
// walk reads them from history with no strings and no git-output
// re-parsing. Created counts the deliverable's new files; Changed counts
// everything else — modifications, deletions, renames, copies — deletions
// and renames deliberately inside the changed figure per the maintainer's
// ruling, never broken out.
type DeliverableFileCounts struct {
	Created int
	Changed int
}

// DeliverableCountInput names the worktree whose deliverable is counted,
// with the branch-diff fallback base the worktree creation recorded
// (WorktreeOutput.BaseDeliverableAnchor; empty disables the fallback — the
// same unrecorded-anchor degrade the review collection runs).
type DeliverableCountInput struct {
	WorktreePath string
	Anchor       string
}

// CountDeliverableFilesActivity counts the run's deliverable files at
// completion — the stamp the dash's Files cell renders — with the
// reviewer-diff collection's exact shape (collectReviewDiff): intent-to-add
// staging (`add -N -A`) makes new files visible, the listing is collected
// against HEAD — deletions and renames covered — and a no-edit round on an
// anchored worktree retries as the whole-branch diff anchor...HEAD, so a
// deliverable living wholly in branch commits is counted exactly as its
// reviewer saw it. `git reset -q` then restores the index, dropping the
// collection's own intent-to-add entries so the worktree's index and status
// are unchanged after measuring (the finalize commit that follows stages
// from a clean index). The workflow schedules this just before finalize's
// commit — the deliverable must still be uncommitted for the HEAD listing
// to see it — and a run that never reaches completion schedules no
// collection at all, so its history carries no stamp and the dash renders
// the dash. An empty listing is a legitimate outcome here — an approved
// no-op round (the test-only hand-off's diff is empty by design) — never
// the review collection's uncollectable sentinel: the counts are simply
// zero.
func CountDeliverableFilesActivity(ctx context.Context, in DeliverableCountInput) (DeliverableFileCounts, error) {
	if _, err := runGit(ctx, "-C", in.WorktreePath, "add", "-N", "-A"); err != nil {
		return DeliverableFileCounts{}, fmt.Errorf("stage intent-to-add: %w", err)
	}
	out, err := gitDiffAgainstHead(ctx, in.WorktreePath, "--name-status")
	if err != nil {
		// The error path restores too: the worktree outlives this
		// collection (the finalize commit runs next), and only this
		// collection's own entries were staged.
		_, _ = runGit(ctx, "-C", in.WorktreePath, "reset", "-q")
		return DeliverableFileCounts{}, fmt.Errorf("collect diff: %w", err)
	}
	if strings.TrimSpace(out) == "" && in.Anchor != "" {
		out, err = gitDiffAgainstAnchor(ctx, in.WorktreePath, in.Anchor, "--name-status")
		if err != nil {
			_, _ = runGit(ctx, "-C", in.WorktreePath, "reset", "-q")
			return DeliverableFileCounts{}, fmt.Errorf("collect branch diff: %w", err)
		}
	}
	if _, err := runGit(ctx, "-C", in.WorktreePath, "reset", "-q"); err != nil {
		return DeliverableFileCounts{}, fmt.Errorf("restore index: %w", err)
	}
	return parseNameStatus(out), nil
}

// parseNameStatus classifies a `git diff --name-status` listing into the
// deliverable's created/changed figures. Status A is a created file;
// everything else — M, D, T, and the score-suffixed R100/C75 rename and
// copy forms — is changed, the deletion-counts-as-changed ruling's face.
// Binary files carry no marker of their own in name-status (it never
// degrades a path to "-" the way numstat does), so they classify like any
// other status. Blank lines contribute nothing.
func parseNameStatus(out string) DeliverableFileCounts {
	var counts DeliverableFileCounts
	for line := range strings.SplitSeq(out, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		status, _, _ := strings.Cut(line, "\t")
		if status == "" {
			continue
		}
		if status[0] == 'A' {
			counts.Created++
		} else {
			counts.Changed++
		}
	}
	return counts
}
