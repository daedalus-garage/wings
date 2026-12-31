package workflows

import (
	"fmt"
	"sort"
	"strings"

	"github.com/daedalus-garage/wings/internal/activities"
	"go.temporal.io/sdk/workflow"
)

// testFilePatterns is feature-dev's phase write-scope contract
// (triage.md) in its structural form: the test files the test phase owns
// and a dev round is forbidden from touching. The patterns ride the scope
// activity's rules (activities.matchPathPolicy): a bare pattern matches
// the base name at any depth, a slash-suffixed pattern everything under
// the root directory. The set carries the test faces of every ecosystem
// discoverTestCommand (activities/tests.go) serves — Go, JS/TS, Python,
// Rust, Java/Kotlin — because the gate is independent of prompt
// obedience: the tester direction allow-lists exactly this set, so a face
// missing here does not fall through to the prompt, it false-trips a
// sound tester round as a production write and parks the run. ponytail:
// a nested suite directory beyond the root (internal/e2e/__tests__/,
// internal/foo/testdata/) is still not expressible — the basename
// patterns carry the dominant faces, and src/test/ covers only
// root-level Maven/Gradle modules.
var testFilePatterns = []string{
	// Go
	"*_test.go",
	// JS/TS (jest/vitest/mocha file faces and directory conventions)
	"*.test.*",
	"*.spec.*",
	"__tests__/",
	// Python (pytest)
	"test_*.py",
	"*_test.py",
	"conftest.py",
	// Rust (integration suites and per-file test modules)
	"tests/",
	"*_test.rs",
	// Java/Kotlin (Maven/Gradle source layouts, JUnit class names)
	"src/test/",
	"*Test.java",
	"*Test.kt",
	// fixture trees, any ecosystem
	"testdata/",
}

// phaseWriteScopeChangeID gates the structural phase write-scope gate
// (scopedRound/enforceWriteScope) behind its version marker, the same
// replay reason as every dispatch-shaping marker: the gate adds
// ChangedFilesActivity and VerifyWriteScopeActivity dispatches around the
// flow's agent rounds, and a pre-marker history recorded none of them —
// replay must keep issuing exactly the recorded round shape.
const phaseWriteScopeChangeID = "phase-write-scope"

func phaseWriteScopeEnabled(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, phaseWriteScopeChangeID, workflow.DefaultVersion, 1) == 1
}

// maxWriteScopeViolations bounds the write-scope route-back loop: the
// third violation in a row parks the run, after two CHANGES_REQUESTED
// route-backs — a session that cannot respect its scope cannot converge.
const maxWriteScopeViolations = 2

// devScopeDirective and testScopeDirective are the route-back prompts a
// scope-violating round rides back into its own session on: CHANGES_
// REQUESTED framing, the offending paths, and the revert demand.
const devScopeDirective = `CHANGES_REQUESTED — phase write-scope violation. Your round edited test files:

%s

The dev session owns application code only; the pipeline's test phase owns the test files, and a dev round is forbidden from touching them. Restore every listed path to its pre-round state — revert edits, delete files your round created — and deliver the change confined to application code.`

const testScopeDirective = `CHANGES_REQUESTED — phase write-scope violation. Your round edited production code:

%s

The test session owns the test files only; the dev session owns application code. Restore every listed path to its pre-round state — revert edits, delete files your round created — and confine the round to test files. If the failing behavior genuinely needs a production change, do not make it yourself: end your reply with the **TEST-ESCALATION HANDOFF** marker as its final line so the pipeline routes the red to the dev session.`

// scopedRound runs one agent round under the phase's write scope: the
// changed-path set is captured before the round, and any delta outside
// the role's scope routes the round back into its own session with a
// CHANGES_REQUESTED directive (enforceWriteScope, below). feature-dev's
// round sites dispatch through here; the other flows keep their own
// write-scope gates.
func (r *pipelineRun) scopedRound(prompt string, stage string, role activities.SessionRole, session *string, selfTestCmd ...string) (activities.AgentRunResult, error) {
	before := r.changedPaths()
	reply, err := r.runAgent(prompt, stage, role, session, selfTestCmd...)
	if err != nil {
		return reply, err
	}
	return r.enforceWriteScope(stage, role, session, before, reply)
}

// changedPaths captures the worktree's current changed-path set — the
// baseline the round's delta is measured against. nil means the listing
// failed OR the gate is disarmed (phaseWriteScopeChangeID): the caller
// skips the round's scope check (fail-open, the swift probe's posture)
// rather than comparing against an empty set, which would re-flag every
// earlier phase's edit as this round's. The disarm lives here — the one
// choke point every capture routes through — so a disarmed gate issues
// none of the gate's dispatches and a pre-marker history replays
// byte-identically.
func (r *pipelineRun) changedPaths() map[string]bool {
	if !r.writeScopeGate {
		return nil
	}
	var res []string
	if err := workflow.ExecuteActivity(r.ctx, activities.ChangedFilesActivity, r.worktree.WorktreePath).Get(r.ctx, &res); err != nil {
		r.logger.Warn("Write-scope check could not list the worktree's changed files; the round's scope goes unchecked", "Error", err)
		return nil
	}
	set := make(map[string]bool, len(res))
	for _, p := range res {
		set[p] = true
	}
	return set
}

// enforceWriteScope is the structural half of feature-dev's phase write
// scope (triage.md's rule, made independent of prompt obedience): a
// dev-role round may not touch test files; a test-role round may not
// touch production code. The role selects the direction — the dev check
// freezes the test-file set, the tester's allows only it — and the
// changed-path delta (the scope check minus the before-round set) is what
// this round wrote, so continued runs carrying an earlier phase's edits
// never re-flag them. The before-round listing rides the check itself
// (ScopeCheckInput.Before): a listed path gone from the worktree after
// the round was deleted by it — an untracked file's removal (the tester's
// new tests, the dev's new code; agents never commit before finalize)
// surfaces in no listing on its own — and deletions bypass the baseline
// filter, since their paths are baseline members by construction and the
// removal is this round's write. A violating round routes back into its
// own session with a CHANGES_REQUESTED directive naming the paths and
// demanding the revert, then the check re-runs on the new delta; after
// maxWriteScopeViolations route-backs in a row the run parks. Fail-open
// on the collection faces (a nil baseline, a failed listing): a failed
// gate never misroutes a sound round.
func (r *pipelineRun) enforceWriteScope(stage string, role activities.SessionRole, session *string, before map[string]bool, reply activities.AgentRunResult) (activities.AgentRunResult, error) {
	for {
		if before == nil {
			return reply, nil
		}
		input := activities.ScopeCheckInput{WorktreePath: r.worktree.WorktreePath}
		if role == activities.RoleDev {
			input.Frozen = testFilePatterns
		} else {
			input.Allowed = testFilePatterns
		}
		for p := range before {
			input.Before = append(input.Before, p)
		}
		sort.Strings(input.Before)
		var res activities.ScopeResult
		if err := workflow.ExecuteActivity(r.ctx, activities.VerifyWriteScopeActivity, input).Get(r.ctx, &res); err != nil {
			r.logger.Warn("Write-scope check failed; the round's scope goes unchecked", "Stage", stage, "Role", role, "Error", err)
			return reply, nil
		}
		var violating, raw []string
		for _, v := range res.Violations {
			p, _, _ := strings.Cut(v, ": ")
			if before[p] {
				continue // pre-existing work, not this round's write
			}
			violating = append(violating, p)
			raw = append(raw, v)
		}
		// Deletions skip the before-set suppression: their paths are in
		// the baseline by construction, and the removal is this round's
		// write, never pre-existing work.
		for _, v := range res.Deletions {
			p, _, _ := strings.Cut(v, ": ")
			violating = append(violating, p)
			raw = append(raw, v)
		}
		if len(violating) == 0 {
			r.writeScopeViolations = 0
			return reply, nil
		}
		// The violation record rides the run's workflow-local state
		// (scopeViolations, maintainer ruling 2026-12-31): every verify
		// that flagged this round's writes appends one entry — stage,
		// role, and the raw violation strings, deletions included — so
		// the reviewer seats later see the violation happened, whether or
		// not this route-back's revert lands. Append-only: the clean
		// verify above resets the route-back counter, never the record.
		r.scopeViolations = append(r.scopeViolations,
			fmt.Sprintf("%s (%s round): %s", stage, role, strings.Join(raw, "; ")))
		r.writeScopeViolations++
		if r.writeScopeViolations > maxWriteScopeViolations {
			return reply, r.park(fmt.Sprintf("phase write-scope violation persisted: the %s session crossed its write scope %d times in a row (round %q) — a session that cannot respect its scope cannot converge; a maintainer must arbitrate:\n%s",
				role, r.writeScopeViolations, stage, strings.Join(raw, "\n")))
		}
		r.logger.Warn("Agent round crossed the phase write scope; routing back with changes requested",
			"Stage", stage, "Role", role, "Violation", r.writeScopeViolations, "Of", maxWriteScopeViolations,
			"Paths", strings.Join(violating, ", "))
		directive := devScopeDirective
		if role != activities.RoleDev {
			directive = testScopeDirective
		}
		var err error
		reply, err = r.runAgent(fmt.Sprintf(directive, strings.Join(violating, "\n")), stage, role, session)
		if err != nil {
			return reply, err
		}
	}
}
