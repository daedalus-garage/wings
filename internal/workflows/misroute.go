package workflows

import (
	"fmt"
	"sort"
	"strings"

	"github.com/daedalus-garage/wings/internal/activities"
	"go.temporal.io/sdk/workflow"
)

// misrouteBreakerChangeID gates the MISROUTED_PHASE no-progress breaker
// behind its version marker, the same replay reason as
// phaseWriteScopeChangeID: the breaker adds a ProductionDiffDigestActivity
// dispatch per red round, and a pre-marker history recorded none — replay
// must keep issuing exactly the recorded red-round shape.
const misrouteBreakerChangeID = "misroute-breaker"

func misrouteBreakerEnabled(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, misrouteBreakerChangeID, workflow.DefaultVersion, 1) == 1
}

// failureSignature reduces a red suite round's logs to the inventory the
// MISROUTED_PHASE breaker compares across rounds: the failing tests the
// output names (`--- FAIL:` lines, the go-suite face), order-normalized
// so the same set of failures is the same signature whatever order
// parallel packages reported them in. An output that names no failures —
// another suite runner's face, or a red whose inventory is unrecoverable
// — falls back to the bounded logs themselves, minus the dump-path
// pointer line whose per-round timestamp would break every comparison.
// The fallback is the stricter match (byte-identical logs), so it
// under-fires into the standing streak cap before it ever over-fires.
func failureSignature(logs string) string {
	var fails []string
	seen := map[string]bool{}
	for line := range strings.SplitSeq(logs, "\n") {
		name, ok := strings.CutPrefix(strings.TrimSpace(line), "--- FAIL:")
		if !ok {
			continue
		}
		name, _, _ = strings.Cut(strings.TrimSpace(name), " ")
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		fails = append(fails, name)
	}
	if len(fails) == 0 {
		var kept []string
		for line := range strings.SplitSeq(logs, "\n") {
			if !strings.HasPrefix(strings.TrimSpace(line), "full suite output:") {
				kept = append(kept, line)
			}
		}
		return strings.TrimSpace(strings.Join(kept, "\n"))
	}
	sort.Strings(fails)
	return strings.Join(fails, "\n")
}

// misrouteBreaker is the no-progress circuit breaker: it records one red
// round and reports whether the breaker tripped. The trip is the digest
// watchdog's shape (identicalApprovals/identicalApprovalDigest) turned on
// the failure inventory: this round's failure signature equals the
// previous red round's AND the production diff digest is unchanged
// between the two — the same failure twice, no production progress — so
// the pipeline relaunched the same phase for a failure that phase's edits
// cannot fix, and the caller parks as MISROUTED_PHASE instead of a third
// relaunch. Any signature change, any production change, or a missing
// signal (empty inventory, a failed digest capture) resets the breaker:
// no evidence is never a trip. Workflow-local state, replay re-derived
// from recorded activity results like every counter here.
func (r *pipelineRun) misrouteBreaker(result activities.TestResult) bool {
	if !r.misrouteGate {
		return false
	}
	sig := failureSignature(result.Logs)
	if sig == "" {
		return false
	}
	var digest string
	if err := workflow.ExecuteActivity(r.ctx, activities.ProductionDiffDigestActivity, activities.ProdDiffDigestInput{
		WorktreePath: r.worktree.WorktreePath,
		Exclude:      testFilePatterns,
	}).Get(r.ctx, &digest); err != nil || digest == "" {
		// Best-effort evidence: a failed capture resets the breaker
		// rather than faking a match against stale standing state.
		r.logger.Warn("Misroute breaker could not capture the production diff digest", "Error", err)
		r.redSignature, r.redProdDigest = "", ""
		return false
	}
	trip := sig == r.redSignature && digest == r.redProdDigest
	r.redSignature, r.redProdDigest = sig, digest
	return trip
}

// infraRecovery absorbs one triage INFRA_FAILURE verdict: the classifier
// judged the red suite infrastructure-caused — provider, worker, or
// runner failure no code or test change answers — so the phase takes the
// quota/pool recovery posture (the slot backoff's waiting stamp and
// interval) and the caller's loop re-runs the suite after it. The
// MISROUTED_PHASE breaker bounds the loop: an infra failure repeating
// over an unchanged production tree parks, so recovery cannot outspend
// the no-progress guarantee.
func (r *pipelineRun) infraRecovery() error {
	r.setStatus(StatusWaiting)
	if err := workflow.Sleep(r.ctx, slotBackoffInterval); err != nil {
		return err
	}
	r.setStatus(StatusRunning)
	return nil
}

// misroutePark parks the run on a tripped breaker, with the standing
// inventory in the reason.
func (r *pipelineRun) misroutePark(result activities.TestResult) error {
	return r.park(fmt.Sprintf("MISROUTED_PHASE: the same failure signature repeated across two red rounds with no production diff between them — the pipeline kept relaunching the same phase for a failure its edits cannot fix; last failure inventory: %s",
		result.Logs))
}
