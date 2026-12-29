package activities

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
)

// CheckDependencyActivityName is the registered name of the dependency
// probe (NewCheckDependencyActivity), pinned as a string so the workflow's
// ExecuteActivity and the worker's registration cannot drift: the activity
// is a closure over the worker's client, whose reflected name would not
// match on both sides by itself.
const CheckDependencyActivityName = "CheckDependencyActivity"

// NotifyDependentsActivityName is the registered name of the
// dependent-release poke (NewNotifyDependentsActivity), pinned for the
// same closure-name reason as CheckDependencyActivityName.
const NotifyDependentsActivityName = "NotifyDependentsActivity"

// ParkedResultPrefix marks a completed workflow's result as a park: the
// registration's CompleteGreen wrapper (workflows package) turns a parked
// run's ErrAwaitingMaintainer failure into a successful completion whose
// result carries the marker plus the full reason. Owned here because the
// probe reads the completed face: a marker carries a park reason, not a
// ref, so the probe hands it on verbatim instead of verifying it as a
// branch name. The workflows package re-exports the constant — its
// ParkedResult/IsParkedResult park faces ride the same string.
const ParkedResultPrefix = "PARKED: "

// DependencyProbe is one poll of a dependent run's dependency: what state
// the chained workflow is in, and — once approved — the preserved branch
// its work continues from.
type DependencyProbe struct {
	// Terminal reports that the dependency reached a terminal state (or
	// never existed): the chain's fate is decided, approval or break.
	Terminal bool
	// Completed marks a Terminal probe that arrived via workflow
	// completion. Result then decides approval — a verified base branch —
	// from a park (the PARKED: marker, ParkedResultPrefix).
	Completed bool
	// Result is the base branch a dependent continues from: the completed
	// dependency's recorded completion result, re-resolved through wings'
	// branch renames when the recorded name no longer exists (a clean-tree
	// finalize publishes the in-flight name its cleanup then renames away).
	// Unverified when the probe carried no repo path, and handed on
	// verbatim when it is a park marker (a reason, not a ref).
	Result string
	// Status is the human-readable state name for messages ("running",
	// "failed", "not found", …).
	Status string
}

// DependencyProbeInput is the probe's activity input: the dependency
// workflow to describe, and the repository the probe verifies the
// dependency's published base ref against. WorkflowID alone is also the
// input's legacy wire shape: payloads recorded before the probe carried a
// repo path decode into it with RepoPath empty, and an empty RepoPath runs
// the probe exactly as before — no ref verification.
type DependencyProbeInput struct {
	// WorkflowID is the dependency workflow's id, verbatim (empty run id —
	// the probe reads the latest execution).
	WorkflowID string
	// RepoPath is the repository the probe verifies refs against — the
	// dependent run's repo, the same repo the dependency's branches live
	// in. Empty (legacy inputs) skips verification.
	RepoPath string
}

// UnmarshalJSON decodes both wire shapes the probe's input has recorded:
// the legacy bare workflow-id string — payloads recorded before the probe
// carried a repo path, which must replay byte-identically on a newer
// worker — and the current object form. The legacy shape decodes with
// RepoPath empty, which keeps the probe's behavior unchanged. The object
// face goes through an anonymous struct: unmarshaling into the input type
// itself would recurse into this method.
func (in *DependencyProbeInput) UnmarshalJSON(data []byte) error {
	var id string
	if err := json.Unmarshal(data, &id); err == nil {
		in.WorkflowID, in.RepoPath = id, ""
		return nil
	}
	var plain struct {
		WorkflowID string
		RepoPath   string
	}
	if err := json.Unmarshal(data, &plain); err != nil {
		return fmt.Errorf("decode dependency probe input: %w", err)
	}
	in.WorkflowID, in.RepoPath = plain.WorkflowID, plain.RepoPath
	return nil
}

// inFlightStamp matches the timestamp tail every in-flight branch name
// carries: the workflow builds branch names as
// feat/<flow-scope->issue-<id>-<20060102-1504> (the run workflow's stamp
// format), so the tail is exactly one trailing -<8 digits>-<4 digits> and
// dropping it recovers the per-issue segment the preserve rename appends
// after aborted/. Anchored to the end, so an issue id that itself ends in
// a stamp-like suffix only ever loses the run's own stamp.
var inFlightStamp = regexp.MustCompile(`-\d{8}-\d{4}$`)

// branchResolves reports whether refs/heads/<branch> resolves in the
// repository. Existence is probed by exact ref resolution, not a --list
// pattern, so glob metacharacters in a branch name cannot widen the match.
func branchResolves(ctx context.Context, repoPath, branch string) bool {
	_, err := runGit(ctx, "-C", repoPath, "rev-parse", "--verify", "--quiet", "refs/heads/"+branch)
	return err == nil
}

// resolveDependencyBase verifies a completed dependency's published base —
// its recorded completion result — against the repository and re-resolves
// it when the name no longer exists. The re-resolution is not guessing:
// the candidates are the deterministic inverses of wings' own two branch
// renames, tried in that order, and the first survivor replaces the
// published base.
//
//   - the finalize rename: a real landing renames the in-flight branch
//     feat/<tail> to <prefix>/<tail> (prefix = the preserved-branch config)
//     and cleanup deletes the in-flight name — so a dead feat/ result whose
//     work landed survives under the preserved prefix;
//   - the preserve rename: a run whose round produced nothing (a clean-tree
//     finalize publishes the in-flight name unchanged) has that name swept
//     to aborted/<tail minus its timestamp tail> at cleanup — or, when that
//     name is checked out in another worktree, to its first free suffixed
//     variant (aborted/<seg>-2, -3, …; freeAbortedName), so the battery
//     probes upward and continues from the newest surviving snapshot.
//
// A result outside the in-flight feat/ namespace (a preserved branch from a
// real landing, a config fallback branch) is only ever verified: neither
// rename touches it, so there is nothing deterministic to fall back to.
// When nothing resolves, the error names the dependency and the dead ref so
// the chain breaks here, diagnosably, instead of a raw git exit 128 at the
// dependent's worktree creation.
func resolveDependencyBase(ctx context.Context, repoPath, prefix, workflowID, result string) (string, error) {
	if branchResolves(ctx, repoPath, result) {
		return result, nil
	}
	tail, ok := strings.CutPrefix(result, InFlightBranchPrefix)
	if !ok || !inFlightStamp.MatchString(tail) {
		return "", fmt.Errorf("dependency %s completed with base branch %q, which no longer resolves in %s — the chain is broken at the dependency gate", workflowID, result, repoPath)
	}
	preserved := prefix + "/" + tail
	if branchResolves(ctx, repoPath, preserved) {
		return preserved, nil
	}
	aborted := abortedPrefix + inFlightStamp.ReplaceAllString(tail, "")
	if branchResolves(ctx, repoPath, aborted) {
		return aborted, nil
	}
	// The preserve rename lands on the base aborted name only when no
	// worktree holds it checked out; otherwise freeAbortedName sweeps the
	// snapshot to the first free suffixed variant (aborted/<seg>-2, -3,
	// …). The dependency's own cleanup wrote the newest one, so probe
	// upward — the same unbounded-until-miss shape freeAbortedName loops
	// with — and continue from the highest surviving variant.
	suffixed := ""
	for n := 2; ; n++ {
		name := fmt.Sprintf("%s-%d", aborted, n)
		if !branchResolves(ctx, repoPath, name) {
			break
		}
		suffixed = name
	}
	if suffixed != "" {
		return suffixed, nil
	}
	return "", fmt.Errorf("dependency %s completed with base branch %q, which no longer resolves in %s, and none of wings' renamed forms of it resolve either (tried %s, %s, and its -2, -3, … suffixed variants) — the chain is broken at the dependency gate", workflowID, result, repoPath, preserved, aborted)
}

// NewCheckDependencyActivity builds the dependency probe over the worker's
// Temporal client: runWorker dials once before registering, so the probe
// reuses that connection — no second dial, no new env channel. It Describes
// the named dependency workflow (by id verbatim, empty run id = latest
// execution) and classifies its execution status; a completed workflow's
// completion result is read so the caller can tell an approval (the base
// branch its dependents continue from) from a park. branchPrefix is the
// worker's own configured branch prefix (config travels the worker-process
// channel, never history or activity inputs; empty means the historical
// default) — the same prefix the dependency's own finalize renamed its
// branch under, since dependency and dependent share the repo's wings
// config.
//
// A clean-tree finalize publishes the dependency's in-flight feat/ name as
// its completion result — and the cleanup's preserve step renames that
// branch away within the same second — so the recorded name can be dead by
// the time the dependent is released. When the probe input carries a repo
// path, the probe verifies the result against that repo and, on a dead
// name, re-resolves it through wings' own renames (resolveDependencyBase)
// before handing it on; a name nothing resolves fails the probe, naming
// the dependency and the dead ref. Inputs recorded before the probe
// carried a repo path decode with the path empty (DependencyProbeInput's
// legacy face) and keep today's behavior byte-identically.
func NewCheckDependencyActivity(c client.Client, branchPrefix string) func(context.Context, DependencyProbeInput) (DependencyProbe, error) {
	prefix := branchPrefix
	if prefix == "" {
		prefix = defaultPreservedPrefix
	}
	return func(ctx context.Context, in DependencyProbeInput) (DependencyProbe, error) {
		resp, err := c.DescribeWorkflowExecution(ctx, in.WorkflowID, "")
		if err != nil {
			var notFound *serviceerror.NotFound
			if errors.As(err, &notFound) {
				// A vanished dependency (wiped, wrong id) is a broken
				// chain, not a probe error: fail the gate, not the probe.
				return DependencyProbe{Terminal: true, Status: "not found"}, nil
			}
			return DependencyProbe{}, fmt.Errorf("describe dependency %s: %w", in.WorkflowID, err)
		}
		switch s := resp.GetWorkflowExecutionInfo().GetStatus(); s {
		case enums.WORKFLOW_EXECUTION_STATUS_RUNNING, enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW:
			return DependencyProbe{Status: "running"}, nil
		case enums.WORKFLOW_EXECUTION_STATUS_PAUSED:
			// Paused is resumable (`temporal workflow unpause`), not
			// terminal — the old default case reported it Terminal, so a
			// maintainer pausing a dependency failed every run chained
			// behind it with "the chain is broken". The gate keeps polling;
			// the status names the hold so the gate can log the unpause
			// line.
			return DependencyProbe{Status: "paused"}, nil
		case enums.WORKFLOW_EXECUTION_STATUS_COMPLETED:
			var result string
			if err := c.GetWorkflow(ctx, in.WorkflowID, "").Get(ctx, &result); err != nil {
				return DependencyProbe{}, fmt.Errorf("read result of dependency %s: %w", in.WorkflowID, err)
			}
			// Ref verification is a completed probe with a non-empty,
			// non-park result and a repo path: every other face (running,
			// paused, terminal-not-completed), every legacy input, and
			// the park marker keep today's shape untouched. A marker
			// rides the completed face but carries a park reason, not a
			// ref — verifying it would fail the probe three polls in a
			// row and bury the gate's parked classification (skip_parked,
			// the forced fallback release) under a false chain-broken
			// error — so it is handed on verbatim for IsParkedResult.
			if result != "" && in.RepoPath != "" && !strings.HasPrefix(result, ParkedResultPrefix) {
				resolved, rerr := resolveDependencyBase(ctx, in.RepoPath, prefix, in.WorkflowID, result)
				if rerr != nil {
					return DependencyProbe{}, rerr
				}
				result = resolved
			}
			return DependencyProbe{Terminal: true, Completed: true, Result: result, Status: "completed"}, nil
		case enums.WORKFLOW_EXECUTION_STATUS_FAILED:
			return DependencyProbe{Terminal: true, Status: "failed"}, nil
		case enums.WORKFLOW_EXECUTION_STATUS_CANCELED:
			return DependencyProbe{Terminal: true, Status: "canceled"}, nil
		case enums.WORKFLOW_EXECUTION_STATUS_TERMINATED:
			return DependencyProbe{Terminal: true, Status: "terminated"}, nil
		case enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
			return DependencyProbe{Terminal: true, Status: "timed out"}, nil
		default:
			return DependencyProbe{Terminal: true, Status: s.String()}, nil
		}
	}
}

// NewNotifyDependentsActivity builds the poke that releases a completed
// run's chain without waiting out the gate's fallback poll: over the
// worker's client (the same dial the probe reuses) it lists the still-open
// executions whose WingsDependsOn names this workflow and signals each
// one's "wakeup" — the same channel the quota heartbeat already races —
// so the dependent's gate re-probes at once. Returned before completion on
// purpose: the poke necessarily precedes the completion event, so the
// probe it triggers may still read the dependency running; the gate rides
// a short release grace after a poke to catch the settled state. The count
// of poked dependents is best-effort throughout — a closed-between-listing-
// and-signaling dependent (the chain broke meanwhile) is skipped, not an
// error, and a failed poke leaves the fallback poll as the release path.
func NewNotifyDependentsActivity(c client.Client) func(context.Context, string) (int, error) {
	return func(ctx context.Context, workflowID string) (int, error) {
		poked := 0
		token := []byte(nil)
		for {
			resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
				Namespace:     "default",
				NextPageToken: token,
				Query:         fmt.Sprintf("WingsDependsOn = '%s' AND ExecutionStatus = 'Running'", workflowID),
			})
			if err != nil {
				return 0, fmt.Errorf("list dependents of %s: %w", workflowID, err)
			}
			for _, e := range resp.GetExecutions() {
				if err := c.SignalWorkflow(ctx, e.GetExecution().GetWorkflowId(), e.GetExecution().GetRunId(), "wakeup", ""); err == nil {
					poked++
				}
			}
			token = resp.GetNextPageToken()
			if len(token) == 0 {
				return poked, nil
			}
		}
	}
}
