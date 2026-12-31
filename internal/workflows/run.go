package workflows

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/daedalus-garage/wings/internal/activities"
	"github.com/daedalus-garage/wings/internal/config"
	"github.com/daedalus-garage/wings/internal/template"
)

// bugDir reads the worker-exported out-of-scope-bug filing folder
// (WINGS_BUG_DIR, exported at worker startup iff bug_filing is enabled;
// absent means off). Config values travel the same worker-process env
// channel they reach activities on — never workflow history or activity
// inputs — and the rendered prompt then becomes a recorded activity input:
// a replay on a differently-configured worker may re-render differently,
// but the recorded input is what executes, so nothing replays differently.
func bugDir() string { return os.Getenv(config.BugDirEnv) }

// FlowScope returns the per-issue scope segment a flow's derived names
// (worktree path, in-flight and aborted branches, stale sweep) carry: empty
// for the default flow and pre-field inputs — their legacy unscoped names
// stay untouched, so existing history, `continue`, and recapture keep
// working — the flow name otherwise. The scope is what keeps concurrent
// flows on one issue from sharing a worktree: the second create's cleanup
// would otherwise preserve-and-delete the first run's in-flight state.
func FlowScope(flow string) string {
	if flow == "" || flow == "feature-dev" {
		return ""
	}
	return flow
}

// reviewerKey identifies the reviewer a standing verdict belongs to: the
// review role plus the skill entry (empty for the default reviewer), and
// the plan-review flag — the tiny flow's plan round shares the dev-review
// role and empty skill with every sub-task review, and its verdict (and
// empty-worktree digest) must never carry into, or be carried by, an
// implementation review's machinery.
// Several reviewers share one SessionRole when review_skill_list is
// non-empty — the default reviewer and every skill all pass RoleDevReview
// or RoleTestReview — and a standing verdict must answer only rounds by
// its own author, never a sibling reviewer's.
type reviewerKey struct {
	role  activities.SessionRole
	skill string
	plan  bool
}

// pipelineRun carries one pipeline run's shared machinery: the activity
// contexts and their timeouts, the worktree lifecycle, and the
// round/retry/park helpers every flow's loop body is assembled from. Each
// workflow function (feature-dev and the flow files) owns only its loop —
// the machinery here is flow-agnostic, so a new flow is a loop body, not a
// fork of the retry logic.
type pipelineRun struct {
	input      PipelineInput
	logger     log.Logger
	ctx        workflow.Context // shared 15-minute ceiling (worktree, finalize, scope)
	agentCtx   workflow.Context // agent rounds (agent_run_timeout)
	reviewCtx  workflow.Context // reviewer rounds (review_timeout)
	cleanupCtx workflow.Context // cleanup (cleanup_timeout)

	// testTimeout is the run's resolved tests_timeout (config default
	// applied); discoverCtx runs test-command discovery under it on this
	// workflow's queue, testExecCtx runs suites and gates on the
	// deployment's suite queue (shared "test", or derived "<queue>-test").
	testTimeout time.Duration
	// agentRunTimeout is the run's resolved agent_run_timeout — the
	// ceiling named in a cut-off round's continuation prompt.
	agentRunTimeout time.Duration
	discoverCtx     workflow.Context
	testExecCtx     workflow.Context

	// guideCh carries the delayed guidance form (`wings guide --wait`,
	// `run -a --wait`): the message is held until the workflow builds a
	// reviewer-triggered fix prompt, the only points drainGuidance is
	// called. A run that approves or parks before another fix round never
	// consumes it.
	guideCh workflow.ReceiveChannel
	// directCh carries the direct guidance form (`wings guide` and
	// `run -a` by default): drained at the top of runAgent — the one
	// dispatch every agent round routes through — so the message lands in
	// the next round's prompt whatever kind of round it is, instead of
	// waiting for a reviewer-triggered fix. A round already in progress
	// finishes first (nothing interrupts a running agent); a run that
	// finishes before another round starts never consumes the message.
	// A separate signal name from "guide" keeps pre-change executions
	// replay-safe: their recorded "guide" consumption points stay fixed,
	// and a channel no old history carries never fires during replay.
	directCh workflow.ReceiveChannel
	// wakeupCh carries `wings worker wakeup`: a signal that interrupts
	// the quota heartbeat's sleep so a recovered provider resumes the
	// round immediately. The channel has two consumers — the quota
	// heartbeat and awaitDependency's dependency gate (a poke ends that
	// wait immediately, granting its grace cadence) — and a signal
	// arriving mid-activity stays buffered, shortening the next wait of
	// whichever is sleeping.
	wakeupCh workflow.ReceiveChannel

	branchName    string
	worktreeInput activities.WorktreeInput
	worktree      activities.WorktreeOutput

	// cover, set by the test-only flow, asks suite executions to record Go
	// statement coverage (TestResult.Coverage) for the reviewer.
	cover bool

	// freshReviews, set by the tiny flow, makes every review round a
	// completely fresh reviewer session: no session id is ever stored
	// back and the activity fires no recorded-session fallback, so no
	// review ever resumes another's conversation — the REVIEW role must
	// stay isolated from the WORKER role's accumulated context (a fresh
	// review of the current diff, every time). The role itself still
	// travels (reviewer endpoint, pi guardrail exclusion, tracking), and
	// the caps are unaffected (verdict parsing and the
	// identical-verdict/verdictless caps key on the role, not the
	// session).
	freshReviews bool
	// reviewCriteria, set per sub-task by the tiny flow, travels to the
	// reviewer activity: a non-empty set switches the review prompt to
	// the atomic sub-task framing judged against exactly these
	// acceptance criteria.
	reviewCriteria []string

	// vis records whether this execution recorded the visibility version
	// marker; every setStatus/touch is a no-op without it, so a pre-marker
	// run replayed by an upgraded worker never emits a command its history
	// lacks.
	vis bool

	// starvedStatus records whether this execution recorded the
	// starved-run-status version marker: heartbeat stamps StatusStarved
	// with it, StatusWaiting without, matching whatever history recorded.
	starvedStatus bool
	// relayPoolProbe records whether this execution may query the relay pool
	// through the replay-safe activity used by exhausted backoff.
	relayPoolProbe bool

	// suiteGate records whether this execution recorded the terminal
	// suite-freshness version marker; the gate emits activity commands at
	// park and approve and must stay off pre-marker replays (see vis).
	suiteGate bool

	// swiftProbe records whether this execution recorded the swift-review
	// version marker; the unchanged-diff probe dispatches an activity
	// command and must stay off pre-marker replays (see vis).
	swiftProbe bool

	// labyrinth records whether this execution may stamp the run's
	// labyrinth task status: the input carries a -l/--labyrinth task ref
	// and the history recorded the labyrinthStatusChangeID marker. The
	// ref is the per-run write gate (no extra flag rides the input);
	// empty — every run without the flag, or a pre-field input — stamps
	// nothing. Memoized at startRun beside the other markers, ref-check
	// first so the GetVersion command is only ever issued by histories
	// whose input carries a ref (deterministic per execution: the input
	// is recorded history).
	labyrinth bool

	// labyrinthEvidence records whether this execution may attach the
	// preserved branch and its tip commit at the finalize seam (the
	// marker's second face): the same ref gate as labyrinth, and the
	// history recorded labyrinthStatusChangeID at version 2 or later.
	// Implies labyrinth (every version carrying the evidence face carries
	// the stamps), so the seam needs no second check. Memoized beside it
	// — GetVersion answers per execution, and pre-v2 histories replay
	// with today's stamp-only behavior.
	labyrinthEvidence bool

	// deliverableCounts records whether this execution may dispatch the
	// completion-time file-count collection at the finalize seam (the
	// dash's Files stamp): the dispatch schedules an activity command a
	// pre-marker history does not hold, so replaying one must keep it
	// off. Memoized at startRun beside the other markers.
	deliverableCounts bool

	// reviewerSelfTest arms the test-review round's scoped suite self-run
	// (runSelfTest, executed inside RunJailedReviewerActivity and rendered
	// into the reviewer prompt). Sourced from PipelineInput.
	// ReviewerSelfTest at start, it travels on the input — recorded
	// history — so replays are deterministic with no version marker of its
	// own; nil input keeps it off (the pre-field face).
	reviewerSelfTest bool
	// jailedActivity is the agent-round activity type name runAgent
	// schedules (jailedAgentActivity), evaluated once in startRun beside
	// the early gates. The evaluation must precede every await: at the
	// schedule site, deep in the flow, a continuation task runs the call
	// past its replayed-history boundary and the SDK's replay branch
	// answers DefaultVersion for a version the same history holds,
	// scheduling the legacy name over the new one. Pre-await, the call
	// replays inside the first workflow task like the gates above, and
	// the mapping is one spelling per era (jailedAgentActivity): marker 2
	// yields the new name; no marker or marker 1 — the rename-era marker,
	// recorded under the wire-rewriting registration whose schedules hold
	// the legacy name — yields the legacy spelling.
	jailedActivity string

	// tinyScopeGate records whether this execution recorded the tiny
	// sub-task write-scope version marker; the parse round's target-files
	// contract and the acceptance gate's scope activity both issue new
	// commands on it and must stay off pre-marker replays (see vis).
	tinyScopeGate bool

	// approvalLoopFix is the memoized suite-freshness-approval-loop-fix
	// marker (see its pipeline.go const): the wedge fix's stamp gating,
	// digest baseline, re-entry cap, and approval watchdog all read it.
	// Memoized at startRun — the choke point every flow passes through
	// before any of those sites can fire — so a pre-fix history replays
	// with the marker unset and never issues a command its history lacks.
	approvalLoopFix bool

	// tinyScopeAccepted accumulates the target files of every accepted
	// tiny sub-task. The gate's diff is against HEAD, which the
	// marker-gated acceptance commit (tinySubtaskCommitChangeID) advances
	// at each accepted sub-task: each check compares against this union
	// plus the current sub-task's targets — the union governing the
	// pre-commit diff the check runs against — and accepted work is
	// never retro-flagged (see pipelineRun.tinyScopeCheck).
	tinyScopeAccepted []string

	// reviewBaseHead is the empty-diff detector's base for review rounds
	// (ReviewInput.BaseHead): the worktree's recorded starting sha
	// (WorktreeOutput.BaseHead, set at creation), advanced by the tiny
	// flow's acceptance commit to each accepted sub-task's post-commit
	// HEAD. Without the advance the sanctioned commits themselves would
	// read as the blind state the detector halts on — HEAD past base with
	// an empty diff — where they are the run's own design. Every other
	// flow never moves HEAD mid-run, so the field stays the recorded base.
	reviewBaseHead string

	// lastEdit is the completion time of this run's last jailed agent
	// round — any round may have edited the worktree. lastSuite is the
	// completion time of the last suite execution. The terminal gate
	// (suiteStale) compares them: no automatic park or approval may land
	// while the suite predates the last edit. suiteCommand is the run's
	// suite command, frozen at the first resolution and reused by every
	// later suite execution — mid-run rounds and the terminal gate's
	// force-run alike; re-resolving would both spend agent rounds (and
	// quota heartbeats) at the terminal transition and hand the terminal
	// gate a different suite than the run ran.
	lastEdit     time.Time
	lastSuite    time.Time
	suiteCommand string
	// suiteMemo is the memoized suite-command-memoization marker (see its
	// pipeline.go const): resolveTestCommand's frozen-command early-return
	// reads it. Memoized at startRun — the choke point every flow passes
	// through before any suite surface can fire — so a pre-marker history
	// replays with the flag unset and keeps issuing the re-dispatches its
	// history holds, while a post-marker execution freezes the first
	// resolution the way the memoization intends.
	suiteMemo bool
	// The test phase's self-run arm (selfTestArm / runAgentSelfTest /
	// selfTestCmd): armed once the flow ran a suite resolution, regardless
	// of the ReviewerSelfTest policy — the policy gates the reviewer leg
	// (selfTestCmd) alone, while the tester leg arms on discovery (Q1's
	// stamp: the tester must see its own suite face even where the
	// reviewer's self-run policy is off). The command is the resolved
	// composition (empty on a no-suite resolution — the self-run then
	// decides the skip faces itself).
	selfTestArmed  bool
	selfTestCmdVal string

	quotaHeartbeats         int
	artifactRetries         int
	consecutiveLiveBackoffs int
	consecutiveTimeouts     int
	reviewTimeouts          int
	// testRebuilds counts the REBUILD rounds the test phase has spent
	// against maxTestPhaseRebuilds (pipelineRun.rebuildRound, shared by
	// every test-phase flow). Replayed history re-increments it
	// deterministically — the counter rides recorded verdicts, like every
	// workflow-local counter here.
	testRebuilds int
	// consecutiveRedRounds counts consecutive red suite rounds. The
	// streak is raw and consecutive: a green suite round resets it, but
	// round-to-round variation within the red streak resets nothing.
	// Parks the run after maxConsecutiveRedRounds red rounds, with the
	// last failure inventory in the park reason.
	consecutiveRedRounds int
	// verdictlessReviews counts consecutive review rounds that completed
	// without any verdict marker (see maxVerdictlessReviews). Only a
	// review carrying a real verdict resets it.
	verdictlessReviews int
	// lastVerdictBody and identicalVerdicts track consecutive review
	// rounds returning a whitespace-identical comments body, per reviewer
	// (reviewerKey; see maxIdenticalVerdicts). Only real verdicts
	// participate; an approval from that reviewer resets its streak.
	// Per-reviewer keeps the rebuild cycle covered — a test reviewer
	// repeating an identical REBUILD finding has a code-review approval
	// between its rounds, and that other conversation's approval must not
	// erase the churn count — and keeps a skill's standing verdict from
	// ever answering the default reviewer's round (several reviewers
	// share one SessionRole).
	lastVerdictBody   map[reviewerKey]string
	identicalVerdicts map[reviewerKey]int

	// identicalApprovals and identicalApprovalDigest are the approval
	// watchdog (suiteFreshnessApprovalLoopFixChangeID): consecutive
	// approving verdicts over a byte-identical diff, per reviewer key
	// exactly like identicalVerdicts. The approval branch resets that
	// counter because an approval ends the reviewer's loop — the fatal
	// "progress by definition" assumption that let an approving reviewer
	// wedge the freshness loop forever — so this is the one streak no
	// existing counter can carry. The digest rides beside the count: a
	// streak is consecutive only while the diff stays byte-identical, and
	// a changed digest (or any non-approval) resets it. Workflow-local
	// state like the maps above: replay re-derives it from recorded
	// results.
	identicalApprovals      map[reviewerKey]int
	identicalApprovalDigest map[reviewerKey]string

	// writeScopeViolations counts the phase write-scope route-backs
	// (enforceWriteScope, the feature-dev flow's structural scope gate): a
	// clean scoped round resets it, and maxWriteScopeViolations in a row
	// parks the run. Workflow-local like the counters above: replay
	// re-derives it from recorded activity results.
	writeScopeViolations int

	// redSignature and redProdDigest are the MISROUTED_PHASE breaker's
	// standing evidence: the previous red round's failure signature and
	// production-diff digest (misrouteBreaker). A trip — the same
	// signature twice over an unchanged production diff — parks the run:
	// the pipeline relaunched the same phase for a failure its edits
	// cannot fix. Workflow-local like the counters above: replay
	// re-derives it from recorded activity results.
	redSignature  string
	redProdDigest string

	// writeScopeGate and misrouteGate are the memoized version markers
	// (phaseWriteScopeChangeID, misrouteBreakerChangeID): the dispatches
	// both gates add — the changed-path captures and scope checks around
	// the flow's rounds, the production-diff digest per red round — must
	// not issue on a pre-marker history, whose recorded rounds carry none
	// of them. Memoized at startRun like every marker here.
	writeScopeGate bool
	misrouteGate   bool

	// lastSuiteDigest is the worktree diff digest captured right after a
	// successful suite execution (suiteFreshnessApprovalLoopFixChangeID,
	// runSuite): the baseline the digest-gated approval stamp compares
	// ReviewResult.DiffDigest against. An approval whose collected digest
	// equals this baseline touched nothing the suite validated and stamps
	// no lastEdit — the approval cannot re-arm the freshness gate against
	// the suite that just passed — while a differing digest is evidence
	// the reviewer edited the tree and stamps as before (the
	// 2026-12-15 reviewer-edit guarantee). Empty — a capture that never
	// ran (pre-marker replay) or failed — means no evidence: the stamp
	// suppresses on approval rather than re-creating the loop through a
	// guaranteed-stale stamp. Workflow-local like the digests above.
	lastSuiteDigest string

	// suiteRevalidations counts freshness-gate re-entries (suiteGate &&
	// suiteStale() continues) across the whole run, shared by all three
	// re-entry sites (both test-phase faces and the test-only flow): one
	// counter for one loop, parked at maxSuiteRevalidations. Replayed
	// history re-increments it deterministically — it rides recorded
	// gate outcomes, like every workflow-local counter here.
	suiteRevalidations int

	// lastReviewDigest is each role's most recent review-round diff digest
	// (ReviewResult.DiffDigest), the "changed since the previous review
	// round" baseline the strike reforms compare against — keyed by role
	// alone on purpose: the unchanged-tree rationale is
	// reviewer-independent. lastVerdictDigest is narrower — the digest of
	// the round that produced the standing lastVerdictBody, keyed by
	// reviewer like the body: a round whose diff equals the one the
	// standing verdict was rendered on takes the swift path — the verdict
	// carries forward, no provider call. Digests are workflow-local state
	// like the bodies above: replay re-derives them from recorded results.
	lastReviewDigest  map[activities.SessionRole]string
	lastVerdictDigest map[reviewerKey]string

	// lastVerdictReply is the implementing agent's reply the standing
	// verdict answered, keyed by reviewer like the body: the swift carry
	// requires the reply unchanged too — a changed reply over an unchanged
	// diff is the implementer disputing the verdict, and it buys a full
	// adjudication round instead of a carried repeat. Workflow-local like
	// the maps above: replay re-derives it from recorded agent results.
	lastVerdictReply map[reviewerKey]string

	// lastVerdictRebuild records whether the reviewer's standing verdict
	// body (lastVerdictBody) was a REBUILD: the swift path must carry the
	// kind, not just the body — a carried changes-requested routes to the
	// fix round, a carried REBUILD must route back to the implementation
	// cycle. Workflow-local like the maps above: replay re-derives it
	// from recorded results.
	lastVerdictRebuild map[reviewerKey]bool

	// judgeRan latches the reviewer-conflict arbitration: one short-lived
	// RoleJudge round per run (maintainer ruling, 2026-12-31). Once it has
	// ruled, a recurring conflict falls back to the standing rebuild cap —
	// the judge is the tie-breaker, never a loop participant. Workflow-local
	// like every counter here: replay re-derives it from the recorded
	// arbitration dispatch.
	judgeRan bool
	// judgeSession carries the judge's own conversation id (RoleJudge) —
	// never resumed from either reviewer's session.
	judgeSession string

	// scopeViolations is the run's append-only write-scope violation
	// record (maintainer ruling, 2026-12-31): one entry per
	// VerifyWriteScopeActivity verify that flagged round-attributable
	// frozen-path writes or deletions. Writer: enforceWriteScope
	// (internal/workflows/writescope.go), which appends before every
	// route-back/park; reader: review(), which renders the record into
	// every dispatched reviewer round's focus. A later clean verify never
	// clears earlier entries — a violation fixed by a revert stays on the
	// record, because it is still a fact about the work under judgment.
	// Workflow-local like the judge fields above: replay re-derives it
	// deterministically from the recorded scope-check activity results.
	scopeViolations []string

	devSession, testSession             string
	devReviewSession, testReviewSession string

	// plannerSession carries the tiny flow's planner stage conversation
	// id (RolePlanner): the plan and re-plan rounds chain there — their
	// own session on the tiny.planner model — never the coding model's
	// devSession, whose rounds consume the approved plan only as prompt
	// text (see TinyWorkflow).
	plannerSession string

	// triageSession carries the test-phase entry classification's own
	// conversation id (RoleTriage), stored back after a round like every
	// reviewer's. Cleared at every arm so each entry classification starts
	// fresh — no classification verdict survives a dev-loop restart, and
	// neither does the conversation that produced it; the round's own
	// retries start fresh too (ReviewInput.Triage suppresses the
	// recorded-session fallback): the classification prompt is
	// self-contained, so resuming a killed attempt's conversation has no
	// value a fresh attempt lacks.
	triageSession string

	// triageArmed gates the test-phase entry classification. Armed at
	// test-phase start and re-armed by every dev rebuild restart: the
	// first failed suite of an armed entry routes through the
	// classification round (RoleTriage) before the tester loop runs, and
	// the gate then disarms for the rest of that entry — every subsequent
	// red goes straight to the tester, ungated (the swift-and-ungated
	// rule: no review or classification round ever sits between a red
	// suite and the tester's fix round after entry).
	triageArmed bool

	// baselineFace is the preflight gate's suite verdict ("green"/"red"),
	// threaded to the entry classification as its regressive/additive
	// anchor's baseline evidence. Empty — a baseline that never ran (the
	// validated-baseline skip), timed out (no verdict to face), or a flow
	// whose preflight predates the field — means unavailable.
	baselineFace string

	// devReply is the implementing agent's latest reply text: runAgent
	// records it on every RoleDev round, and every implementation review
	// carries it (reviewOpts.agentReply), so a skip the round declares in
	// its reply reaches the reviewer instead of dying in a conversation
	// the reviewer never sees. Test rounds are untouched — the flows track
	// testerReply themselves, including the rebuild re-point.
	devReply string

	// noDeliverySalvage, when non-nil, opts the next agent round's
	// no-delivery kill into salvage: instead of the park, runAgent stores
	// the killed round's stranded prose (activities.NoDeliveryCapturedText)
	// through the pointer and returns the sentinel error for the caller to
	// route. Set around the tiny plan phase's rounds — the opening
	// planner round, its artifact re-ask and the plan-review re-plan lap
	// (under the TINY-PLAN.md face the capture is narration the face discards
	// — TINY-PLAN.md wins or the re-ask runs) — and the tiny parse seat, whose
	// captured prose the tool-parse salvage transcribes with one
	// parsing-AI call (all see TinyWorkflow); every other stage leaves it
	// nil and takes the park. A kill with no capture in its error parks
	// even under the seat: salvaging "" would only move the park one call
	// frame — unless noDeliveryDefer hands the park back to the caller
	// (the tiny plan artifact face's one resume continuation runs before
	// anything terminal records).
	noDeliverySalvage *string

	// noDeliveryDefer, when set alongside noDeliverySalvage, opts the
	// next agent round's capture-less no-delivery kill out of runAgent's
	// park: the raw sentinel returns to the caller, which owns the
	// terminal decision (TinyWorkflow's plan artifact face re-asks once
	// for TINY-PLAN.md and parks only on the re-ask's own death). Set for the
	// tiny plan phase's TINY-PLAN.md-gated rounds — the opening planner round,
	// its artifact re-ask, and the plan-review re-plan lap — and cleared
	// with the seat; every other stage parks inside runAgent exactly as
	// before.
	noDeliveryDefer bool

	// skillDevReviewSessions and skillTestReviewSessions chain each entry
	// of the run's review_skill_list to its own reviewer conversation —
	// one ping-pong per skill per phase, each resuming its own session
	// across rounds exactly like the default reviewer's. Indexed by skill
	// list position; sized at startRun and untouched (all empty) when the
	// run carries no skill list.
	skillDevReviewSessions  []string
	skillTestReviewSessions []string
}

// startRun builds the run's shared machinery and returns it with the
// worktree-cleanup function, which the caller must defer before creating
// the worktree: the defer has to be registered ahead of the create
// activity so that a cancellation during create still cleans up. The
// cleanup runs on a disconnected context so cancelling the workflow does
// not cancel the cleanup itself, and tolerates state that never came to
// exist. It deletes only the in-flight feat/ branch; approved work was
// renamed to the preserved prefix by FinalizeWorktreeActivity and survives.
// A run carrying DependsOn blocks here — ahead of the worktree, the single
// choke point every flow passes through — until its dependency resolves; a
// broken chain is the returned error, with nothing ever scheduled.
func startRun(ctx workflow.Context, input PipelineInput) (*pipelineRun, func(), error) {
	logger := workflow.GetLogger(ctx)

	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 15 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, ao)
	// Agent rounds get their own, wider ceiling: a whole-repo analysis
	// or slow build legitimately overruns the shared 15 minutes. Same
	// replay-safe zero fallback as TestTimeout below.
	agentTimeout := input.AgentRunTimeout
	if agentTimeout <= 0 {
		agentTimeout = config.DefaultAgentRunTimeout
	}
	agentCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: agentTimeout,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	// Reviewer rounds are jailed rounds too — a whole-repo review
	// legitimately runs long — but they historically shared the fixed
	// 15-minute ceiling above, which killed long reviews mid-verdict and
	// burned the whole timeout streak on one slow stage (a review that
	// needs more than one window could never succeed). They get their own
	// configurable ceiling, defaulting to the historical 15 minutes. Same
	// replay-safe zero fallback as the agent timeout; with the reviewer's
	// session resumed across windows (see the activities' session
	// tracking), consecutive timeouts accumulate progress instead of
	// restarting.
	reviewTimeout := input.ReviewTimeout
	if reviewTimeout <= 0 {
		reviewTimeout = config.DefaultReviewTimeout
	}
	reviewCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: reviewTimeout,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	// Cleanup gets its own ceiling too: committing the aborted snapshot
	// and removing a large worktree (a build tree can hold hundreds of
	// thousands of files) is filesystem-bound work that legitimately
	// overruns the shared 15 minutes. Same replay-safe zero fallback as
	// the agent timeout.
	cleanupTimeout := input.CleanupTimeout
	if cleanupTimeout <= 0 {
		cleanupTimeout = config.DefaultCleanupTimeout
	}
	cleanupCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: cleanupTimeout,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	// The suite and its command discovery share the wider tests_timeout
	// ceiling: command discovery (itself an agent round when nothing
	// statically detects) plus a cold build can legitimately overrun the
	// shared 15 minutes. They run on different queues, though: discovery
	// stays on this workflow's queue (its AI fallback is a jailed round
	// needing the worker's provider environment), while suites execute on
	// the deployment's suite queue served by the agent-free test worker —
	// suite runtime answers only to tests_timeout, outside the
	// agent-slot semaphore, and Get still uses ctx so cancellation
	// propagates normally. The queue is the fleet-shared "test" when the
	// run's config shares suites (the default, and the pre-field
	// fallback), or the derived "<queue>-test" when it opted out — the
	// worker's pollers follow the same config, so a deployment never
	// schedules on a queue its own workers ignore.
	testTimeout := input.TestTimeout
	if testTimeout <= 0 {
		testTimeout = config.DefaultTestsTimeout
	}
	discoverCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: testTimeout,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	suiteQueue := config.ReservedTestTaskQueue
	if input.SharedTestQueue != nil && !*input.SharedTestQueue {
		suiteQueue = config.TestQueueFor(input.TaskQueue)
	}
	testExecCtx := workflow.WithTaskQueue(discoverCtx, suiteQueue)

	flowScope := FlowScope(input.Flow)
	// The in-flight branch carries the flow segment too: a flow-scoped run's
	// cleanup sweeps only its own flow's stale branches.
	branchScope := ""
	if flowScope != "" {
		branchScope = flowScope + "-"
	}
	r := &pipelineRun{
		input:                   input,
		logger:                  logger,
		ctx:                     ctx,
		agentCtx:                agentCtx,
		reviewCtx:               reviewCtx,
		cleanupCtx:              cleanupCtx,
		testTimeout:             testTimeout,
		agentRunTimeout:         agentTimeout,
		discoverCtx:             discoverCtx,
		testExecCtx:             testExecCtx,
		lastVerdictBody:         map[reviewerKey]string{},
		identicalVerdicts:       map[reviewerKey]int{},
		identicalApprovals:      map[reviewerKey]int{},
		identicalApprovalDigest: map[reviewerKey]string{},
		lastReviewDigest:        map[activities.SessionRole]string{},
		lastVerdictDigest:       map[reviewerKey]string{},
		lastVerdictReply:        map[reviewerKey]string{},
		lastVerdictRebuild:      map[reviewerKey]bool{},
		consecutiveLiveBackoffs: 0,
		guideCh:                 workflow.GetSignalChannel(ctx, "guide"),
		directCh:                workflow.GetSignalChannel(ctx, "guide-direct"),
		wakeupCh:                workflow.GetSignalChannel(ctx, "wakeup"),
		branchName:              fmt.Sprintf("feat/%sissue-%s-%s", branchScope, input.IssueID, workflow.Now(ctx).Format("20060102-1504")),
		// One reviewer conversation per skill review, per phase.
		skillDevReviewSessions:  make([]string, len(input.ReviewSkillList)),
		skillTestReviewSessions: make([]string, len(input.ReviewSkillList)),
	}
	r.worktreeInput = activities.WorktreeInput{
		RepoPath:     input.RepoPath,
		TaskQueue:    input.TaskQueue,
		IssueID:      input.IssueID,
		BranchName:   r.branchName,
		BranchPrefix: input.BranchPrefix,
		BaseBranch:   input.BaseBranch,
		Flow:         flowScope,
		Authorship:   input.Authorship,
		WorkflowID:   workflow.GetInfo(ctx).WorkflowExecution.ID,
		// TaskTouchesJail stays false here: force-staging .ai-jail at
		// finalize is opt-in per flow — only the workflows that unlock
		// jail edits (feature-dev, dev-only) set it, so every other
		// flow keeps the fail-safe discard of any out-of-scope jail
		// edit `git add -A` gives for free.
		// The -l run's resolved task text: the worktree creation writes
		// the scratch file the jailed rounds re-read mid-run (empty for
		// every other run — nothing written, nothing mounted).
		LabyrinthTaskText: input.LabyrinthTaskText,
	}
	r.vis = visibilityEnabled(ctx)
	r.starvedStatus = starvedStatusEnabled(ctx)
	r.relayPoolProbe = workflow.GetVersion(ctx, relayPoolLivenessChangeID, workflow.DefaultVersion, 1) == 1
	// The completion-time file-count stamp (the dash's Files face): the
	// version marker keeps pre-marker replays byte-identical — a history
	// recorded before the stamp schedules no count dispatch at finalize.
	r.deliverableCounts = workflow.GetVersion(ctx, deliverableCountsChangeID, workflow.DefaultVersion, 1) == 1
	r.suiteGate = suiteFreshnessEnabled(ctx)
	r.swiftProbe = swiftReviewProbeEnabled(ctx)
	// The labyrinth status stamps (spec 004): ref presence is the write
	// gate; the version marker keeps pre-marker replays byte-identical.
	r.labyrinth = input.LabyrinthTask != "" && labyrinthStatusEnabled(ctx)
	r.labyrinthEvidence = input.LabyrinthTask != "" && labyrinthEvidenceEnabled(ctx)
	// The suite-freshness wedge fix (digest-gated approval stamp,
	// post-suite digest baseline, re-entry cap, approval watchdog), memoized
	// at the choke point like the markers above: a pre-fix recorded history
	// replays byte-identically, so its recorded suites collect no digest
	// baseline and its recorded stamps stay unconditional.
	r.approvalLoopFix = suiteFreshnessApprovalLoopFixEnabled(ctx)
	// The suite-command memoization marker: resolveTestCommand freezes the
	// first resolution only behind it — a pre-marker history recorded a
	// re-resolution per suite surface, and replay must keep issuing those
	// dispatches (see suiteCommandMemoChangeID).
	r.suiteMemo = suiteCommandMemoEnabled(ctx)
	// The feature-dev phase write-scope gate and the MISROUTED_PHASE
	// no-progress breaker: both add dispatches their pre-marker histories
	// never recorded (the changed-path captures and scope checks around
	// the flow's rounds; the production-diff digest per red round), so
	// both stay disarmed on replay — memoized at the choke point like the
	// markers above (phaseWriteScopeChangeID, misrouteBreakerChangeID).
	r.writeScopeGate = phaseWriteScopeEnabled(ctx)
	r.misrouteGate = misrouteBreakerEnabled(ctx)
	// Reviewer/tester self-run (2026-12-16 ruling): submit-resolved like
	// the input's other policy fields — nil (a pre-field input) keeps the
	// self-run off, replay-safe by the same construction SkipPreflight
	// uses.
	r.reviewerSelfTest = input.ReviewerSelfTest != nil && *input.ReviewerSelfTest
	// Evaluated pre-await like the four gates above — see
	// pipelineRun.jailedActivity for the replay contract.
	r.jailedActivity = jailedAgentActivity(ctx)
	// Mid-round liveness: a jailed claude/pi/codex round signals
	// cot-progress as its transcript advances, and this receive loop — a
	// workflow goroutine the SDK dispatches while the main goroutine is
	// parked in the round activity — upserts LastActivityAt with the
	// signaled stamp, so the column moves with the round's CoT output and
	// not only at the round boundaries touch() stamps. Replay-safe: the
	// signal rides history, so the upsert re-executes with the same value;
	// an unparseable payload degrades to workflow.Now. Without the
	// visibility marker the loop never arms — unreceived signals merely
	// buffer.
	if r.vis {
		cotCh := workflow.GetSignalChannel(ctx, activities.CotProgressSignal)
		workflow.Go(ctx, func(ctx workflow.Context) {
			for {
				var stamp string
				if !cotCh.Receive(ctx, &stamp) {
					return
				}
				at, err := time.Parse(time.RFC3339, stamp)
				if err != nil {
					at = workflow.Now(ctx)
				}
				workflow.UpsertSearchAttributes(ctx, map[string]interface{}{LastActivityAttr: at})
			}
		})
	}
	// Run-identity visibility stamps: WingsRepo names the repo the run
	// works on (verbatim from the existing input — no new field), and
	// WingsTaskFile names the -task task file the run was submitted
	// with, stamped only when set (never an empty keyword). Behind the
	// same visibilityChangeID gate as every upsert, and static values
	// like WingsDependsOn's stamp: the upserts re-execute with the
	// same values on replay. Literal maps like every other upsert site —
	// the lockstep pin (TestSearchAttributeNamespaceLockstep) reads the
	// source and refuses a computed key it cannot see.
	if r.vis {
		workflow.UpsertSearchAttributes(ctx, map[string]interface{}{WingsRepoAttr: input.RepoPath})
		if input.TaskFile != "" {
			workflow.UpsertSearchAttributes(ctx, map[string]interface{}{WingsTaskFileAttr: input.TaskFile})
		}
		// The -l run's numeric labyrinth task id (`wings list`'s TASK
		// column), stamped only when set — never an empty keyword —
		// input-conditioned like the stamps above, so replay re-derives
		// the same value with no fresh marker.
		if input.LabyrinthTaskID != 0 {
			workflow.UpsertSearchAttributes(ctx, map[string]interface{}{WingsLabyrinthTaskAttr: strconv.Itoa(input.LabyrinthTaskID)})
		}
	}
	if input.DependsOn != "" {
		if err := r.awaitDependency(); err != nil {
			return nil, nil, err
		}
	}
	r.setStatus(StatusRunning)
	r.touch()
	return r, func() {
		// NewDisconnectedContext returns (Context, CancelFunc) — the second
		// value is not an error. Detach the cancel from this deferred func's
		// lifetime only after the cleanup activity has completed.
		dctx, cancel := workflow.NewDisconnectedContext(cleanupCtx)
		defer cancel()
		if err := workflow.ExecuteActivity(dctx, activities.CleanupWorktreeActivity, r.worktreeInput).Get(dctx, nil); err != nil {
			logger.Error("Failed to clean up worktree", "Error", err)
		}
	}, nil
}

// createWorktree creates the run's worktree, recording its location and
// base commit for the rounds and gates that follow. It runs on the run's
// shared 15-minute context — the caller's bare workflow context carries no
// activity options.
func (r *pipelineRun) createWorktree() error {
	var worktree activities.WorktreeOutput
	if err := workflow.ExecuteActivity(r.ctx, activities.CreateWorktreeActivity, r.worktreeInput).Get(r.ctx, &worktree); err != nil {
		return fmt.Errorf("create worktree: %w", err)
	}
	r.worktree = worktree
	r.reviewBaseHead = worktree.BaseHead
	return nil
}

// park returns the run's park error carrying the full reason: a reviewer
// NEEDS_MAINTAINER verdict, a structural gate the agent cannot satisfy, or
// anything else only a maintainer can resolve. The registration's
// CompleteGreen wrapper turns this error into a green completion whose
// result carries the reason (see ErrAwaitingMaintainer); the deferred
// cleanup has already preserved the attempt's work on its aborted/ branch,
// so `wings continue` restarts from it.
//
// A park is an automatic terminal state, so the terminal freshness gate
// applies: when agent rounds ran after the last suite execution, the
// suite runs once first, whatever the park's cause — the final state
// reaches a suite verdict and the park record says which (a maintainer
// restarting the run knows whether the preserved tree is green). A human
// cancel or abort never routes through here and stays ungated. The
// force-run is best-effort: the park decision is already made, so a
// failure is appended to the reason, never a replacement for it.
func (r *pipelineRun) park(reason string) error {
	if r.suiteGate && r.suiteStale() {
		r.logger.Info("Suite stale at park (agent rounds ran after the last suite execution); running the suite once before parking")
		result, ran := r.forceTerminalSuite("park")
		switch {
		case !ran:
			reason += "\n\n(suite freshness run at park did not execute — the final state is unvalidated)"
		case result.TimedOut:
			reason += "\n\n(suite freshness run at park timed out — it produced no verdict on the final state)"
		case result.Passed:
			reason += "\n\n(suite freshness run at park: green)"
		default:
			reason += "\n\n(suite freshness run at park: RED — the final state never passed the suite)"
		}
	}
	return r.parkRaw(reason)
}

// parkRaw records the park decision itself — ErrAwaitingMaintainer with
// the reason — without park's freshness force-run. For callers that have
// already decided and recorded the freshness outcome in their reason
// (the tiny approve gate's failure branches): routing them through park
// would re-check suiteStale, and on a not-ran outcome re-fire the
// force-run a second time at the terminal transition — a second suite
// execution, and a record whose "did not execute" line could be followed
// by a fresh attempt's "green". The reason is also where park durability
// is made explicit: parkRaw appends the per-issue aborted/ branch the
// deferred cleanup snapshots the worktree onto, so the park record — the
// run result the operator reads — names where the work lives and never
// reads as work loss.
func (r *pipelineRun) parkRaw(reason string) error {
	// The labyrinth failed stamp rides the park site: any run that stops
	// without completing its implementation stamps failed, including one
	// that parks before any agent round dispatched (filed → failed is
	// legal in labyrinth's any-transition machine). Fail-open: the write
	// sites absorb their own errors (task-log note), never control flow.
	r.labyrinthStamp("failed", "", "")
	// Park durability: the deferred cleanup commits every non-finalized
	// run's worktree onto the per-issue aborted/ branch
	// (preserveAbortedWork), and the accepted sub-task commits
	// (tinySubtaskCommitChangeID) ride that branch too. Name it in the
	// reason — the one record the operator actually reads. A park before
	// the worktree was created has nothing to snapshot and keeps the bare
	// reason; a name the input cannot derive (an invalid issue id)
	// degrades the same way — fail-open, never control flow.
	if r.worktree.WorktreePath != "" {
		if aborted, err := activities.AbortedBranchNameFor(r.worktreeInput.IssueID, r.worktreeInput.Flow); err == nil {
			reason += "\n\nWork preserved on branch " + aborted +
				" (the deferred cleanup commits the worktree there; `wings continue` restarts from it)"
		}
	}
	return fmt.Errorf("%w: %s", ErrAwaitingMaintainer, reason)
}

// stopCanceledError is the run's own canceled stop: the bare
// *temporal.CanceledError the SDK turns into a CancelWorkflowExecution
// close, wrapped so the stop is recognizable as the run's own — a wipe's
// cancellation arrives as the SDK's bare canceled errors out of the
// sleeps (workflow.ErrCanceled among them), never wearing this wrapper,
// so the stop faces keep a face a wipe cannot wear (canceledStopFace).
// Error() is the reason text — the stop's diagnostic, what the error the
// flow returns reads as — and the same reason rides the cancellation
// details for readers that pull them off the surfaced
// *temporal.CanceledError.
type stopCanceledError struct {
	*temporal.CanceledError
	reason string
}

func (e *stopCanceledError) Error() string { return e.reason }

// Unwrap exposes the carried *temporal.CanceledError: anything matching
// for a cancellation — the SDK's close recognition among it — sees the
// run's own stop as a cancellation.
func (e *stopCanceledError) Unwrap() error { return e.CanceledError }

// stopCanceled stamps the run's WingsStatus canceled and returns the
// run's own stop error (stopCanceledError): a bare
// *temporal.CanceledError carrying the reason, which CompleteGreen
// unwraps before the error leaves the workflow, so the SDK's own
// recognition converts the workflow's return into a
// CancelWorkflowExecution close: Temporal records ExecutionStatus
// Canceled, and the stop faces — the red preflight baseline, the broken
// dependency chain — end stopped, not parked, not failed. The reason
// text rides the close as the cancellation failure's details payload,
// retrievable from the surfaced *temporal.CanceledError's details
// accessors — never from that bare error's Error(), whose text is the
// SDK's fixed close message; the wrapper's own Error() carries the
// reason for every reader that meets the stop before the unwrap.
// CompleteGreen recognizes the face (canceledStopFace) and stamps the
// same terminal status at the choke point, so the closed run carries the
// pair (Canceled, WingsStatus canceled) — distinct from a wipe's
// Canceled close over a stale live-state stamp.
func (r *pipelineRun) stopCanceled(reason string) error {
	r.setStatus(StatusCanceled)
	r.logger.Info("Run stopped canceled", "Reason", reason)
	return &stopCanceledError{CanceledError: temporal.NewCanceledError(reason).(*temporal.CanceledError), reason: reason}
}

// labyrinthStatusChangeID gates the labyrinth task-status stamps behind
// workflow.GetVersion, for the same replay reason as every marker here:
// the stamps schedule an activity command a pre-marker history does not
// hold, so replaying one must keep them off. Evaluated once per
// execution, at startRun beside the other markers — and only when the
// input carries a -l/--labyrinth ref, so histories without one never
// issue the marker command at all (deterministic: the input is recorded
// history).
const labyrinthStatusChangeID = "labyrinth-status-stamps"

func labyrinthStatusEnabled(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, labyrinthStatusChangeID, workflow.DefaultVersion, 2) >= 1
}

// labyrinthEvidenceEnabled is the marker's second face: the finalize
// seam's branch+commit attach rides version 2, where the first face's
// stamps rode version 1. Version-1 histories replay with the stamps and
// without the seam, byte-identically; DefaultVersion replays with
// neither. Memoized per execution like every marker here, so the
// seam-side reads see the same version the stamps' gate recorded.
func labyrinthEvidenceEnabled(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, labyrinthStatusChangeID, workflow.DefaultVersion, 2) >= 2
}

// labyrinthStamp dispatches one labyrinth status write for a run carrying
// -l/--labyrinth: `labyrinth state <ref> <state> -p <project>`, preceded
// by the branch attach when branch is set, the attach carrying
// `--commit <hash>` when commit is too (only the finalize seam's
// re-stamp knows a hash). Project is the input's
// LabyrinthProject override, else the repo-root basename (labyrinth's own
// project convention). Fail-open is the contract: any failure — the
// binary missing, the task unknown, a state the installed labyrinth does
// not know yet — was appended to the task log by the activity and is
// logged here; control flow never notices.
func (r *pipelineRun) labyrinthStamp(state, branch, commit string) {
	if !r.labyrinth {
		return
	}
	project := r.input.LabyrinthProject
	if project == "" {
		project = filepath.Base(r.input.RepoPath)
	}
	in := activities.LabyrinthStatusInput{
		TaskRef: r.input.LabyrinthTask,
		Project: project,
		Branch:  branch,
		Commit:  commit,
		State:   state,
	}
	if err := workflow.ExecuteActivity(r.ctx, activities.LabyrinthStatusActivity, in).Get(r.ctx, nil); err != nil {
		r.logger.Warn("labyrinth status write failed; the run continues (fail-open)",
			"Task", in.TaskRef, "State", state, "Error", err)
	}
}

// labyrinthOpener stamps the flow's opening agent-round dispatch: the
// run's branch is attached to the task, then the task moves to started.
// Called at each flow's opening dispatch — structurally once per attempt;
// review and fix re-dispatches never re-enter it. A continued run's
// opening dispatch re-stamps started (idempotent — any transition is
// legal and repeats are no-ops in labyrinth).
func (r *pipelineRun) labyrinthOpener() {
	r.labyrinthStamp("started", r.branchName, "")
}

// labyrinthImplemented stamps the implementation-loop exit — the
// code-review APPROVED that ends a flow's impl↔review loop (dev-only's
// run-finish exit included). A test-phase rebuild that re-enters and
// re-exits the loop re-stamps the same value: idempotent, no guard state.
func (r *pipelineRun) labyrinthImplemented() {
	r.labyrinthStamp("implemented", "", "")
}

// suiteStale reports whether the run's last suite execution predates its
// last agent round — the terminal freshness gate's condition. No edits
// (zero lastEdit) is never stale: nothing needs validating. A run whose
// last suite predates its first edit — a continued run whose baseline
// skip recorded no suite of its own, or any run whose dev rounds
// postdate the test phase's last look — is stale.
func (r *pipelineRun) suiteStale() bool {
	return r.lastEdit.After(r.lastSuite)
}

// suiteRevalidate is the one shared exit for every freshness-gate
// re-entry continue (both test-phase faces and the test-only flow): it
// counts the re-entry and reports whether the run may continue, parking
// with a loop-naming reason once the re-entries exceed
// maxSuiteRevalidations. The shared counter is the backstop cap on the
// suite-freshness re-entry loop — the one loop exit in the file that
// carried no counter, which let an approving reviewer cycle green,
// green, approve forever. Under the digest-gated approval stamp the gate
// fires only on real edits, so hitting the cap means an oscillating
// reviewer (edit → approve → edit → …) that the loop cannot converge on.
func (r *pipelineRun) suiteRevalidate() error {
	if !r.approvalLoopFix {
		return nil
	}
	r.suiteRevalidations++
	if r.suiteRevalidations > maxSuiteRevalidations {
		return r.park(fmt.Sprintf("test phase re-entered on the suite-freshness re-entry loop more than %d times (%d) — a reviewer keeps re-staling the tree after each revalidation, so the loop cannot converge; a maintainer must arbitrate",
			maxSuiteRevalidations, r.suiteRevalidations))
	}
	return nil
}

// forceTerminalSuite runs the suite once for a terminal transition whose
// suite state is stale: one execution of the already-resolved suite
// command, on the same context and queue the test phase uses, the
// outcome absorbed — an execution failure is logged and reported in ran,
// never failed onward, because the caller's transition decision is
// already made and the gate's whole job is to buy the record a validated
// final state. A run that never resolved a suite command (a no-suite
// repository, or a flow that died before the gate) has nothing to
// execute — discovering one at the terminal transition would spend an
// agent round there — so it reports not-ran. When ran, result is the
// suite's outcome and result.TimedOut distinguishes a verdict-less round
// (the suite burned its whole ceiling without finishing) from a red one —
// callers must render the difference: a suite that never finished did
// not come out red.
func (r *pipelineRun) forceTerminalSuite(transition string) (result activities.TestResult, ran bool) {
	if r.suiteCommand == "" {
		r.logger.Warn("Terminal suite freshness gate has no resolved suite command to run; the transition proceeds unvalidated",
			"Transition", transition)
		return activities.TestResult{}, false
	}
	result, err := r.runSuite(r.suiteCommand)
	if err != nil {
		r.logger.Warn("Terminal suite freshness run failed; the transition proceeds unvalidated",
			"Transition", transition, "Error", err)
		return activities.TestResult{}, false
	}
	r.logger.Info("Terminal suite freshness run complete",
		"Transition", transition, "Passed", result.Passed, "TimedOut", result.TimedOut)
	return result, true
}

// setStatus upserts the WingsStatus visibility attribute; a no-op
// without the version marker (see r.vis).
func (r *pipelineRun) setStatus(s RunStatus) {
	if !r.vis {
		return
	}
	setRunStatus(r.ctx, s)
}

// touch stamps the LastActivityAt visibility attribute at each completed
// round; a no-op without the version marker (see r.vis). Mid-round the
// column also advances on its own — startRun's cot-progress receive loop
// upserts the in-flight round's transcript stamps — so touch() owns the
// boundaries, not the whole column.
func (r *pipelineRun) touch() {
	if !r.vis {
		return
	}
	touchLastActivity(r.ctx)
}

// guidanceText formats drained operator guidance as the prompt prefix both
// delivery modes share.
func guidanceText(parts []string) string {
	return "OPERATOR GUIDANCE (sent while this pipeline was running — treat as direct instructions from the operator, taking precedence over earlier plan assumptions):\n- " +
		strings.Join(parts, "\n- ")
}

// drainGuidance returns the operator guidance sent since the last round
// (`wings guide --wait`), formatted as a prompt prefix; empty when none
// arrived. Draining a signal channel is not a workflow command — adding it
// mid-run is replay-safe.
func (r *pipelineRun) drainGuidance() string {
	return drainSignalChannel(r.guideCh)
}

// drainDirect returns the operator guidance sent for direct delivery
// (`wings guide` and `run -a` without --wait), formatted as the same
// prompt prefix; empty when none arrived. It is drained at the top of
// runAgent — the one dispatch every agent round routes through — so the
// message lands in the next round's prompt whatever kind of round it is,
// instead of waiting for a reviewer-triggered fix round like guideCh. A
// round already in progress finishes first: nothing interrupts a running
// agent, and a run that finishes before another round starts never
// consumes the message. Draining a signal channel is not a workflow
// command — adding it mid-run is replay-safe.
func (r *pipelineRun) drainDirect() string {
	return drainSignalChannel(r.directCh)
}

// drainSignalChannel drains one guidance channel dry and formats its
// messages as the operator-guidance prompt prefix.
func drainSignalChannel(ch workflow.ReceiveChannel) string {
	var parts []string
	for {
		var g string
		if !ch.ReceiveAsync(&g) {
			break
		}
		if g != "" {
			parts = append(parts, g)
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return guidanceText(parts)
}

// heartbeatStamp is the stamp the hourly exhaustion heartbeat applies:
// starved once the starved-run-status marker lands, waiting before it —
// matching whatever history a pre-marker replay recorded.
func (r *pipelineRun) heartbeatStamp() RunStatus {
	if r.starvedStatus {
		return StatusStarved
	}
	return StatusWaiting
}

// heartbeat absorbs one API-exhaustion hit: sleep quotaHeartbeatInterval
// and retry the same round, up to maxQuotaHeartbeats times, then give up
// into a park. Any completed round resets the streak, so a later
// exhaustion gets a fresh budget. The sleep ends early on the "wakeup"
// signal (`wings worker wakeup`) — the operator's lever for resuming
// the round the moment the provider has actually recovered.
// stamp is the visibility stamp applied for the sleep: starved for a pool
// shown dry (once the marker lands), waiting otherwise — including unknown
// pool state, where no pool was ever shown to be dry and stamping starved
// would be a bogus verdict.
func (r *pipelineRun) heartbeat(err error, stage string, stamp RunStatus) error {
	r.quotaHeartbeats++
	if r.quotaHeartbeats > maxQuotaHeartbeats {
		return r.park(fmt.Sprintf("agent API still exhausted after %d hourly heartbeats (stage %q): %v",
			maxQuotaHeartbeats, stage, err))
	}
	r.logger.Warn("Agent API exhausted; sleeping one hour before retrying the round",
		"Stage", stage, "Heartbeat", r.quotaHeartbeats, "Of", maxQuotaHeartbeats)
	// The tri-state dispatch the caller's stamp selects: a dry pool starves
	// (StatusStarved) once the starved-run-status marker lands and waits
	// (StatusWaiting) before it; unknown pool state (unenrolled worker,
	// unreachable relay) is evidence of nothing and waits instead of
	// stamping a bogus starved verdict — waiting-dry pre-marker,
	// waiting-unknown, starved post-marker. Pre-marker replays keep the
	// waiting stamp their history recorded.
	r.setStatus(stamp)
	// The sleep races the "wakeup" signal (`wings worker wakeup`): the
	// timer branch resumes the round when the hour is out, the signal branch
	// the moment the operator — who has verified the provider recovered —
	// says so. Selector over two channels, not a poll: both branches are
	// single history events, replay-safe. A wakeup arriving mid-activity
	// stays buffered in wakeupCh and only skips the next heartbeat, which is
	// still the operator's intent.
	sel := workflow.NewSelector(r.ctx)
	sel.AddFuture(workflow.NewTimer(r.ctx, quotaHeartbeatInterval),
		func(workflow.Future) {})
	sel.AddReceive(r.wakeupCh, func(c workflow.ReceiveChannel, more bool) {
		var woken string
		c.Receive(r.ctx, &woken)
		r.logger.Info("Wakeup signal received; resuming the round before the heartbeat elapsed",
			"Stage", stage, "Heartbeat", r.quotaHeartbeats, "Of", maxQuotaHeartbeats)
	})
	sel.Select(r.ctx)
	r.setStatus(StatusRunning)
	return nil
}

// relayPoolLiveness answers whether the relay pool serving this run still
// has live capacity — the exhausted backoff's discriminator: full-pool dry
// keeps the hourly heartbeat, live capacity takes the short retry (the
// relay redirecting the re-run's request to a live key). The answer comes
// from the relay's per-wire status extension, which lands with the relay
// core; before that exists the only answer is unknown, and unknown is
// treated exactly as the full-pool dry it may be — the hourly heartbeat,
// byte-identical to the pre-pool behavior — so this dispatch merges safely
// ahead of the relay.
//
// The read is an activity result, never a live in-process relay call inside
// apiBackoff's dispatch: a decision not derived from recorded history could
// answer differently on replay and fork the commands the history holds.
type relayPoolState int

const (
	relayPoolUnknown relayPoolState = iota
	relayPoolLive
	relayPoolDry
)

const relayPoolLivenessChangeID = "relay-pool-live-backoff"

// deliverableCountsChangeID gates the completion-time file-count stamp the
// finalize seam dispatches before finalize's commit: the count activity's
// result is the history stamp the dash's walk reads (the Q1 ruling), and a
// pre-marker history — one recorded before the stamp existed — schedules no
// such dispatch, so replaying one must keep the gate off. Memoized per
// execution at startRun like every marker here.
const deliverableCountsChangeID = "deliverable-file-counts"

func (r *pipelineRun) relayPoolLiveness() relayPoolState {
	if !r.relayPoolProbe {
		return relayPoolUnknown
	}
	var live activities.RelayPoolLiveness
	if err := workflow.ExecuteActivity(r.ctx, activities.RelayPoolLivenessActivity).Get(r.ctx, &live); err != nil {
		return relayPoolUnknown
	}
	switch live {
	case activities.RelayPoolLive:
		return relayPoolLive
	case activities.RelayPoolDry:
		return relayPoolDry
	default:
		// Unknown (unenrolled worker, unreachable relay): evidence of
		// nothing, not a failed activity — the workflow maps it to the
		// waiting face, never starved.
		return relayPoolUnknown
	}
}

// apiBackoff absorbs one agent-API failure per its taxonomy kind — the
// dispatch every isAPIExhaustion call site routes through. Pool config
// parks fast (non-retriable config error: the model or pool entry named in
// the error is a maintainer decision, no retry answers it — never the
// heartbeat, never the transients). An authentication/configuration
// rejection parks the same way: the provider refused the request's
// credentials or endpoint configuration (the recorded 401 "Missing
// Authentication header" that previously entered this dispatch as
// exhaustion and spent five hourly heartbeats teaching an operator the
// wrong layer), and no retry, failover, or quota wait answers a wrong key
// — the fix is the wire's configuration. A local-integration failure parks
// the same way: a dead MCP transport, hook, or jailed ai-memory command is
// the operator's host to fix, not a provider state to wait out or fail
// over from (the 2026-11-15 codex run had exactly this enter the
// exhaustion crawl and bench a healthy provider). A generation artifact
// takes the short capped re-run. Exhaustion asks the relay pool first —
// live capacity retries short against a key that can serve, and everything
// else (full-pool dry, or unknown while the relay's status extension has
// yet to land) rides the hourly heartbeat unchanged. Errors whose kind
// predates the typed channel — every history recorded before it existed —
// answer no kind here and fall through to the heartbeat: the exact
// decisions their history holds.
func (r *pipelineRun) apiBackoff(err error, stage string) error {
	kind, typed := apiErrorKind(err)
	switch {
	case typed && kind == activities.APIPoolConfig:
		// The error text names the model and the pool state the relay
		// refused (its construction is the emitter's contract); the park
		// carries it verbatim.
		return r.park(fmt.Sprintf("agent pool config error (stage %q): %v", stage, err))
	case typed && kind == activities.APIAuthConfig:
		// The error text names the agent and the provider's rejection
		// evidence, credentials redacted (redactSecrets, the emitter's
		// contract); the park carries it verbatim and states the
		// category's behavior — a configuration refusal is the operator's
		// fix, never a capacity state to wait out.
		return r.park(fmt.Sprintf("agent api authentication/configuration rejected (stage %q): %v — fix the provider credentials/endpoint configuration for this stage's agent; no retry or quota wait is scheduled", stage, err))
	case typed && kind == activities.APIIntegrationSetup:
		// The error text carries the captured round output (the
		// integration's own diagnostic — what the MCP transport or hook
		// actually said); the park preserves it verbatim for the operator
		// who must fix the host side.
		return r.park(fmt.Sprintf("agent local integration failed (stage %q): %v", stage, err))
	case typed && kind == activities.APIGenerationArtifact:
		return r.artifactBackoff(err, stage)
	case typed && kind == activities.APIExhausted:
		pool := r.relayPoolLiveness()
		if pool == relayPoolLive {
			return r.poolLiveBackoff(stage)
		}
		// Dry → starved stamp (per the starved-run-status marker);
		// unknown → waiting: the pool was never shown to be dry, so
		// stamping starved would be a bogus verdict. Same cadence, same
		// budget, same wakeup race — only the visible stamp changes.
		stamp := r.heartbeatStamp()
		if pool == relayPoolUnknown {
			stamp = StatusWaiting
		}
		return r.heartbeat(err, stage, stamp)
	}
	return r.heartbeat(err, stage, r.heartbeatStamp())
}

// artifactBackoff absorbs one generation-artifact failure: sleep
// artifactBackoffInterval and re-run the round, up to maxArtifactRetries,
// then park. Any completed round resets the streak, like the quota
// heartbeat's. Unlike the heartbeat there is no wakeup race — the wait is
// seconds and the provider is not the party that needs to recover.
func (r *pipelineRun) artifactBackoff(err error, stage string) error {
	r.artifactRetries++
	if r.artifactRetries > maxArtifactRetries {
		return r.park(fmt.Sprintf("agent api generation artifact (retriable) still failing after %d short retries (stage %q): %v",
			maxArtifactRetries, stage, err))
	}
	r.logger.Warn("Generation artifact killed the round; sleeping before re-running it",
		"Stage", stage, "Retry", r.artifactRetries, "Of", maxArtifactRetries, "Backoff", artifactBackoffInterval)
	r.setStatus(StatusWaiting)
	if serr := workflow.Sleep(r.ctx, artifactBackoffInterval); serr != nil {
		return fmt.Errorf("artifact retry sleep (stage %q): %w", stage, serr)
	}
	r.setStatus(StatusRunning)
	return nil
}

// poolLiveBackoff re-runs the round on a short timer when the exhausted
// hit landed on a pool that still has live capacity — the relay redirects
// the retry's request to a live key, so the hourly heartbeat budget is not
// spent on a pool that can serve. When consecutive live backoffs reach
// maxPoolLiveBackoffs the run parks on the same exhaustion budget as a dry
// pool instead of looping 30s re-runs; the counter resets on any successful
// round. If the activity cannot read a complete live summary, the unknown
// result keeps the hourly heartbeat as the safe fallback.
func (r *pipelineRun) poolLiveBackoff(stage string) error {
	if r.consecutiveLiveBackoffs >= maxPoolLiveBackoffs {
		return fmt.Errorf("consecutive live backoffs exhausted after %d; falling back to hourly quota heartbeat",
			maxPoolLiveBackoffs)
	}
	r.logger.Warn("Relay pool still has live capacity; short retry before re-running the round",
		"Stage", stage, "Backoff", poolLiveRetryInterval)
	r.consecutiveLiveBackoffs++
	r.setStatus(StatusWaiting)
	if serr := workflow.Sleep(r.ctx, poolLiveRetryInterval); serr != nil {
		return fmt.Errorf("pool live retry sleep (stage %q): %w", stage, serr)
	}
	r.setStatus(StatusRunning)
	return nil
}

// jailedAgentActivityChangeID gates the agent-activity rename behind
// workflow.GetVersion: the activity type name is a wire string whose
// replay consumer is immutable — the SDK matches replay commands against
// recorded history events by name, so the scheduled spelling must be
// decided per history, never unconditionally (a scheduled-but-unstarted
// task included). Three histories exist: pre-rename (no marker),
// rename-era (marker 1, recorded while the worker's legacy registration
// rewrote every dispatch to the legacy spelling, so its recorded
// schedules hold the legacy name), and post-fix (marker 2, recorded once
// the gate's decision reached the wire). The gate maps each to the
// spelling its own history holds (jailedAgentActivity); the legacy name
// stays registered on the worker (worker_run.go) onto a wrapper of the
// same function for the first two.
const jailedAgentActivityChangeID = "jailed-agent-activity-rename"

// jailedAgentActivity returns the activity type name to schedule for an
// agent round. Called exactly once per execution, from startRun beside
// the early gates (pipelineRun.jailedActivity): GetVersion is memoized
// per execution, and evaluating at the schedule site — deep in the flow,
// past a continuation task's replayed-history boundary — reads the SDK's
// replay branch and schedules the wrong spelling for the history being
// replayed. The mapping is three-way, one spelling per era: pre-rename
// histories (DefaultVersion — no marker) and rename-era histories
// (marker 1, recorded while the worker rewrote every dispatch to the
// legacy spelling, so their recorded schedules hold the legacy name)
// schedule the legacy spelling; marker 2 — recorded by fresh executions
// whose decision reaches the wire — is the only version scheduling the
// new name.
func jailedAgentActivity(ctx workflow.Context) string {
	if workflow.GetVersion(ctx, jailedAgentActivityChangeID, workflow.DefaultVersion, 2) == 2 {
		return "RunJailedAgentActivity"
	}
	return "RunJailedClaudeActivity"
}

// killedRetryBriefing is the killed-round retry briefing (Q2, stamped
// 2026-12-17): appended to the continuation prompt runAgent builds when an
// attempt was cut off mid-round, so the retry knows the attempt died
// before finishing and its uncommitted edits may sit in the worktree —
// read the touched files' current state before editing. It warns, it
// never reaps (Q2 option B rejected: reverting destroys reconciliable
// work). First attempts and slot-busy requeues never see it — the
// briefing rides only this continuation path.
const killedRetryBriefing = "\n\nNote: the previous attempt was killed mid-round before it finished — its uncommitted edits may already be in the worktree, so read the current state of any file you are about to edit before editing it."

// runAgent executes one autonomous agent round in the given role's session,
// resuming it when set, and returns the round's result — its reply text is
// what a test phase relays to its reviewer, and a dev-role round's reply is
// also recorded on the run (devReply) as the implementing agent's latest
// word for every implementation review. The role also scopes the
// activity's recorded-session fallback, so a retry of a round killed at its
// ceiling resumes that role's own conversation. selfTestCmd, when non-empty
// (runAgentSelfTest: a suite resolution completed — the discovery gate, no
// policy gate for this tester leg), arms the round's
// own scoped suite self-run inside the activity: the tester reads its own
// suite's face and reports it (2026-12-16 ruling, tester-dev leg), and the
// activity's post-turn gate re-executes the suite after the round's edits
// before delivery.
func (r *pipelineRun) runAgent(prompt string, stage string, role activities.SessionRole, session *string, selfTestCmd ...string) (activities.AgentRunResult, error) {
	// Direct operator guidance (`wings guide`, `run -a`) lands here: this
	// is the one dispatch every agent round routes through, so draining at
	// entry folds the message into the next round's prompt whatever kind
	// of round it is — implement, fix, test, rebuild, tiny step. Once per
	// call, never per retry attempt: a slot-busy requeue or fresh retry
	// re-runs the same prompt, not a new boundary. A round already in
	// progress finishes first — the signal buffers until this call.
	if g := r.drainDirect(); g != "" {
		r.logger.Info("Operator guidance received, folding into the round's prompt", "Stage", stage)
		prompt = g + "\n\n" + prompt
	}
	// One per-call fallback when a resumed round fails outright (e.g. the
	// session no longer exists under the jail's state dir): retry the
	// round fresh rather than failing the whole run over a lost
	// conversation.
	freshFallback := false
	// Latched once an api-exhausted round has been retried: from then on
	// every attempt of this phase runs fresh (AgentRunInput.FreshRetry —
	// pi only, other agents ignore it). The latch cannot be undone by a
	// later failure: a fresh attempt that dies before completing records
	// no session id back, so *session still names the dead conversation,
	// and un-latching would send the next retry straight back into it.
	freshRetry := false
	// Latched once an attempt of this round actually launched: from then on
	// the activity may license the recorded-session fallback
	// (AgentRunInput.RetryAttempt) — a killed attempt recorded a session
	// the retry should continue. The slot-busy requeue below is the one
	// retry path that never launches anything, so it alone leaves the
	// latch untouched; a first attempt that lands straight into a busy
	// slot must not inherit another phase's recorded conversation.
	retryAttempt := false
	// Latched once a round died to the jail's unanswerable-input abort
	// (ErrAgentInputDenied) and has been retried with the sandbox-scope
	// rider (activities.InputDeniedRider appended to the prompt): the
	// retry is once per round — a repeat is the agent refusing the
	// boundary, and the standing machinery below owns it.
	inputDeniedRetry := false
	// The tester round's own suite self-run command, empty unless the one
	// variadic arm carries it (runAgentSelfTest's contract — a misdirected
	// arm on another role is dropped, never leaked into a dev round's
	// prompt).
	selfTest := ""
	if len(selfTestCmd) > 0 && role == activities.RoleTest {
		selfTest = selfTestCmd[0]
	}
	for {
		var result activities.AgentRunResult
		err := workflow.ExecuteActivity(r.agentCtx, r.jailedActivity, activities.AgentRunInput{
			WorktreePath: r.worktree.WorktreePath,
			Prompt:       prompt,
			Agent:        r.input.Agent,
			SessionID:    *session,
			Role:         role,
			Folders:      r.input.Folders,
			Jail:         r.input.Jail,
			ExtraArgs:    r.input.ExtraArgs,
			FreshRetry:   freshRetry,
			RetryAttempt: retryAttempt,
			SelfTestCmd:  selfTest,
		}).Get(r.ctx, &result)
		if err == nil {
			r.consecutiveTimeouts = 0
			r.quotaHeartbeats = 0
			r.artifactRetries = 0
			r.consecutiveLiveBackoffs = 0
			r.touch()
			// Any agent round may have edited the worktree — this is the
			// terminal freshness gate's edit timestamp (suiteStale).
			r.lastEdit = workflow.Now(r.ctx)
			*session = result.SessionID
			if role == activities.RoleDev {
				r.devReply = result.Text
			}
			r.logger.Info("Agent run completed", "Stage", stage,
				"TextChars", len(result.Text), "ThinkingChars", len(result.Thinking))
			return result, nil
		}
		// The kill classification runs first: its marker is
		// wait-status-derived in the worker (ErrAgentKilled), while
		// the exhaustion and slot markers below match output text an
		// externally killed round may well have printed before it
		// died — a kill must not park the run in the quota heartbeat.
		killed := isAgentKilled(err)
		if !killed && isAgentDetached(err) {
			// A detached round parks (D1, detach-default): the worker
			// stopped while the round ran on under its worktree serve
			// daemon, and the ride went home without the terminal frame.
			// No retry, no failover — the daemon drives the conversation;
			// a second driver is the failure class the design exists to
			// prevent. The operator's `wings continue` resumes from the
			// preserved tree. Same precedence slot as the stuck park below.
			return activities.AgentRunResult{}, r.park(fmt.Sprintf("agent round detached to its serve daemon (stage %q): %v — the round was left running and unwatched", stage, err))
		}
		if !killed && isAgentStuck(err) {
			// A stuck-classified round parks, per the routing ruling — the
			// api-exhausted family's terminal (work preserved on the
			// aborted/ branch, operator restarts via `wings continue`)
			// reached in one step, because the round itself is never
			// re-run: a watchdog kill means the round went silent, and a
			// retry re-enters the same silence. No failover either. Same
			// precedence slot as the checks around it: under the kill,
			// over the output-text classifications and the fresh-start
			// fallback below.
			return activities.AgentRunResult{}, r.park(fmt.Sprintf("agent round stuck (stage %q): %v", stage, err))
		}
		if !killed && isAgentNoDelivery(err) {
			// Same precedence slot as the stuck park it mirrors: a
			// no-delivery kill is a terminal contract enforcement, not a
			// provider failure — the turns completed cleanly, so the
			// exhaustion rescue (failover, quota heartbeat) would only
			// re-run a round whose byte-identical regeneration is the
			// live-proven failure mode. The routing ruling parks, with one
			// exception: a caller that armed the salvage seat and whose
			// kill carries the stranded prose gets the raw sentinel
			// instead — the tiny planner seat consumes it (see
			// TinyWorkflow) rather than parking on its own deliverable.
			// A salvage-armed kill without a capture parks anyway:
			// salvaging "" would only move the park one call frame —
			// unless noDeliveryDefer hands that park to the caller (the
			// tiny plan artifact face: its one resume continuation runs
			// before anything terminal records).
			if r.noDeliverySalvage != nil {
				if text := activities.NoDeliveryCapturedText(err); text != "" {
					*r.noDeliverySalvage = text
					return activities.AgentRunResult{}, err
				}
				if r.noDeliveryDefer {
					// The artifact face's zero-capture kill: the caller
					// re-asks once for the delivery artifact before any
					// terminal record exists — parking here would spend
					// the run's park before that continuation runs.
					return activities.AgentRunResult{}, err
				}
			}
			return activities.AgentRunResult{}, r.park(noDeliveryParkReason(stage, err))
		}
		if !killed && isAgentInputDenied(err) && !inputDeniedRetry {
			// The jail cancelled the round's request for an input it
			// cannot answer — the recorded kill burned an 18-minute
			// review round on one stray Web Search call. Retry the round
			// once with the rider naming the sandbox's boundary; the
			// conversation resumes (no freshRetry, session untouched)
			// instead of restarting from zero. The attempt launched, so
			// the retry may license the recorded-session fallback like
			// any other looping path; a second input-denied death falls
			// through to the standing machinery below. Above the
			// exhaustion match on purpose: the rider retry, never the
			// quota heartbeat, answers this face.
			inputDeniedRetry = true
			retryAttempt = true
			prompt += activities.InputDeniedRider
			r.logger.Warn("Jail cancelled an unanswerable input request; retrying the round once with the sandbox-scope rider",
				"Stage", stage, "Error", err)
			continue
		}
		if !killed && isAgentAPIError(err) {
			if herr := r.apiBackoff(err, stage); herr != nil {
				return activities.AgentRunResult{}, herr
			}
			// The heartbeat retries the round after the quota pause; the
			// conversation it died in is the phase-stacked overload behind
			// the exhaustion (the live incident: a 27k-token prompt
			// re-read to 30k on a 32k window, clamping pi to one-token
			// replies). The retry starts fresh instead of resuming it.
			// The artifact backoff's re-run starts fresh for the same
			// reason — the turn it died in is the broken generation — and
			// the pool-live short retry inherits the flag unused (a
			// redirected request has no saturated conversation to drop).
			freshRetry = true
			retryAttempt = true
			continue
		}
		if !killed && isSlotWait(err) {
			// The round never launched — re-queue it unchanged, do not
			// count it against the timeout streak (whose continuation
			// prompt would fabricate partial work).
			r.logger.Warn("All jailed-agent slots busy; backing off before re-queuing the round",
				"Stage", stage, "Backoff", slotBackoffInterval)
			r.setStatus(StatusWaiting)
			if serr := workflow.Sleep(r.ctx, slotBackoffInterval); serr != nil {
				return activities.AgentRunResult{}, fmt.Errorf("slot backoff sleep (stage %q): %w", stage, serr)
			}
			r.setStatus(StatusRunning)
			continue
		}
		// Everything below either loops on an attempt that ran (the
		// timeout continuation, the fresh-session fallback) or is
		// terminal — the latch only matters on the looping paths, and a
		// round whose attempt actually launched has a recorded session a
		// continuation may resume.
		retryAttempt = true
		// A round the window preflight refused never launched, and the
		// refusal is static — the estimate is session-independent
		// (windowPreflight's own note), so the fresh-session fallback
		// below cannot shrink it and is not spent on it. Terminal on the
		// sentinel ALONE, deliberately narrower than the review loop's
		// isPromptOverflow: a provider-side overflow text on a resumed
		// agent round is exactly the case the fresh fallback rescues (a
		// fresh session drops the transcript projection from the wire
		// prompt), so that wider check must not move here.
		if !killed && strings.Contains(err.Error(), activities.ErrPromptOverWindow.Error()) {
			return activities.AgentRunResult{}, fmt.Errorf("agent prompt cannot fit the serving model's context window (stage %q); the prompt size is static, so no retry can succeed: %w", stage, err)
		}
		// An abruptly killed round is as recoverable as a timed-out
		// one — the worktree keeps whatever the agent finished before
		// it died (only wings's own timeout paths kill cleanly via
		// context; a signal means something external took the round,
		// e.g. an operator sweep or a host-level kill). It falls
		// through to the timeout handling below: continuation prompt,
		// counted against the same streak so a repeat killer still
		// fails the run.
		if !killed && !temporal.IsTimeoutError(err) {
			if *session != "" && !freshFallback {
				freshFallback = true
				r.logger.Warn("Resumed agent round failed; retrying the round with a fresh session",
					"Stage", stage, "Error", err)
				*session = ""
				continue
			}
			return activities.AgentRunResult{}, err
		}
		r.consecutiveTimeouts++
		cutoff := fmt.Sprintf(
			"the previous attempt was cut off by the round's %s timeout ceiling before it finished",
			r.agentRunTimeout)
		if killed {
			cutoff = "the previous attempt was cut off abruptly before it finished (the agent process was killed mid-round)"
		}
		r.logger.Warn("Agent round cut off; continuing from partial work",
			"Stage", stage, "ConsecutiveTimeouts", r.consecutiveTimeouts,
			"AgentRunTimeout", r.agentRunTimeout, "Killed", killed)
		if r.consecutiveTimeouts >= maxConsecutiveTimeouts {
			return activities.AgentRunResult{}, fmt.Errorf("agent run cut off %d rounds in a row (stage %q): %w",
				r.consecutiveTimeouts, stage, err)
		}
		followUp, ferr := template.Continue(prompt, cutoff, bugDir())
		if ferr != nil {
			return activities.AgentRunResult{}, fmt.Errorf("build timeout-continuation prompt (stage %q): %w", stage, ferr)
		}
		// The killed-round retry briefing (killedRetryBriefing): the retry
		// must not treat the worktree as the state its predecessor left
		// in its own context — the kill is external, the tree keeps the
		// partial edits.
		prompt = followUp + killedRetryBriefing
	}
}

// reviewOpts names one review round's inputs at the call site — review()'s
// former positional list, whose bare booleans compiled silently even when
// transposed into a wrong prompt. session stays a pointer: review stores
// the round's conversation id back through it, so the next round of the
// same review role resumes that conversation. skill carries the
// skill-review entry, if any: at most one is meaningful (the last wins,
// like every attachment); empty keeps the round an ordinary default
// review.
type reviewOpts struct {
	focus        string
	testLogs     string
	testsInScope bool
	reproInScope bool
	agentReply   string
	role         activities.SessionRole
	session      *string
	touchesJail  bool
	claimReview  bool
	// planReview marks the tiny flow's plan-review round: the focus
	// carries the task plus the plan under judgment, the diff is empty
	// by the phase order, and the reviewer prompt swaps the NO-DIFF
	// contract for the plan-verification one (ReviewInput.PlanReview).
	planReview bool
	// triage marks the test-phase entry classification (ReviewInput.
	// Triage): the triage prompt instead of the review prompt, RoleTriage,
	// and no standing-verdict swift path — a re-entry classification is
	// fresh by contract even when the tree happens to match the digest
	// the previous verdict was rendered on.
	triage bool
	// baseline is the preflight gate's suite face, threaded to the triage
	// prompt (ReviewInput.Baseline); empty elsewhere.
	baseline string
	skill    string
}

// renderScopeViolations renders the run's accumulated write-scope
// violation record as the block review() appends to every dispatched
// reviewer round's focus. It names the violated paths, the stage and role
// that wrote them, and states the fixed-or-not framing: the record is
// history and context for the reviewer's awareness — it instructs no
// verdict, and the violating edits may have since been reverted.
func (r *pipelineRun) renderScopeViolations() string {
	var b strings.Builder
	b.WriteString("Write-scope violations recorded during this run (historical context, not a verdict):")
	for _, e := range r.scopeViolations {
		b.WriteString("\n- " + e)
	}
	b.WriteString("\nThese edits crossed the round's phase write scope at the time; they may have since been reverted. Treat the record as background on the work under judgment.")
	return b.String()
}

// review asks the reviewer for a verdict on the worktree's current state,
// retrying the same round across timeouts — there is no partial work to
// continue, the verdict simply never arrived. opts.touchesJail marks the
// phase-1 implementation code review of a task whose text names .ai-jail —
// the only review whose agent can act on jail findings (test, docs, bugfix,
// and refactor rounds pass false: their agents are barred from touching
// .ai-jail, so an audit mandate there would be a demand no round can
// satisfy). opts.claimReview marks the test-only hand-off confirmation —
// the empty diff is by design and the review verifies the claim (see
// ReviewInput.ClaimReview); only the hand-off confirmation passes true.
func (r *pipelineRun) review(opts reviewOpts) (activities.ReviewResult, error) {
	focus, role, session := opts.focus, opts.role, opts.session
	// The standing verdict is keyed by reviewer, not role alone: a skill
	// entry and the default reviewer share the role, and only the verdict's
	// own author may carry or repeat it. The plan-review round is its own
	// reviewer here too (reviewerKey.plan) — its standing verdict and
	// empty-worktree digest never answer a sub-task review's round.
	key := reviewerKey{role: opts.role, skill: opts.skill, plan: opts.planReview}
	// Same lost-session fallback as the agent rounds: one fresh retry.
	freshFallback := false
	// Same api-error latch as the agent rounds (runAgent): once an
	// exhausted review has been retried, every further attempt runs fresh
	// (ReviewInput.FreshRetry — Claude and pi) — a fresh attempt that dies
	// records no session id back, so *opts.session still names the dead
	// conversation.
	freshRetry := false
	// One input-denied retry (the ErrAgentInputDenied reaction): the jail
	// cancelled a request the round cannot get answered; the retry rides
	// the sandbox-scope rider once (ReviewInput.InputDeniedRetry) while
	// the conversation resumes as usual, then the standing machinery owns
	// any repeat.
	inputDeniedRetry := false
	// The unchanged-diff swift review (probe once per round: no agent runs
	// between this loop's retries, so the diff cannot change mid-round).
	// When this reviewer's previous round ended changes-requested and the
	// worktree's collected diff is byte-identical since AND the
	// implementer's reply is the one that verdict already answered, a
	// full reviewer round can only repeat the standing verdict — the
	// standing trio is
	// keyed by reviewer (reviewerKey), so a verdict never answers a
	// sibling reviewer's round — the review step takes the cheap path
	// instead of the provider round: the previous verdict carries forward
	// with the unchanged-state re-prompt, and the identical-verdict cap
	// counts the carried repeat (it is the not-acting park this loop
	// terminates on; unchanged diffs never feed the verdictless strike
	// budget at all). A changed reply over the unchanged diff is the
	// implementer arguing back, not staying silent — it takes the full
	// round below, where the reviewer may accept the justification and
	// approve. Plan reviews are excluded outright: their rounds
	// iterate on the plan text, which never touches the worktree, so an
	// unchanged digest is the normal state between a draft plan and its
	// revision — carrying the draft's verdict over the revised plan would
	// skip the re-review the loop exists for.
	if r.swiftProbe && !opts.claimReview && !opts.planReview && !opts.triage && r.lastVerdictBody[key] != "" {
		// The probe carries the worktree's deliverable-base anchor when
		// the run's worktree recorded one — the same collection the
		// reviewer round runs — so a branch-diff round's digest names
		// the branch diff and the swift-carry can never fire over an
		// invisible change. The anchor rides as its own JSON-array
		// payload ([]string{anchor}): a variadic activity parameter
		// cannot be dispatched — the Temporal SDK worker's decoder packs
		// the variadic tail as one []string value and executeFunction
		// binds it with reflect.Call, which refuses a packed slice at
		// the variadic position (the same mechanism DiffDigestActivity's
		// slice parameter documents). Anchor-less runs dispatch the
		// single-payload [worktreePath] shape, byte-identical to every
		// recorded history.
		probeArgs := []any{r.worktree.WorktreePath}
		if r.worktree.BaseDeliverableAnchor != "" {
			probeArgs = append(probeArgs, []string{r.worktree.BaseDeliverableAnchor})
		}
		var digest string
		if err := workflow.ExecuteActivity(r.reviewCtx, activities.DiffDigestActivity, probeArgs...).Get(r.ctx, &digest); err != nil {
			// Best-effort probe: the shortcut's evidence check fails open.
			// A failed capture logs and leaves the digest empty — absent
			// evidence is never read as disapproval — and the round falls
			// through to the full reviewer round below, the same posture
			// runSuite's post-suite capture holds. The probe is an
			// optimization, so its worst case is one bounded provider
			// round, never a fatal error on the approved path. Replay-safe
			// without a marker: a probe failure was terminal under the old
			// code (the fatal return made the workflow
			// WORKFLOW_EXECUTION_FAILED, an end state no replay continues),
			// so no recorded history re-enters this branch past a failure.
			r.logger.Warn("Swift review probe failed; taking the full reviewer round",
				"Focus", focus, "Role", role, "Error", err)
		}
		if digest != "" && digest == r.lastVerdictDigest[key] && opts.agentReply == r.lastVerdictReply[key] {
			body := r.lastVerdictBody[key]
			r.identicalVerdicts[key]++
			// A carried verdict is that reviewer's standing changes-requested
			// re-delivered — it never sets Approved, so it is a non-approval
			// to the watchdog: reset the identical-diff approval streak here
			// too, since this return path bypasses the main loop's reset.
			if r.approvalLoopFix {
				r.identicalApprovals[key] = 0
			}
			r.logger.Info("Swift review: worktree unchanged since this reviewer's standing verdict; carrying it forward",
				"Focus", focus, "Role", role, "Skill", key.skill, "CarriedRepeats", r.identicalVerdicts[key], "Of", maxIdenticalVerdicts)
			result := activities.ReviewResult{
				Comments:  body + unchangedDiffNote,
				Rebuild:   r.lastVerdictRebuild[key],
				SessionID: *session,
			}
			// A carried verdict is that reviewer's standing changes-requested
			// re-delivered (never Approved) — it counts as the round's final
			// verdict for the preserve label's truthfulness too.
			r.worktreeInput.VerdictApproved = result.Approved
			if r.identicalVerdicts[key] >= maxIdenticalVerdicts {
				return result, r.park(fmt.Sprintf("%d consecutive identical review verdicts (focus %q, role %s) — the implementing agent is not acting on the review comments, so the review loop cannot converge; a maintainer must arbitrate",
					r.identicalVerdicts[key], focus, role))
			}
			return result, nil
		}
	}
	// The run's write-scope violation record (scopeViolations) rides
	// every dispatched reviewer round (maintainer ruling, 2026-12-31):
	// a round that crossed its phase write scope is a fact about the
	// work under judgment even after a revert, so the reviewer sees the
	// record as historical context in its focus. One append here — the
	// shared seam every reviewer seat dispatches through (code, test,
	// skill, triage) — rendered from workflow-local state, so replay
	// re-derives it; the unchanged-diff swift carry above dispatches no
	// reviewer round, so it carries no record.
	if len(r.scopeViolations) > 0 {
		opts.focus += "\n\n" + r.renderScopeViolations()
	}
	for {
		var result activities.ReviewResult
		err := workflow.ExecuteActivity(r.reviewCtx, activities.RunJailedReviewerActivity, activities.ReviewInput{
			WorktreePath: r.worktree.WorktreePath,
			Focus:        opts.focus,
			TestLogs:     opts.testLogs,
			TestsInScope: opts.testsInScope,
			ReproInScope: opts.reproInScope,
			AgentReply:   opts.agentReply,
			// Explicitly threaded from the workflow's submit-time
			// derivation — never the diff (template.TaskTouchesJail
			// documents why), never re-derived here.
			TaskTouchesJail: opts.touchesJail,
			Agent:           r.input.Agent,
			SessionID:       *opts.session,
			Role:            opts.role,
			// Fresh-review mode (tiny): the activity starts a brand-new
			// reviewer conversation every round — no session id is ever
			// stored back and no recorded-session fallback fires — while
			// the role itself still selects the configured reviewer
			// endpoint and keeps the pi edit guardrail excluded.
			FreshReview: r.freshReviews,
			ClaimReview: opts.claimReview,
			// The tiny flow's plan-review round: the plan-verification
			// framing (ReviewInput.PlanReview).
			PlanReview: opts.planReview,
			// The test-phase entry classification: the triage framing
			// (ReviewInput.Triage), with the preflight gate's suite face
			// riding as its baseline evidence.
			Triage:   opts.triage,
			Baseline: opts.baseline,
			// Tiny's per-sub-task acceptance criteria; nil elsewhere.
			AcceptanceCriteria: r.reviewCriteria,
			// The skill-review round's entry, if any; empty elsewhere.
			SkillEntry: opts.skill,
			// The reviewer's scoped suite self-run: armed by the run's
			// submit-resolved policy flag and the test phase's suite
			// resolution (selfTestArm), carrying the gate-resolved
			// command as the composition the self-run prefers. Nil on
			// every other seat — the section drops from their prompts
			// entirely.
			SelfTest:    r.selfTestCmd(opts),
			SelfTestCmd: r.selfTestCmdVal,
			// The empty-diff detector's base — the worktree's starting
			// sha, advanced by the tiny flow's sanctioned acceptance
			// commits so those commits never read as blind
			// (ReviewInput.BaseHead); empty when unrecorded.
			BaseHead: r.reviewBaseHead,
			// The deliverable-base anchor — the review collection's
			// branch-diff fallback (ReviewInput.BaseDeliverableAnchor);
			// empty when unrecorded, which disables the fallback.
			BaseDeliverableAnchor: r.worktree.BaseDeliverableAnchor,
			// The per-project ai-jail customization: reviewer rounds receive
			// the grants but stage no package relay (relay scope is dev +
			// test-dev only).
			Jail: r.input.Jail,
			// Api-error fresh start, latched by the exhaustion branch below.
			FreshRetry: freshRetry,
			// The input-denied retry's rider (ErrAgentInputDenied
			// reaction), latched once by the branch below.
			InputDeniedRetry: inputDeniedRetry,
		}).Get(r.ctx, &result)
		if err == nil {
			r.reviewTimeouts = 0
			r.quotaHeartbeats = 0
			r.artifactRetries = 0
			r.touch()
			// The run's final review-verdict state rides the worktree input:
			// the failure-path cleanup preserves the worktree under a commit
			// message that tells the truth about this verdict
			// (WorktreeInput.VerdictApproved — "closed without approval"
			// only for a real non-approval). Derived from recorded activity
			// results, so replays re-derive the same value.
			r.worktreeInput.VerdictApproved = result.Approved
			// A reviewer round may have edited the worktree — this is the
			// terminal freshness gate's edit timestamp (suiteStale). Plan
			// reviews are excluded: their rounds iterate on the plan text,
			// which never touches the worktree, so an unchanged tree is
			// their normal state.
			//
			// Approvals are not unconditional (suiteFreshnessApprovalLoopFix
			// ChangeID): an approval whose collected digest matches the
			// post-suite baseline touched nothing the suite validated, so
			// stamping would make suiteStale true against the very suite
			// that just passed — the approve→stamp→stale→re-enter loop that
			// wedged runs forever. The stamp fires on approval only with
			// digest evidence of a real edit: both digests collected
			// (empty on either side is no evidence — a failed collector
			// must not re-create the loop through a guaranteed-stale
			// stamp) and different. Non-approved non-plan rounds stamp
			// unconditionally as before; pre-marker executions stamp
			// unconditionally on every non-plan round, byte-identical to
			// their recorded branch.
			if !opts.planReview && reviewerStampEnabled(r.ctx) {
				if !result.Approved || !r.approvalLoopFix {
					r.lastEdit = workflow.Now(r.ctx)
				} else if result.DiffDigest != "" && r.lastSuiteDigest != "" && result.DiffDigest != r.lastSuiteDigest {
					r.lastEdit = workflow.Now(r.ctx)
				}
			}
			// The previous round's digest is read before this round's
			// overwrites it: the verdictless strike accounting below
			// compares the current round's digest against the previous
			// round's, never against itself. lastReviewDigest stays the
			// "changed since the previous review round" baseline; the
			// verdict-round digest is narrowed in where the standing body
			// is stored.
			prevDigest := r.lastReviewDigest[role]
			r.lastReviewDigest[role] = result.DiffDigest
			if !r.freshReviews {
				*session = result.SessionID
			}
			// The approval watchdog (suiteFreshnessApprovalLoopFix
			// ChangeID): "progress by definition" is exactly the assumption
			// an approving reviewer weaponized to wedge the freshness loop —
			// green, green, approve, re-enter, forever — and the approval
			// branch resets every other streak, so this is the one count no
			// existing counter can carry. Consecutive approvals over a
			// byte-identical diff, per reviewer key like identicalVerdicts:
			// a changed digest or any non-approval resets the streak (this
			// block precedes the approval branch, so NoVerdict and
			// changes-requested rounds both reset it), and empty digests are
			// no evidence — the swift probe's discipline — so they never
			// accumulate. Swift-carried rounds return Approved=false and
			// reset like any non-approval: a carried verdict is the same
			// changes-requested re-delivered, never an approval.
			if r.approvalLoopFix {
				switch {
				case !result.Approved:
					r.identicalApprovals[key] = 0
				case result.DiffDigest != "" && r.identicalApprovalDigest[key] == result.DiffDigest:
					r.identicalApprovals[key]++
				default:
					r.identicalApprovalDigest[key] = result.DiffDigest
					r.identicalApprovals[key] = 1
				}
			}
			// Approval is decided before the verdictless strike accounting:
			// parseReviewVerdict never pairs Approved with NoVerdict, but the
			// marker-less repair's promoted rounds do (Approved set over a
			// NoVerdict result), and they must end the loop exactly as a
			// parsed approval would — strike streak and identical-verdict
			// counters reset, no strike counting toward the park that would
			// discard the promotion.
			if result.Approved {
				// The role's loop ends on approval — progress by definition.
				r.verdictlessReviews = 0
				r.lastVerdictBody[key], r.identicalVerdicts[key] = "", 0
				r.lastVerdictReply[key] = ""
				if r.approvalLoopFix && r.identicalApprovals[key] >= maxIdenticalApprovals {
					r.logger.Warn("Approval watchdog tripped: identical-diff approval streak without finalize",
						"Focus", focus, "Role", role, "Skill", key.skill, "ConsecutiveApprovals", r.identicalApprovals[key],
						"Of", maxIdenticalApprovals)
					return result, r.park(fmt.Sprintf("run converged but cannot terminate: %d consecutive approvals over a byte-identical diff with no finalize — a maintainer must arbitrate",
						r.identicalApprovals[key]))
				}
				return result, nil
			}
			if result.NoVerdict {
				// Strike reform (2026-10-14 maintainer decisions): a
				// verdictless round counts a strike only when it is the
				// reviewer infrastructure failing — a confident
				// classification of the marker-less output is a real
				// review with a missed marker, and an unchanged diff means
				// nothing the reviewer could newly rule on. Neither counts;
				// the round continues as changes-requested either way, the
				// classified verdict (verdictNote, at the fix round) or
				// the unchanged-state re-prompt riding the comments to the
				// dev.
				confident := result.LikelyConfidence >= confidentVerdictlessSkip
				unchanged := prevDigest != "" && result.DiffDigest == prevDigest
				if confident || unchanged {
					if confident {
						r.logger.Info("Verdictless round skipped the strike budget: the repair layer classified it confidently",
							"Focus", focus, "LikelyVerdict", result.LikelyVerdict, "Confidence", result.LikelyConfidence)
					} else {
						r.logger.Info("Verdictless round skipped the strike budget: the worktree is unchanged since the previous review round",
							"Focus", focus)
						result.Comments += unchangedDiffNote
					}
					return result, nil
				}
				r.verdictlessReviews++
				// The reviewer's last non-empty line is what a fold and a
				// formatting miss share as their only trace here; without
				// it the workflow log cannot distinguish the two (full
				// output is only in the task log). Recorded untruncated.
				lastLine := ""
				for _, raw := range strings.Split(result.Comments, "\n") {
					if line := strings.TrimSpace(raw); line != "" {
						lastLine = line
					}
				}
				r.logger.Warn("Reviewer round ended without a verdict marker",
					"Focus", focus, "ConsecutiveVerdictless", r.verdictlessReviews,
					"Of", maxVerdictlessReviews, "LastLine", lastLine)
				if r.verdictlessReviews >= maxVerdictlessReviews {
					return result, r.park(fmt.Sprintf("reviewer exited without any verdict %d rounds in a row (focus %q; last line: %q) — either the reviewer's provider channel is folding before a verdict line (e.g. pi at its request timeout) or the review never emitted the exact marker line, and neither hypothesis is resolvable by the implementing agent%s",
						r.verdictlessReviews, focus, lastLine, verdictNote(result)))
				}
				return result, nil
			}
			r.verdictlessReviews = 0
			// The identical-verdict streak, per role: a repeat of the last
			// real verdict's comments body from the same reviewer means the
			// implementer did not move that review an inch
			// (maxIdenticalVerdicts); any different verdict restarts the
			// count.
			if body := normalizedVerdictBody(result.Comments); body == r.lastVerdictBody[key] {
				r.identicalVerdicts[key]++
			} else {
				r.lastVerdictBody[key] = body
				r.lastVerdictDigest[key] = result.DiffDigest
				r.lastVerdictRebuild[key] = result.Rebuild
				r.lastVerdictReply[key] = opts.agentReply
				r.identicalVerdicts[key] = 1
			}
			if r.identicalVerdicts[key] >= maxIdenticalVerdicts {
				return result, r.park(fmt.Sprintf("%d consecutive identical review verdicts (focus %q, role %s) — the implementing agent is not acting on the review comments, so the review loop cannot converge; a maintainer must arbitrate",
					r.identicalVerdicts[key], focus, role))
			}
			return result, nil
		}
		// Same kill-first precedence as the agent rounds: a killed
		// reviewer must not park in the quota heartbeat over output
		// text it printed before dying.
		killed := isAgentKilled(err)
		if !killed && isUncollectableDiff(err) {
			// The collection activity proved nothing is collectable for
			// this review: the worktree diff against HEAD and the
			// whole-branch diff against the recorded deliverable base are
			// both empty while the round's inputs describe work. The
			// failure is static — the same probe re-errors identically —
			// so park on the existing path (reason carries the branch,
			// the anchor, and the steps tried) instead of retrying or
			// spending a reviewer round on nothing.
			return result, r.park(fmt.Sprintf("review diff collection failed (focus %q): %v", focus, err))
		}
		if !killed && isAgentDetached(err) {
			// Same detach-default park as the agent rounds: a reviewer
			// round riding under its serve daemon when the worker stopped
			// was left running and unwatched — park, never re-run.
			return result, r.park(fmt.Sprintf("reviewer round detached to its serve daemon (focus %q): %v — the round was left running and unwatched", focus, err))
		}
		if !killed && isAgentStuck(err) {
			// Same park as the agent rounds: a stuck reviewer round is
			// preserved for the operator — never re-run, never failed
			// over, never parked in the quota heartbeat.
			return result, r.park(fmt.Sprintf("reviewer round stuck (focus %q): %v", focus, err))
		}
		if !killed && isAgentNoDelivery(err) {
			// Split the two no-delivery kill faces on what the activity's
			// salvage captured: a kill whose envelope carries stranded
			// prose (NoDeliveryCapturedText != "") parks now and is never
			// re-run — on this path there is no salvage seat, so the
			// envelope is inert and the round parks exactly as the
			// unarmed path would have (fail-open, TINY.md §37). A bare
			// kill (captured text == "") counts a verdictless strike and
			// re-dispatches the reviewer, parking at
			// maxVerdictlessReviews like any other marker-less round —
			// the strike path TestFeatureDevWorkflowNoDeliveryStrikePark
			// pins, so it must not regress.
			if text := activities.NoDeliveryCapturedText(err); text != "" {
				return result, r.park(fmt.Sprintf("reviewer round killed on a no-delivery watchdog (focus %q): %v", focus, err))
			}
			r.verdictlessReviews++
			r.logger.Warn("Reviewer round killed on a no-delivery watchdog; counting a verdictless strike",
				"Focus", focus, "ConsecutiveVerdictless", r.verdictlessReviews, "Of", maxVerdictlessReviews)
			if r.verdictlessReviews >= maxVerdictlessReviews {
				return result, r.park(fmt.Sprintf("reviewer round killed on a no-delivery watchdog %d rounds in a row (focus %q): %v", r.verdictlessReviews, focus, err))
			}
			// The strike budget still has room: retry the review round.
			continue
		}
		if !killed && isAgentInputDenied(err) && !inputDeniedRetry {
			// The jail cancelled the reviewer's request for an input it
			// cannot answer — the recorded kill took an 18-minute review
			// with it. Retry the round once with the sandbox-scope rider
			// (ReviewInput.InputDeniedRetry; the activity appends
			// activities.InputDeniedRider to the staged prompt after the
			// framing): the conversation resumes through the untouched
			// session machinery, and a second input-denied death falls
			// through to the standing machinery below. Above the prompt-
			// overflow and exhaustion matches on purpose: the rider
			// retry, never the heartbeat, answers this face.
			inputDeniedRetry = true
			r.logger.Warn("Jail cancelled an unanswerable input request; retrying the review once with the sandbox-scope rider",
				"Focus", focus, "Error", err)
			continue
		}
		if !killed && isPromptOverflow(err) {
			// A prompt that cannot fit the serving model's context is a
			// static failure: the same prompt is re-sent by every retry,
			// so neither the fresh-session fallback below nor the quota
			// heartbeat can succeed — return instead of burning them.
			return result, fmt.Errorf("reviewer prompt cannot fit the serving model's context window (focus %q); the prompt size is static, so no retry can succeed: %w", focus, err)
		}
		if !killed && isAgentAPIError(err) {
			if herr := r.apiBackoff(err, "review"); herr != nil {
				return result, herr
			}
			// The retried review runs fresh for pi (the conversation it
			// died in is the one the exhaustion saturated); other agents
			// ignore the flag and keep resuming.
			freshRetry = true
			continue
		}
		if !killed && isSlotWait(err) {
			// Same re-queue as the agent rounds: the reviewer never
			// launched, so the focus is retried as-is.
			r.logger.Warn("All jailed-agent slots busy; backing off before re-queuing the review",
				"Focus", focus, "Backoff", slotBackoffInterval)
			r.setStatus(StatusWaiting)
			if serr := workflow.Sleep(r.ctx, slotBackoffInterval); serr != nil {
				return result, fmt.Errorf("slot backoff sleep (review %q): %w", focus, serr)
			}
			r.setStatus(StatusRunning)
			continue
		}
		if !killed && !temporal.IsTimeoutError(err) {
			if *session != "" && !freshFallback {
				freshFallback = true
				r.logger.Warn("Resumed reviewer round failed; retrying the review with a fresh session",
					"Focus", focus, "Error", err)
				*session = ""
				continue
			}
			return result, err
		}
		r.reviewTimeouts++
		r.logger.Warn("Reviewer round cut off (timeout or kill); retrying",
			"Focus", focus, "ConsecutiveTimeouts", r.reviewTimeouts)
		if r.reviewTimeouts >= maxConsecutiveTimeouts {
			return result, fmt.Errorf("reviewer timed out %d rounds in a row (focus %q): %w",
				r.reviewTimeouts, focus, err)
		}
	}
}

// judgeArbitrate resolves a code-review/test-review disagreement with one
// short-lived judge round (maintainer ruling, 2026-12-31): the test
// reviewer keeps issuing REBUILD verdicts against a tree the code reviewer
// just approved — the two seats are fighting over the same code, and
// neither may overrule the other. A fresh RoleJudge reviewer reads the
// dissenting finding, the green suite evidence, and the worktree itself,
// and rules once, binding: APPROVED ends the conflict in the standing
// state's favor; CHANGES_REQUESTED hands one dev fix round its finding;
// NEEDS_MAINTAINER parks. The judge is fresh by contract — no session is
// resumed from either reviewer, and the swift-carry path cannot answer a
// first-round seat. Runs at most once per run (judgeRan latched before the
// dispatch so replay re-derives the same arbitration from its recorded
// result); after it has ruled, recurring conflicts ride the standing
// rebuild cap to the maintainer park. testLogs carries the green suite's
// output when the caller has it in hand — the same evidence a code review
// round receives (codePhaseSuiteLogs); empty degrades to read-only
// judgment, never a failed round.
func (r *pipelineRun) judgeArbitrate(testFinding, testLogs string) (activities.ReviewResult, error) {
	r.judgeRan = true
	focus := fmt.Sprintf("judge arbitration: the code reviewer and the test reviewer disagree over the implementation. The test reviewer requested a rebuild with the finding quoted below, after the code reviewer approved this same tree (the suite is green). Read the finding against the actual code and rule on the conflict: APPROVED when the finding is a misclassification and the approved state stands; CHANGES_REQUESTED when the finding is a genuine implementation defect, naming exactly what the fix round must change; NEEDS_MAINTAINER only when the conflict cannot be resolved by editing files in this worktree alone. The task under judgment:\n\n%s", r.input.Prompt)
	reply := fmt.Sprintf("The test reviewer's rebuild finding — the dissent under arbitration:\n\n%s", testFinding)
	return r.review(reviewOpts{
		focus:      focus,
		agentReply: reply,
		testLogs:   testLogs,
		role:       activities.RoleJudge,
		session:    &r.judgeSession,
	})
}

// normalizedVerdictBody collapses whitespace in a review's comments body so
// two verdicts differing only in line wrapping count as identical (the
// identical-verdict park cap compares bodies, not bytes). Workflow-code
// string work is deterministic, so this is replay-safe.
func normalizedVerdictBody(comments string) string {
	return strings.Join(strings.Fields(comments), " ")
}

// verdictNote renders a review's decision-model repair annotation as a
// labeled postscript for the consumers that relay review feedback onward —
// fix prompts and park records. Three render states: a classified round
// names the most-likely verdict with its confidence; a marker-less round
// the repair layer never classified names why — "off" (the layer was not
// armed in this worker: the env is exported at boot only, so a config edit
// waits for a restart) or "failed" (armed, but the classify produced no
// classification: unreachable, timed out, malformed, or budget-starved).
// Empty otherwise — a parseable-marker round, or a RepairState the field's
// contract never sets. The annotation travels typed on ReviewResult exactly
// so this rendering stays a wings-owned note the reviewer cannot plant
// in its own output — the block is appended after the comments, never
// merged into them.
// Workflow-code string work is deterministic, so this is replay-safe.
func verdictNote(v activities.ReviewResult) string {
	if v.LikelyVerdict != "" {
		return fmt.Sprintf("\n\n---\nWings verdict note: this round's review ended without a parseable verdict marker; the decision-model repair pass classified it as most likely %s (confidence %.2f).",
			v.LikelyVerdict, v.LikelyConfidence)
	}
	switch v.RepairState {
	case "off":
		return "\n\n---\nWings verdict note: this round's review ended without a parseable verdict marker, and the decision-model repair layer was not armed in this worker — no classifier ran for this round. The verdict_repair config reaches the worker's environment only at its boot: check the boot log's verdict-repair armed-state line, and restart the worker to pick up a config edit."
	case "failed":
		return "\n\n---\nWings verdict note: this round's review ended without a parseable verdict marker; the decision-model repair layer was armed but produced no classification (endpoint unreachable, timed out, malformed answer, or the round's remaining budget left no room for the call)."
	}
	return ""
}

// selfTestCmd returns the ReviewInput.SelfTest value for a review round:
// armed only when the run's submit-resolved policy flag says so (nil
// PipelineInput.ReviewerSelfTest — a pre-field input — keeps the self-run
// off), only on a test-suite review seat, and only once the flow's suite
// resolution completed (selfTestArm — an unresolved run arms nothing, so
// the self-run never fabricates a skip face out of a not-yet-resolved
// suite). The returned marker carries no faces of its own — the activity's
// runSelfTest derives them — it only arms the round's own suite execution
// with the composition r.selfTestCmdVal names (empty → the resolver found
// no suite: the self-run decides between the native tooling and the skip
// faces).
func (r *pipelineRun) selfTestCmd(opts reviewOpts) *activities.SelfTestResult {
	if !r.reviewerSelfTest || !r.selfTestArmed || opts.role != activities.RoleTestReview {
		return nil
	}
	return &activities.SelfTestResult{}
}

// selfTestArm records the arm state a test phase's self-runs read: armed
// once a suite resolution completed, carrying the resolved composition as
// the command the self-run prefers. Discovery is the only gate here — the
// ReviewerSelfTest policy scopes the reviewer leg (selfTestCmd) alone and
// never gates the tester leg (Q1's stamp: the tester round sees its own
// suite face wherever a resolution completed). Flows that never call it
// (no suite phase) leave it zero: the self-run arms nowhere. resolved
// gates the arm — an unresolved resolution arms nothing (the self-run
// never fabricates a skip face out of a failed discovery); both callers
// arm exactly when resolveTestCommand completed with a composition in
// hand (pipeline.go suiteRound, testonly.go's resolution).
func (r *pipelineRun) selfTestArm(resolved bool, command string) {
	if !resolved {
		return
	}
	r.selfTestArmed = true
	r.selfTestCmdVal = command
}

// runAgentSelfTest is runAgent's variadic arm value for a tester round:
// the resolved suite command once a suite resolution completed — the
// discovery gate alone, no policy gate (Q1's stamp); empty otherwise
// (never arms — the zero-variadic face stays byte-identical to the
// pre-field behavior).
func (r *pipelineRun) runAgentSelfTest() string {
	if !r.selfTestArmed {
		return ""
	}
	return r.selfTestCmdVal
}

// resolveTestCommand resolves the worktree's test-suite entrypoint,
// absorbing slot waits and quota exhaustion the same way agent rounds do.
// The first resolution of an execution is the run's suite command: it is
// remembered in suiteCommand and every later suite execution — mid-run
// fix/test rounds, review-triggered suites, the terminal freshness
// force-run — reuses it instead of re-dispatching discovery, so a mid-run
// edit to the Makefile or the .wings.yaml tests: declaration cannot
// retarget the suite the run is judged by. The memoization is
// marker-gated (suiteCommandMemoChangeID, memoized as suiteMemo): a
// pre-marker replay recorded a re-resolution per suite surface, so its
// early-return stays off and replay keeps issuing the dispatches that
// history holds. Anything else — including a discovery timeout — is not
// suite output a reviewer can act on, so the error fails the run instead
// of feeding the fix loop a synthetic red round.
func (r *pipelineRun) resolveTestCommand() (string, error) {
	if r.suiteMemo && r.suiteCommand != "" {
		// One suite command per run: this execution already resolved it,
		// and that command is the one every later suite execution — the
		// terminal freshness force-run included — is judged by.
		return r.suiteCommand, nil
	}
	for {
		var command string
		err := workflow.ExecuteActivity(r.discoverCtx, activities.ResolveTestCommandActivity,
			activities.ResolveTestCommandInput{
				WorktreePath: r.worktree.WorktreePath,
				Agent:        r.input.Agent,
				TestCmd:      r.input.TestCmd,
			}).Get(r.ctx, &command)
		if err == nil {
			// A discovery round is an agent round (same slot semaphore, same
			// quota absorption), so its completion refreshes activity like
			// any other.
			r.touch()
			// Frozen for the run's whole life: every later suite execution
			// reuses this command (see above).
			r.suiteCommand = command
			return command, nil
		}
		if isSlotWait(err) {
			// Test-command discovery queues on the same semaphore as
			// every other jailed round and can give up on it too.
			r.logger.Warn("All jailed-agent slots busy; backing off before re-queuing test-command discovery",
				"Backoff", slotBackoffInterval)
			r.setStatus(StatusWaiting)
			if serr := workflow.Sleep(r.ctx, slotBackoffInterval); serr != nil {
				return "", fmt.Errorf("resolve test command: %w", serr)
			}
			r.setStatus(StatusRunning)
			continue
		}
		if isAgentStuck(err) {
			// Test-command discovery runs a jailed agent round, so the
			// stuck park covers it too.
			return "", fmt.Errorf("resolve test command: %w", r.park(fmt.Sprintf("test-command discovery round stuck: %v", err)))
		}
		if isAgentNoDelivery(err) {
			// Same park for the deliver contract's kill: discovery rounds
			// carry no salvage seat, so the kill parks like a stuck one.
			return "", fmt.Errorf("resolve test command: %w", r.park(fmt.Sprintf("test-command discovery round killed on a no-delivery watchdog: %v", err)))
		}
		if isAgentAPIError(err) {
			// Test-command discovery runs a jailed agent round, so it
			// can hit the provider cap too — and the rest of the
			// taxonomy: the dispatch answers per kind.
			if herr := r.apiBackoff(err, "tests"); herr != nil {
				return "", fmt.Errorf("resolve test command: %w", herr)
			}
			continue
		}
		return "", fmt.Errorf("resolve test command: %w", err)
	}
}

// runSuite executes the suite command on the test queue. A timed-out suite
// is a failing round, not a dead run: the fix loop already digests red
// logs, so it hands back a synthetic one describing the timeout.
func (r *pipelineRun) runSuite(command string) (activities.TestResult, error) {
	var result activities.TestResult
	err := workflow.ExecuteActivity(r.testExecCtx, activities.RunTestSuiteActivity,
		activities.TestRunInput{
			WorktreePath: r.worktree.WorktreePath,
			Command:      command,
			Cover:        r.cover,
			OutputDir:    r.input.TestOutputDir,
		}).Get(r.ctx, &result)
	if err == nil {
		// A suite round that ran to completion resets the quota streak
		// like any other completed round — even a red one, since the
		// provider was reachable for it.
		r.quotaHeartbeats = 0
		r.artifactRetries = 0
		r.touch()
		// The terminal freshness gate's suite timestamp (suiteStale): an
		// execution happened and produced a verdict, red or green.
		r.lastSuite = workflow.Now(r.ctx)
		// The digest baseline (suiteFreshnessApprovalLoopFixChangeID):
		// what the tree looked like the moment the suite passed, so a
		// later approval can be compared against it. Same collection and
		// dispatch the swift probe uses — the activity is registered on
		// the workflow queue, not the suite queue, and the anchor rides
		// its slice payload so a branch-diff worktree digests the same
		// diff its reviewer collects (a variadic activity parameter
		// cannot be dispatched — see the swift probe's note). Best-effort:
		// a failed capture
		// leaves the baseline empty, and the approval stamp treats empty
		// as no evidence (no stamp on approval) — the failure suppresses
		// the stamp rather than guaranteeing the stale stamp that
		// re-created the loop.
		if r.approvalLoopFix {
			digestArgs := []any{r.worktree.WorktreePath}
			if r.worktree.BaseDeliverableAnchor != "" {
				digestArgs = append(digestArgs, []string{r.worktree.BaseDeliverableAnchor})
			}
			var digest string
			if err := workflow.ExecuteActivity(r.reviewCtx, activities.DiffDigestActivity, digestArgs...).Get(r.ctx, &digest); err != nil {
				r.lastSuiteDigest = ""
				r.logger.Warn("Could not capture the post-suite diff digest; approval stamps will not clear the freshness gate without digest evidence",
					"Error", err)
			} else {
				r.lastSuiteDigest = digest
			}
		}
		// The dump relay: wherever Logs already travels — every fix
		// prompt and reviewer round — a successful dump adds one line
		// naming the file (worktree-relative, so a jailed agent can open
		// it), even under the transport limit. Empty DumpPath (the
		// best-effort write failed) adds nothing.
		if result.DumpPath != "" {
			result.Logs += "\nfull suite output: " + result.DumpPath + "\n"
		}
		return result, nil
	}
	if !temporal.IsTimeoutError(err) {
		return activities.TestResult{}, fmt.Errorf("run tests: %w", err)
	}
	// The suite executed even here — it burned its whole window — so the
	// terminal freshness gate's suite timestamp (suiteStale) lands on the
	// timeout path too: a verdict-less round is not a stale one, and
	// re-running it at a terminal transition would wait out a second full
	// ceiling back-to-back.
	r.lastSuite = workflow.Now(r.ctx)
	r.logger.Warn("Native test suite hit the timeout ceiling; treating as a failing round",
		"TestsTimeout", r.testTimeout)
	return activities.TestResult{
		Passed:   false,
		TimedOut: true,
		Logs:     fmt.Sprintf("NATIVE TEST SUITE TIMED OUT: the suite did not finish within %s. Cut runtime (parallelism, caching, narrower scope) or raise config tests_timeout.", r.testTimeout),
	}, nil
}

// reproGate runs the bug-fix flow's repro-first gate: the diff's new or
// changed test files must fail on the run's base tree — a test that passes
// there does not capture the bug.
func (r *pipelineRun) reproGate(command string) (activities.ReproResult, error) {
	var res activities.ReproResult
	if err := workflow.ExecuteActivity(r.testExecCtx, activities.ReproFirstGateActivity,
		activities.ReproGateInput{
			RepoPath:     r.input.RepoPath,
			WorktreePath: r.worktree.WorktreePath,
			Command:      command,
		}).Get(r.ctx, &res); err != nil {
		return activities.ReproResult{}, fmt.Errorf("repro-first gate: %w", err)
	}
	return res, nil
}

// checkWriteScope runs the flow's structural write-scope gate: a diff that
// leaves the flow's allowed paths or touches its frozen paths parks the run
// for the maintainer, with the offending paths in the message. Flows
// without a policy (feature-dev, bug-fix) skip the activity entirely.
func (r *pipelineRun) checkWriteScope() error {
	return r.checkWriteScopeIn(r.input.AllowedPaths, r.input.FrozenPaths,
		"write-scope violation — the diff leaves this flow's write scope, and stripping files silently is not an option")
}

// checkWriteScopeIn is checkWriteScope against an explicit policy: the
// activity executes, and a violating diff parks the run with parkReason and
// the offending paths named. The flow-level form passes the flow's own
// policy; the tiny flow's per-sub-task gate builds its allowed set from the
// sub-task's declared targets (plus the accepted union) and parks with its
// own reason.
func (r *pipelineRun) checkWriteScopeIn(allowed, frozen []string, parkReason string) error {
	if len(allowed) == 0 && len(frozen) == 0 {
		return nil
	}
	var res activities.ScopeResult
	if err := workflow.ExecuteActivity(r.ctx, activities.VerifyWriteScopeActivity, activities.ScopeCheckInput{
		WorktreePath: r.worktree.WorktreePath,
		Allowed:      allowed,
		Frozen:       frozen,
	}).Get(r.ctx, &res); err != nil {
		return fmt.Errorf("write-scope check: %w", err)
	}
	if len(res.Violations) > 0 {
		return r.park(parkReason + ":\n" +
			strings.Join(res.Violations, "\n"))
	}
	return nil
}

// finalize commits the approved work and renames the run's branch to its
// preserved prefix, returning the preserved branch name. On a real
// landing (the preserved branch differs from the in-flight one) and the
// evidence version gate, the preserved branch is re-attached to the
// labyrinth task together with its tip commit hash — merge evidence that
// survives the in-flight binding being overwritten and cleanup sweeping
// the in-flight name. A clean-tree finalize has no deliverable commit
// and the in-flight name is about to be swept, so it stamps nothing
// here: attaching it would plant the next dangling binding. Fail-open
// throughout (the stamps' contract): a tip the repo cannot resolve or a
// rejected write is logged and the run completes green.
func (r *pipelineRun) finalize() (string, error) {
	// The completion-time file counts (Q1): collected while the
	// deliverable is still uncommitted — the HEAD listing must see it —
	// with the reviewer-diff collection's shape (intent-to-add staging,
	// index restored, deliverable-base fallback), so the counts describe
	// the run's deliverable exactly as review measured it. The activity's
	// recorded result is the stamp: the dash's walk reads the counts from
	// history, never from a live worktree (unreachable after completion).
	// Fail-open: a failed collection leaves its failure in history, not a
	// completed result, so the dash renders the dash and the run completes.
	if r.deliverableCounts {
		var counts activities.DeliverableFileCounts
		if err := workflow.ExecuteActivity(r.ctx, activities.CountDeliverableFilesActivity, activities.DeliverableCountInput{
			WorktreePath: r.worktree.WorktreePath,
			Anchor:       r.worktree.BaseDeliverableAnchor,
		}).Get(r.ctx, &counts); err != nil {
			r.logger.Warn("deliverable file counts failed; completing without the stamp (fail-open)",
				"Worktree", r.worktree.WorktreePath, "Error", err)
		}
	}
	var preservedBranch string
	if err := workflow.ExecuteActivity(r.ctx, activities.FinalizeWorktreeActivity, r.worktreeInput).Get(r.ctx, &preservedBranch); err != nil {
		return "", fmt.Errorf("finalize worktree: %w", err)
	}
	r.logger.Info("Approved work committed", "Branch", preservedBranch)
	if r.labyrinthEvidence && preservedBranch != r.branchName {
		var commit string
		if err := workflow.ExecuteActivity(r.ctx, activities.BranchTipActivity, activities.BranchTipInput{
			RepoPath: r.worktreeInput.RepoPath,
			Branch:   preservedBranch,
		}).Get(r.ctx, &commit); err != nil {
			r.logger.Warn("branch tip resolve failed; re-stamping implemented branch-only (fail-open)",
				"Branch", preservedBranch, "Error", err)
		}
		// Idempotent: any transition is legal and repeats are no-ops in
		// labyrinth, so this re-stamp over the loop exit's write is free.
		r.labyrinthStamp("implemented", preservedBranch, commit)
	}
	return preservedBranch, nil
}

// DependencyReleases reports whether a dependency that stopped in state —
// the gate's probe status, "parked" for a completed workflow carrying the
// park marker — releases the waiting run onto the fallback branch instead
// of stopping it. The knob is skip, uniform across the config's skip
// flags and the CLI's --dep-skip, and the default is on: unset (the arg
// absent) or explicitly true releases past every stopped state — parked,
// failed, timed out, canceled, terminated. An explicit false refuses:
// per state in the config's skip_<state> keys, globally across every
// stopped state when the CLI arg carries false — the arg, while present,
// overrides the whole section's posture (the renamed --dep-force-overrides-
// everything face: it releases past enabled: false too). With the arg
// absent, a section explicitly disabled (enabled: false) refuses every
// stopped state. Paused (has not stopped) and a vanished id ("not found"
// — a broken submit, never a state to release past) refuse structurally
// whatever the knob says. A release with an empty fallback branch refuses
// at the gate (the branch travels in the input, resolved at submit — the
// gate owns the nowhere-to-land face, not this predicate).
func DependencyReleases(d config.DependencyConfig, state string, skip *bool) bool {
	switch state {
	case "parked", "failed", "timed out", "canceled", "terminated":
	default:
		return false
	}
	if skip != nil {
		// The CLI arg is the whole decision while it is present: true is
		// identical to the default, false refuses every stopped state.
		return *skip
	}
	if !d.EnabledOrDefault() {
		return false
	}
	switch state {
	case "parked":
		return d.SkipParkedOrDefault()
	case "failed":
		return d.SkipFailedOrDefault()
	case "timed out":
		return d.SkipStuckOrDefault()
	case "canceled", "terminated":
		return d.SkipCanceledOrDefault()
	}
	return false
}

// dependencyProbeRepoPathChangeID gates the dependency probe's input shape
// behind workflow.GetVersion. The probe now carries the repo path so it can
// verify a completed dependency's published base ref before any worktree is
// built on it: a clean-tree finalize publishes the dependency's in-flight
// feat/ name, which the cleanup's preserve step renames away in the same
// second, so a chained dependent otherwise receives a base ref that no
// longer resolves and dies at worktree creation. An input-shape change on a
// recorded activity must not break replay: pre-gate histories recorded the
// bare workflow id and replay issuing exactly that — the probe then runs
// with no repo path and skips verification, today's behavior
// byte-identically — while post-gate executions record the struct.
const dependencyProbeRepoPathChangeID = "dependency-probe-repo-path"

// chainBreakCanceledChangeID gates the dependency gate's break paths (the
// chain-broken stop, the nowhere-to-land stop) and the released child's
// WingsStartedAt stamp behind workflow.GetVersion: the stops replace a
// recorded raw workflow failure — a Failed close carrying the "chain is
// broken" error — with a cancellation close plus a canceled-status upsert,
// and the stamp adds a command the release path never issued, all commands
// a pre-marker history does not hold. A recorded chain break replaying
// against this marker's absence gets DefaultVersion and fails again,
// byte-identically, and a recorded release replays without the stamp;
// marker-carrying executions stop canceled and stamp. The release decision
// itself rides no marker: it is a pure function of the recorded input, and
// the release's other commands (the status stamps, the worktree base) are
// the ones every release already issued.
const chainBreakCanceledChangeID = "dependency-chain-break-canceled"

func chainBreakCanceled(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, chainBreakCanceledChangeID, workflow.DefaultVersion, 1) == 1
}

// awaitDependency is the dependency gate every flow inherits through
// startRun: the run — nothing scheduled yet, no worktree, no branch, no
// round — polls its dependency until the probe reports an approving
// terminal state, then injects the dependency's preserved branch as the
// worktree base (WorktreeInput.BaseBranch only — the input's own BaseBranch
// would flip the opening prompt to a continuation). A dependency that stops
// without approval releases the run onto the resolved fallback branch by
// default (DependencyReleases' skip knob), logged loudly so the degraded
// chain is visible in history — the released run stamps WingsStartedAt
// here, so its TIME cells bill from the release, not the wait. When the
// knob refuses (an explicit skip=false, a vanished dependency id, a
// section left disabled) or the release has nowhere to land (an empty
// fallback branch), the chain breaks into the canceled stop — Temporal
// Canceled, WingsStatus canceled, the reason naming the dependency and its
// state — instead of the raw workflow failure it used to be (per
// chainBreakCanceledChangeID: recorded breaks replay as breaks). A paused
// dependency is not a stop:
// the probe reports it non-terminal and the gate keeps waiting, with the
// unpause line logged once so a maintainer reading the log knows the run
// is held, not hung. Transient probe errors back off and retry, capped
// like the round timeouts: a permanently failing check (a worker too old
// to know the activity) must fail loudly instead of pending forever — an
// infrastructure error, never a chain break. The
// first probe races nothing — a dependency already approved at submit
// resolves here without a single sleep.
//
// Between probes the gate waits on its "wakeup" channel — the same one the
// quota heartbeat races — next to a long fallback timer: the dependency's
// CompleteGreen pokes its dependents the moment it reaches a terminal
// state, so an approved chain starts in seconds and the wait's history
// stays quiet, while an ungraceful dependency death (nothing left to poke)
// still releases — or breaks — the chain on the fallback. A poke
// necessarily precedes the completion event it announces, so the probe it
// triggers usually reads the dependency still running; the gate then
// re-probes at the grace cadence for a bounded stretch (maxPostPokeProbes)
// before surrendering to the fallback. Runs recorded by the old
// fixed-interval loop replay with it, per dependencyWakeupChangeID.
func (r *pipelineRun) awaitDependency() error {
	dep := r.input.DependsOn
	if r.vis {
		workflow.UpsertSearchAttributes(r.ctx, map[string]interface{}{WingsDependsOnAttr: dep})
	}
	r.setStatus(StatusPending)
	r.logger.Info("Waiting on dependency", "Dependency", dep)
	wakeup := dependencyWakeupEnabled(r.ctx)
	// The probe's input shape rides the gate; GetVersion is memoized per
	// execution, so the per-poll dispatch below stays deterministic without
	// re-consulting history.
	probeCarriesRepo := workflow.GetVersion(r.ctx, dependencyProbeRepoPathChangeID, workflow.DefaultVersion, 1) == 1
	failures := 0
	pausedSeen := false
	// graceProbes is how many release-grace waits the gate still owes: a
	// poke grants maxPostPokeProbes of them, spent one per wait, so a poke
	// whose probe still finds the dependency running (its completion event
	// not yet visible) — or whose probe transiently errors — keeps the
	// grace cadence instead of dropping to the full fallback on the first
	// miss. Derived only from which selector branch fired, so it replays
	// exactly.
	graceProbes := 0
	for {
		var probe activities.DependencyProbe
		// Pre-gate histories recorded the bare workflow id and replay
		// issuing exactly that; post-gate executions record the struct
		// carrying the repo path, so the probe verifies the dependency's
		// published base ref before any worktree is created on it.
		probeArg := interface{}(dep)
		if probeCarriesRepo {
			probeArg = activities.DependencyProbeInput{WorkflowID: dep, RepoPath: r.input.RepoPath}
		}
		err := workflow.ExecuteActivity(r.ctx, activities.CheckDependencyActivityName, probeArg).Get(r.ctx, &probe)
		if err == nil {
			failures = 0
			switch {
			case probe.Completed && !IsParkedResult(probe.Result):
				// The wait ends here, exactly once: stamp the run's first
				// moment of real work so the list TIME cells bill runtime
				// from release, not from the dispatch that started the wait.
				if wakeup && r.vis {
					workflow.UpsertSearchAttributes(r.ctx, map[string]interface{}{WingsStartedAtAttr: workflow.Now(r.ctx)})
				}
				r.setStatus(StatusRunning)
				r.logger.Info("Dependency approved; starting from its preserved branch",
					"Dependency", dep, "Branch", probe.Result)
				r.worktreeInput.BaseBranch = probe.Result
				return nil
			case probe.Terminal:
				state := probe.Status
				if probe.Completed {
					state = "parked"
				}
				if DependencyReleases(r.input.Dependency, state, r.input.DepSkip) {
					if r.input.Dependency.FallbackBranch == "" {
						if chainBreakCanceled(r.ctx) {
							return r.stopCanceled(fmt.Sprintf("dependency %s %s — the release has nowhere to land: dependency.fallback_branch is empty and none was resolved at submit; set dependency.fallback_branch and re-submit", dep, state))
						}
						return fmt.Errorf("dependency %s %s — the forced release has nowhere to land: dependency.fallback_branch is empty and none was resolved at submit; set dependency.fallback_branch and re-submit", dep, state)
					}
					// The released child stamps its first moment of real work
					// like an approved one — TIME bills from the release, not
					// the wait — behind the gate's own marker: pre-marker
					// release histories recorded no stamp here and replay
					// without one.
					if chainBreakCanceled(r.ctx) && wakeup && r.vis {
						workflow.UpsertSearchAttributes(r.ctx, map[string]interface{}{WingsStartedAtAttr: workflow.Now(r.ctx)})
					}
					r.setStatus(StatusRunning)
					r.logger.Info("Dependency stopped without approval; releasing onto the fallback branch",
						"Dependency", dep, "State", state, "FallbackBranch", r.input.Dependency.FallbackBranch)
					r.worktreeInput.BaseBranch = r.input.Dependency.FallbackBranch
					return nil
				}
				// The chain break: the knob refused this stopped state (an
				// explicit skip=false, a vanished dependency id, a section
				// left disabled) — behind the version marker the break is
				// the canceled stop, not the raw workflow failure.
				if chainBreakCanceled(r.ctx) {
					return r.stopCanceled(fmt.Sprintf("dependency %s %s — the chain is broken; this run was canceled before any worktree, branch, or round existed. Resolve the dependency (check the id against \"wings list\"; closed sessions resume with `wings continue`), then re-submit",
						dep, state))
				}
				return fmt.Errorf("dependency %s %s — the chain is broken; this run failed before any worktree, branch, or round existed. Resolve the dependency (check the id against \"wings list\"; closed sessions resume with `wings continue`), then re-submit",
					dep, state)
			case probe.Status == "paused" && !pausedSeen:
				// Logged once, not per poll: the probe repeats every
				// depPollInterval and history does not need the same line
				// for hours.
				pausedSeen = true
				r.logger.Info("dependency paused: the gate waits; unpause with `temporal workflow unpause`",
					"Dependency", dep)
			}
		} else {
			failures++
			if failures >= maxConsecutiveTimeouts {
				return fmt.Errorf("dependency check for %s failed %d probes in a row: %w", dep, failures, err)
			}
			r.logger.Warn("Dependency probe failed; retrying after the wait interval",
				"Dependency", dep, "Failures", failures, "Error", err)
		}
		if !wakeup {
			if serr := workflow.Sleep(r.ctx, depPollInterval); serr != nil {
				return fmt.Errorf("dependency poll (%s): %w", dep, serr)
			}
			continue
		}
		// Both branches are single history events, replay-safe like the
		// quota heartbeat's selector. A wakeup arriving mid-probe stays
		// buffered and only shortens the next wait; the timer branch just
		// waits out whatever cadence was chosen below.
		wait := depFallbackInterval
		if graceProbes > 0 {
			wait = depReleaseGrace
			graceProbes--
		}
		sel := workflow.NewSelector(r.ctx)
		sel.AddFuture(workflow.NewTimer(r.ctx, wait), func(workflow.Future) {})
		sel.AddReceive(r.wakeupCh, func(c workflow.ReceiveChannel, more bool) {
			var woken string
			c.Receive(r.ctx, &woken)
			graceProbes = maxPostPokeProbes
		})
		sel.Select(r.ctx)
	}
}
