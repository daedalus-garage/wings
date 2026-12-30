package workflows

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/daedalus-garage/wings/internal/activities"
	"github.com/daedalus-garage/wings/internal/config"
	"github.com/daedalus-garage/wings/internal/template"
)

// maxTinyStepRounds caps one sub-task's ground-truth fix loop (suite run +
// review per round) before the run parks: each round costs a suite
// execution and a fresh reviewer round, and a sub-task that cannot
// converge within this many — the same budget the green-stage rebuild cap
// grants a whole implementation, which one atomic sub-task should never
// need — is looping on the provider budget. The counter resets per
// sub-task: each atomic step starts with a clean budget.
const maxTinyStepRounds = 8

// maxTinyPlanReviewLaps caps the plan-review phase's revise-and-re-review
// loop: one initial review, then at most this many laps of re-plan (in
// the planner conversation) and re-review, with the exhaustion park
// firing on the next consecutive non-approval. Like maxTinyStepRounds it
// is a hard budget, not a config knob — the disable_plan_review opt-out
// already covers leaving the phase — so a non-converging plan parks for
// maintainer arbitration instead of spending planner and reviewer rounds
// forever. The budget rides the tiny-plan-review-laps version marker
// (tinyPlanReviewLapsChangeID): pre-marker replays keep the recorded
// single-lap budget of 1.
const maxTinyPlanReviewLaps = 4

// TinyWorkflow drives the tiny flow — the Micro-Stepped Atomic Loop for
// context-limited, self-hosted models (target agent: pi). Config-gated:
// with tiny: true a default `wings run` starts this flow (an explicit
// -w always wins). Three phases, all on the machinery the other flows
// share, so every verdict, cap, park, and the finalize contract are
// inherited unchanged:
//
//  1. Planner: a plan round in the planner stage's own conversation —
//     the RolePlanner session, staged on the configured tiny.planner
//     model (plannerEnv; unset, the serving provider serves it) — and a
//     parse round in a fresh session of its own. The coding model's
//     conversation opens later, at the first tiny-step: the approved
//     plan reaches it only as prompt text riding that first round — the
//     planner stages its own model and its own session, and the coding
//     model does no planner work. The plan round's delivery is TINY-PLAN.md
//     at the worktree root (the amended tiny_plan output contract; the
//     write tool is the jailed toolset's only file face): the workflow
//     reads the artifact when the round ends and its contents ride
//     review and parsing unchanged, with exactly one re-ask when the
//     file never landed — and the parse round transcribes that plan
//     into a strictly ordered
//     queue of sub-tasks, each at most 1–2 target files, each verifiable
//     against its own acceptance criteria, emitted as a raw JSON array
//     (template.TinySubtask). Two deterministic repairs — a
//     trailing-comma strip and a bracket closure of a reply with at
//     least one complete element whose final closers were dropped (the
//     run memo is stamped ParseQueueRepaired when it fires) — absorb
//     those routine syntax classes before
//     anything costs budget, and one strict re-ask of the parse round
//     absorbs any other malformed reply (resumed in the parse round's own
//     conversation, so the model sees and corrects its previous reply);
//     an unparseable second reply parks the run. A parse round killed on
//     the deliver contract gets one automatic transcription pass by the
//     parsing AI (tiny.parser — the tool-parse salvage) before that
//     park: a recovered queue continues the pipeline, stamped
//     ParseSalvaged in the run memo; a not-recovered kill parks exactly
//     as the unarmed path would have.
//
//  2. Atomic loops: each sub-task in order runs implement ↔ review on
//     the shared pipelineRun machinery, with the native suite executed
//     every round as terminal ground truth (never self-confirmation:
//     compiler and test output decide, and a red suite blocks approval
//     even when the reviewer says yes). The worker conversation chains
//     across the whole run — plan and completed sub-tasks ride along as
//     progressive context — while every review round is a completely
//     fresh reviewer session (TinyWorkflow sets freshReviews: the REVIEW
//     role inherits nothing from the WORKER role; each review is a fresh
//     read of the current diff against that sub-task's criteria). A
//     sub-task's loop parks after maxTinyStepRounds non-converging
//     rounds, and the shared identical-verdict, verdictless, timeout,
//     and quota-heartbeat caps all stay live.
//
//  3. Finalize: the inherited deliverable contract — approved work is
//     committed and the branch preserved.
func TinyWorkflow(ctx workflow.Context, input PipelineInput) (string, error) {
	run, cleanup, err := startRun(ctx, input)
	if err != nil {
		return "", err
	}
	defer cleanup()
	run.freshReviews = true
	if err := run.createWorktree(); err != nil {
		return "", err
	}
	command, err := run.preFlightGate()
	if err != nil {
		return "", err
	}
	// The suite is tiny's every-round terminal ground truth, so a
	// repository without a discoverable suite cannot run tiny at all —
	// park at the gate, before any agent budget is spent, instead of
	// failing opaquely mid-run on the first empty suite command.
	if command == "" {
		return "", run.park("tiny requires a discoverable native test suite — every sub-task round is gated on its output, and this repository has none")
	}

	// Phase 1 — planner. The round opens the planner stage's own
	// conversation (RolePlanner, staged on the tiny.planner chain — see
	// plannerEnv), never the coding model's: the plan reaches the coding
	// rounds as prompt text on the first tiny-step, not as shared session
	// state. The delivery is TINY-PLAN.md at the worktree root (the amended
	// tiny_plan output contract; the write tool is the jailed toolset's
	// only file face): when the round ends, the workflow reads the
	// artifact and its contents ride review and parsing unchanged. The
	// salvage seat is armed around this one round: a deliver-contract
	// kill with stranded prose hands the capture to the artifact face —
	// TINY-PLAN.md is the plan whenever it exists, on a delivered round and a
	// killed one alike — and a zero-capture kill reaches the same face
	// defer-armed. A missing file never lets the terminal prose stand in:
	// the face runs one resume continuation for the file, and a second
	// absence parks. Every other stage runs unarmed and parks.
	planPrompt, err := template.TinyPlan(input.Prompt, bugDir())
	if err != nil {
		return "", fmt.Errorf("build tiny plan prompt: %w", err)
	}
	// The tiny planner's pinned hands contract: --skip-tool-check rides
	// exactly this round's argv, never any other stage's — the flag is
	// cleared before the round's result is examined, so the re-ask, the
	// parse, every tiny-step, and every fix round launch with their
	// existing argv. The planner model itself stages by role
	// (plannerEnv on RolePlanner), not by this flag. The CLI gate lives
	// at the activity (the resolved agent is known there, WINGS_AGENT
	// included), so a worker-default hands deployment reaches its
	// contract without a -cli override, and every other CLI drops the
	// flag instead of failing on it.
	run.input.ExtraArgs = []string{"--skip-tool-check"}
	// The opening agent-round dispatch (the planner opens the flow):
	// attach the run's branch and stamp the labyrinth task started (once
	// per attempt).
	run.labyrinthOpener()
	var salvaged string
	run.noDeliverySalvage = &salvaged
	// The artifact face's gate, read once here before the plan round
	// dispatches: GetVersion is memoized per execution, so the single
	// read holds one stable history position, pre-marker histories never
	// reach the face's SideEffect read or the resume continuation below,
	// and the gate arms noDeliveryDefer — a capture-less kill returns to
	// this face un-parked, its one continuation and terminal record still
	// ahead of it.
	planArtifactFace := tinyPlanArtifactEnabled(ctx)
	run.noDeliveryDefer = planArtifactFace
	planReply, err := run.runAgent(planPrompt, "tiny-plan", activities.RolePlanner, &run.plannerSession)
	run.input.ExtraArgs = nil
	run.noDeliverySalvage = nil
	run.noDeliveryDefer = false
	planText := ""
	if err != nil {
		if salvaged == "" && (!planArtifactFace || !isAgentNoDelivery(err)) {
			return "", fmt.Errorf("planner round: %w", err)
		}
		// The kill is deliberately not failed onward: the sentinel error's
		// routing already ran (the salvage seat's whole point), the park
		// it would have produced is moot, and the capture itself is the
		// run-visible record — the memo below stamps it where a
		// maintainer asks why the deliver contract killed. Under the
		// artifact face the captured prose is narration the face discards
		// (TINY-PLAN.md wins or the re-ask runs); only the ungated face reads
		// it.
		planText = salvaged
		if salvaged != "" {
			run.logger.Warn("Planner round killed on the deliver contract; salvaging the captured plan prose for the parse round", "Chars", len(planText))
			workflow.UpsertMemo(run.ctx, map[string]interface{}{"PlanProseSalvaged": true})
		}
	} else {
		planText = planReply.Text
	}
	// The artifact face (tinyPlanArtifactChangeID): TINY-PLAN.md at the
	// worktree root is the plan's only delivery. Present, its contents
	// replace whatever the round's terminal face carried — the round
	// reply and the salvage capture alike — and ride review and parsing
	// unchanged. Absent — on any ending, a delivered round, a salvaged
	// kill, or a capture-less kill — exactly one resume continuation asks
	// for the artifact; the terminal prose never stands in for the file.
	// The continuation is always followed by a second read: the file ends
	// the face when it landed (a no-delivery kill on the re-ask comes
	// back un-parked so that read can see it), and a still-missing file
	// parks.
	if planArtifactFace {
		planText, err = run.planArtifact(planPrompt)
		if err != nil {
			return "", err
		}
	}

	// Phase 1b — plan review. The plan and reviewer iterate until
	// approval; only the approved plan proceeds to parsing: each
	// changes-requested round returns the reviewer's comments to the
	// planner (a re-plan in the same planner conversation, so it revises
	// its own draft) and the revised plan is re-reviewed, for at most
	// maxTinyPlanReviewLaps laps before the phase parks — the parse seat
	// must never transcribe an unapproved plan, and a non-converging plan
	// is a shape for maintainer arbitration, not a loop to keep spending
	// rounds on. The whole phase is gated by its version marker (it
	// changes which activities the workflow issues — see
	// tinyPlanReviewChangeID) and skipped on the tiny.disable_plan_review
	// opt-out (PipelineInput.DisablePlanReview): the draft plan goes
	// straight to parsing, and the skip is stamped in the run memo where
	// a green run can answer "who judged this plan?".
	if tinyPlanReviewEnabled(ctx) && (input.DisablePlanReview == nil || !*input.DisablePlanReview) {
		verdict, err := run.planReview(planText)
		if err != nil {
			return "", fmt.Errorf("plan review: %w", err)
		}
		// The lap budget: marker-carrying runs spend up to
		// maxTinyPlanReviewLaps revise-and-re-review laps and park on the
		// next consecutive non-approval; pre-marker replays keep the
		// recorded single-lap shape — one re-plan lap, park on the second
		// non-approval, park text included. GetVersion is memoized per
		// execution, so reading the gate once here replays safely.
		lapsGate := tinyPlanReviewLapsEnabled(ctx)
		lapsBudget := 1
		if lapsGate {
			lapsBudget = maxTinyPlanReviewLaps
		}
		// The re-plan laps resolve through the same TINY-PLAN.md artifact face
		// as the opening round when their own marker is carried — read
		// once here (GetVersion is memoized per execution) so the loop
		// body replays its recorded shape unchanged on pre-marker runs.
		lapArtifactFace := tinyPlanArtifactLapsEnabled(ctx)
		// lap counts re-plan laps already spent; every iteration ends in
		// exactly one of: approval (break), NEEDS_MAINTAINER (immediate
		// park), lap exhaustion (park), or one re-ask + one re-review that
		// re-enters the loop. The bound check is the termination
		// argument: the phase reaches an exit within lapsBudget+1 reviews.
		for lap := 0; ; lap++ {
			if verdict.NeedsMaintainer {
				return "", run.park(fmt.Sprintf("plan review halted the run (verdict NEEDS_MAINTAINER) — the task cannot be completed as stated: %s", verdict.Comments))
			}
			if verdict.Approved {
				break
			}
			if lap >= lapsBudget {
				if !lapsGate {
					// The pre-marker single-lap exhaustion park, word for
					// word as the recorded shape produced it.
					return "", run.park(fmt.Sprintf("plan review could not converge after re-planning (verdict CHANGES_REQUESTED again) — the task cannot be completed as stated: %s", verdict.Comments))
				}
				// Lap exhaustion is not task impossibility — the
				// reviewer's comments stay actionable plan edits; say
				// what happened and hand them to a maintainer.
				return "", run.park(fmt.Sprintf("plan review did not converge after %d re-plan laps (final verdict CHANGES_REQUESTED) — maintainer arbitration needed: %s", lapsBudget, verdict.Comments))
			}
			// CHANGES_REQUESTED: the reviewer's verdict token rides verbatim
			// beside its comments — the planner reads the same word the
			// machine parsed, never only the prose — and the LATEST
			// verdict's comments return to the planner with the original
			// plan prompt (task included), resumed in the plan conversation
			// so the planner revises its own draft.
			replanPrompt := planPrompt + "\n\nThe plan reviewer returned the verdict CHANGES_REQUESTED, requesting changes:\n\n" + verdict.Comments
			// Under the lap artifact face the re-plan round is armed like
			// the opening one: its delivery contract is TINY-PLAN.md too, so a
			// no-delivery kill returns here un-parked (defer-armed, its
			// prose capture ignored) and the face below reads a file the
			// dying round wrote first. Armed only under the face: the
			// recorded pre-marker lap ran bare (no salvage seat — a
			// no-delivery kill parked inside runAgent), and replaying that
			// history must re-enter exactly that shape.
			var replanCapture string
			if lapArtifactFace {
				run.noDeliverySalvage = &replanCapture
				run.noDeliveryDefer = true
			}
			replanReply, err := run.runAgent(replanPrompt, "tiny-plan-reask", activities.RolePlanner, &run.plannerSession)
			run.noDeliverySalvage = nil
			run.noDeliveryDefer = false
			// The kill routing mirrors the opening round's: under the face
			// only the deliver-contract kills fold into the artifact face
			// below (its park record carries them); every other death —
			// and every death on an unarmed replay — fails onward here.
			if err != nil && (!lapArtifactFace || (replanCapture == "" && !isAgentNoDelivery(err))) {
				return "", fmt.Errorf("plan re-ask round: %w", err)
			}
			if lapArtifactFace {
				// The revised plan resolves through the same artifact face
				// as the opening round — TINY-PLAN.md wins whenever it exists,
				// one resume continuation asks for a missing file, and a
				// second absence parks. The lap's terminal prose is
				// narration exactly like the opening round's, so review
				// and parsing never consume anything but the file.
				planText, err = run.planArtifact(planPrompt)
				if err != nil {
					return "", err
				}
			} else {
				planText = replanReply.Text
			}
			verdict, err = run.planReview(planText)
			if err != nil {
				return "", fmt.Errorf("plan re-review: %w", err)
			}
		}
	} else if tinyPlanReviewEnabled(ctx) {
		// Marker-carrying opt-out runs only. A pre-marker replay lands in
		// this branch too — its history recorded neither the phase nor the
		// upsert, and a memo upsert is a recorded history event — so the
		// re-check keeps the stamp off replays that must not issue it.
		// GetVersion is memoized per execution, so the re-check is free.
		run.logger.Info("Plan review skipped (disable_plan_review); the draft plan proceeds straight to parsing")
		workflow.UpsertMemo(run.ctx, map[string]interface{}{"PlanReviewSkipped": true})
	}

	// Phase 1b — parse. The parse round is pure transcription — the plan
	// text rides in its prompt verbatim — so it opens a fresh session
	// instead of resuming the plan conversation: none of the planner's
	// exploration may inflate the parse prompt against the worker's
	// window, where one unbounded tool result alone can squeeze the
	// output clamp down to a one-token reply. The re-ask below still
	// resumes the parse round's own, now-small conversation. Salvage
	// changes nothing here: the captured prose rides in the prompt
	// verbatim, exactly like a delivered round's text. The salvage seat
	// is armed around this round too, gated for replay like the gates
	// below: a hands round killed on the deliver contract hands its
	// stranded prose back as the capture, and the tool-parse salvage gets
	// ONE automatic transcription pass at it before the kill parks — the
	// deliver-contract kills were live-proven deterministic (whole plans
	// stranded as prose the contract discards), so the prose is the
	// deliverable and the parse seat has nothing else to lose.
	var parseSession string
	parsePrompt, err := template.TinyParse(planText)
	if err != nil {
		return "", fmt.Errorf("build tiny parse prompt: %w", err)
	}
	var salvagedParse string
	if tinyParseSalvageEnabled(ctx) {
		run.noDeliverySalvage = &salvagedParse
	}
	parseReply, err := run.runAgent(parsePrompt, "tiny-parse", activities.RoleDev, &parseSession)
	run.noDeliverySalvage = nil
	var subtasks []template.TinySubtask
	var repaired bool
	if err != nil {
		if salvagedParse == "" {
			return "", fmt.Errorf("parse round: %w", err)
		}
		// The tool-parse check, wired at this stage only by ruling: the
		// round died on the deliver contract with substantive captured
		// text, so one automatic parsing-AI call decides between
		// recovery and the park. The parse AI may only recover — its
		// garbage, like an unconfigured or unreachable seat, returns
		// not-recovered and parks exactly as the unarmed path would have.
		// The version gates here read the memoized values (each gate is
		// evaluated once per execution).
		var ok bool
		scopeGate := tinyScopeGateEnabled(ctx)
		if subtasks, repaired, ok = run.salvageTinyParse(salvagedParse,
			tinyParseRepairEnabled(ctx), scopeGate); !ok {
			return "", run.park(noDeliveryParkReason("tiny-parse", err))
		}
		// The salvage's firing is durable and run-visible, like the
		// repair's stamp below: a green run must answer "where did this
		// queue come from?" where a maintainer actually looks.
		run.tinyScopeGate = scopeGate
		run.logger.Warn("Parse round killed on the deliver contract; the parsing AI transcribed the captured plan prose",
			"Chars", len(salvagedParse), "Subtasks", len(subtasks))
		workflow.UpsertMemo(run.ctx, map[string]interface{}{"ParseSalvaged": true})
	} else {
		repairOK := tinyParseRepairEnabled(ctx)
		run.tinyScopeGate = tinyScopeGateEnabled(ctx)
		var perr error
		subtasks, repaired, perr = parseTinyPlan(parseReply.Text, repairOK, run.tinyScopeGate)
		if perr == nil && tinyQueueValidationEnabled(ctx) {
			perr = validateTinyQueue(subtasks)
		}
		if perr != nil {
			// One strict re-ask, resumed in the parse round's own
			// conversation: the model sees its previous reply and corrects it
			// (never a re-run of the planner — the plan is not the thing that
			// failed). The re-ask text is an overridable template; the parse
			// prompt rides above it so the contract stays adjacent to the
			// correction. The structural queue validation (validateTinyQueue)
			// routes its rejections through the same re-ask, its error text
			// describing exactly what the transcription must fix.
			run.logger.Warn("Parse round reply was not a parseable subtask queue; re-asking", "Error", perr)
			reask, err := template.TinyParseReask(perr.Error())
			if err != nil {
				return "", fmt.Errorf("build tiny parse re-ask prompt: %w", err)
			}
			parseReply, err = run.runAgent(parsePrompt+"\n\n"+reask, "tiny-parse", activities.RoleDev, &parseSession)
			if err != nil {
				return "", fmt.Errorf("parse retry round: %w", err)
			}
			if subtasks, repaired, perr = parseTinyPlan(parseReply.Text, repairOK, run.tinyScopeGate); perr == nil && tinyQueueValidationEnabled(ctx) {
				perr = validateTinyQueue(subtasks)
			}
			if perr != nil {
				return "", run.park(fmt.Sprintf("parse round could not produce a parseable subtask queue: %v", perr))
			}
		}
	}
	if repaired {
		// The repair's firing is durable and run-visible, not just
		// logged: a short-looking queue that went green must answer "did
		// the parser close this?" where a maintainer actually looks. The
		// memo renders with the run; no search-attribute registration.
		run.logger.Warn("Parse reply closed by repair", "Subtasks", len(subtasks))
		workflow.UpsertMemo(run.ctx, map[string]interface{}{"ParseQueueRepaired": true})
	}
	run.logger.Info("Plan atomized", "Subtasks", len(subtasks))

	// The finalize contract adapts to the acceptance commits: with them
	// armed, every accepted sub-task rides the run branch as a commit, so
	// the last acceptance leaves a clean tree — finalize must then still
	// preserve the branch under the run's preserved prefix (the branch's
	// committed state IS the deliverable) instead of reading the clean
	// face as the no-op "nothing to deliver" and stranding the deliverable
	// under the aborted/ snapshot (WorktreeInput.PreserveCleanTree).
	// Pre-marker replays keep the recorded face: nothing commits until
	// finalize.
	if run.tinyScopeGate && tinySubtaskCommitEnabled(run.ctx) {
		run.worktreeInput.PreserveCleanTree = true
	}

	// Phase 2 — one atomic loop per sub-task, in the plan's order. The
	// approved plan rides along: the coding model's conversation opens on
	// the first tiny-step with the plan in its prompt (planner context
	// without planner session state).
	for i, st := range subtasks {
		if err := run.tinyStep(st, i+1, len(subtasks), command, planText); err != nil {
			return "", err
		}
	}
	// Terminal freshness gate (approve side), tiny's half of the
	// invariant: the loop above leaves lastSuite no older than the last
	// edit by construction — every accepted sub-task's suite runs after
	// its last fix round — so this fires only if that loop shape ever
	// changes. Then the close is re-grounded on a fresh execution of the
	// already-resolved suite command instead of approving unvalidated:
	// green finalizes; red, verdict-less (a timeout), or unexecutable
	// parks — there is no loop left to fix any of them, and the park
	// record says which. The parks go through parkRaw, not park: the
	// freshness outcome is decided and written right here, and park
	// re-checking suiteStale would re-fire the force-run a second time
	// at this terminal transition when the first attempt never executed.
	// Re-entering a sub-task loop is not an option either way: its first
	// act is another implement round, a fresh edit, not a re-validation.
	if run.suiteGate && run.suiteStale() {
		run.logger.Info("Suite stale at approval (agent rounds ran after the last suite execution); running the suite once before finalizing")
		result, ran := run.forceTerminalSuite("approve")
		if !ran {
			return "", run.parkRaw("terminal suite freshness gate: the suite state was stale at approval and the forced suite run did not execute — the final state is unvalidated")
		}
		if result.TimedOut {
			return "", run.parkRaw("terminal suite freshness gate: the forced suite run timed out without a verdict — the final state is unvalidated")
		}
		if !result.Passed {
			return "", run.parkRaw("terminal suite freshness gate: the forced suite run came out red — the final state never passed the suite")
		}
	}
	return run.finalize()
}

// salvageTinyParse is the tiny parse stage's tool-parse salvage — the one
// wiring site of the automatic parsing call, by ruling: the captured
// stranded prose rides template.TinyParse's transcription contract (the
// same prompt the parse round carried, expected payload shape included) to
// the parsing AI as ONE activity call, and the reply is validated by
// exactly parseTinyPlan plus the structural queue validation the direct
// path applies (validateTinyQueue, gated identically). ok=false on
// anything that machinery rejects, and on an unconfigured, unreachable, or
// timed-out parsing seat (the activity is fail-open by contract) — the
// parse AI may only recover a doomed round, never wedge the run; the
// caller parks exactly as the unarmed path would have. Never retried: the
// schedule carries the workflow's single-attempt retry policy and this
// helper invokes it once — one automatic call per run, no retry loop, no
// second seat. The call schedules on its own ceiling — the configured
// parse salvage timeout, not the shared 15-minute activity context this
// helper's caller runs on, whose window would truncate the configured
// request budget (the exact park this knob exists to prevent; see
// PipelineInput.TinyParseSalvageTimeout). Dev, review, and every other
// stage's no-delivery handling is untouched (no generalized auto-parse).
func (r *pipelineRun) salvageTinyParse(captured string, repair, targets bool) ([]template.TinySubtask, bool, bool) {
	prompt, err := template.TinyParse(captured)
	if err != nil {
		r.logger.Warn("Tiny parse salvage could not build the transcription prompt", "Error", err)
		return nil, false, false
	}
	salvageTimeout := r.input.TinyParseSalvageTimeout
	if salvageTimeout <= 0 {
		salvageTimeout = config.DefaultTinyParseSalvageTimeout
	}
	salvageCtx := workflow.WithActivityOptions(r.ctx, workflow.ActivityOptions{
		StartToCloseTimeout: salvageTimeout,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	var out activities.TinyParseSalvageOutput
	if err := workflow.ExecuteActivity(salvageCtx, activities.TinyParseSalvageActivity,
		activities.TinyParseSalvageInput{Prompt: prompt, Timeout: salvageTimeout}).Get(r.ctx, &out); err != nil {
		r.logger.Warn("Tiny parse salvage: parsing-AI call failed", "Error", err)
		return nil, false, false
	}
	if !out.OK {
		return nil, false, false
	}
	subtasks, repaired, perr := parseTinyPlan(out.Text, repair, targets)
	if perr != nil {
		r.logger.Warn("Tiny parse salvage: parsing-AI reply is not a parseable subtask queue", "Error", perr)
		return nil, false, false
	}
	if tinyQueueValidationEnabled(r.ctx) {
		if perr := validateTinyQueue(subtasks); perr != nil {
			r.logger.Warn("Tiny parse salvage: transcribed queue fails the structural validation", "Error", perr)
			return nil, false, false
		}
	}
	return subtasks, repaired, true
}

// tinyStep runs one sub-task's atomic loop: an implement round in the
// chained dev conversation, then fix rounds until the suite is green AND
// a fresh reviewer approves against the sub-task's acceptance criteria.
// index/total are 1-based, for the prompts and the log. plan is the
// approved prose plan; it rides exactly the first sub-task's prompt — the
// coding model's conversation opens there (the planner stage runs its own
// session now), and every later round in the chain inherits the plan from
// that first prompt.
// The last sub-task's reviews are the run's terminal review, and they
// resolve as RoleFinalReview:
// the provider.reviewer chain when tiny.final_review is on (see
// activities.reviewerEnv), else the serving provider directly. Every
// earlier sub-task's reviews resolve as the plain reviewer. Each review
// sees its own sub-task's diff against the last acceptance point: under
// the acceptance-commit marker (tinySubtaskCommitChangeID) every accepted
// sub-task is a commit on the run branch, so no review carries the whole
// plan's cumulative diff — each earlier sub-task was reviewed and approved
// at its own acceptance — while a pre-marker replay keeps the recorded
// cumulative shape, nothing committing until finalize.
func (r *pipelineRun) tinyStep(st template.TinySubtask, index, total int, command, plan string) error {
	r.logger.Info("Tiny subtask starting", "ID", st.ID, "Index", index, "Of", total, "Description", st.Description)
	var planCtx []string
	if index == 1 && plan != "" {
		planCtx = []string{plan}
	}
	prompt, err := template.TinyStep(index, total, st, bugDir(), planCtx...)
	if err != nil {
		return fmt.Errorf("build tiny step prompt: %w", err)
	}
	if _, err := r.runAgent(prompt, fmt.Sprintf("tiny-step-%d", st.ID), activities.RoleDev, &r.devSession); err != nil {
		return fmt.Errorf("tiny step agent run: %w", err)
	}
	// The reviewer judges this sub-task against exactly its criteria.
	r.reviewCriteria = st.AcceptanceCriteria
	defer func() { r.reviewCriteria = nil }()
	focus := fmt.Sprintf("subtask %d (%s)", st.ID, st.Description)
	reviewRole := activities.RoleDevReview
	if index == total {
		reviewRole = activities.RoleFinalReview
	}
	for round := 0; ; round++ {
		if round >= maxTinyStepRounds {
			return r.park(fmt.Sprintf("tiny subtask %d failed to converge — %d ground-truth rounds without a green suite and an approving review; last fix prompt scope: %s",
				st.ID, maxTinyStepRounds, st.Description))
		}
		result, err := r.runSuite(command)
		if err != nil {
			return err
		}
		// Terminal ground truth gates approval: a red suite is never
		// accepted, whatever the reviewer says — the logs travel to the
		// fix prompt below. Green logs stay out of the review prompt:
		// the reviewer can run the suite itself, and a context-limited
		// model should not carry a full green log it does not need.
		testLogs := ""
		if !result.Passed {
			testLogs = result.Logs
		}
		var session string // freshReviews: never read, never written
		verdict, err := r.review(reviewOpts{focus: focus, testLogs: testLogs, agentReply: r.devReply, role: reviewRole, session: &session})
		if err != nil {
			return fmt.Errorf("tiny subtask review: %w", err)
		}
		if verdict.NeedsMaintainer {
			r.logger.Info("Tiny subtask review halted the run for maintainer input")
			return r.park(fmt.Sprintf("tiny subtask %d review halted the run — the sub-task cannot be completed as stated: %s",
				st.ID, verdict.Comments))
		}
		if result.Passed && verdict.Approved {
			// The structural half of the sub-task's write fencing, at the
			// same acceptance point the suite and the reviewer just
			// cleared: a diff that leaves the declared scope parks, never
			// strips (tinyScopeCheck). The check runs only here — a red
			// suite blocks first, whatever the diff touches.
			if r.tinyScopeGate {
				if err := r.tinyScopeCheck(st, index, total); err != nil {
					return err
				}
				// The acceptance commit (tinySubtaskCommitChangeID): the
				// fully reviewed, approved, and scope-clean sub-task's
				// diff becomes a durable commit on the run branch right
				// here, authored wings <wings@local> and named for the
				// sub-task, before the accepted union advances. A park or
				// a crash past this point can no longer read as work loss
				// — the work lives on the branch the cleanup's aborted/
				// snapshot carries — and the scope gate's diff-vs-HEAD
				// base advances with the commit, so the next sub-task's
				// check judges only the work not yet accepted.
				if tinySubtaskCommitEnabled(r.ctx) {
					var head string
					if err := workflow.ExecuteActivity(r.ctx, activities.CommitAcceptedWorkActivity,
						activities.CommitAcceptedWorkInput{
							WorktreePath: r.worktree.WorktreePath,
							Authorship:   r.input.Authorship,
							Message:      fmt.Sprintf("wings: tiny subtask %d accepted", st.ID),
						}).Get(r.ctx, &head); err != nil {
						return fmt.Errorf("commit accepted subtask %d: %w", st.ID, err)
					}
					// The empty-diff detector's base advances with the
					// sanctioned commit (reviewBaseHead): without it, the
					// first acceptance moves HEAD past the recorded base
					// and every later legitimately-empty round — a no-op
					// round on the now-clean tree — would read as the
					// blind state the detector halts on, its own premise
					// ("rounds are barred from committing") no longer
					// holding for commits this flow itself sanctioned.
					if head != "" {
						r.reviewBaseHead = head
					}
				}
				r.tinyScopeAccepted = append(r.tinyScopeAccepted, st.TargetFiles...)
			}
			r.logger.Info("Tiny subtask accepted", "ID", st.ID, "Index", index, "Of", total)
			// The sub-task's impl↔review loop exit: the run's labyrinth
			// task moves to implemented here (and again at every later
			// sub-task's exit — idempotent, no guard state).
			r.labyrinthImplemented()
			return nil
		}
		logs, comments := "", ""
		if !result.Passed {
			logs = result.Logs
		}
		if !verdict.Approved {
			comments = verdict.Comments + verdictNote(verdict)
		}
		fixPrompt, err := template.TinyFix(st.Description, logs, comments, bugDir())
		if err != nil {
			return fmt.Errorf("build tiny fix prompt: %w", err)
		}
		if g := r.drainGuidance(); g != "" {
			r.logger.Info("Operator guidance received, folding into fix prompt")
			fixPrompt = g + "\n\n" + fixPrompt
		}
		if _, err := r.runAgent(fixPrompt, fmt.Sprintf("tiny-step-%d", st.ID), activities.RoleDev, &r.devSession); err != nil {
			return fmt.Errorf("tiny fix agent run: %w", err)
		}
	}
}

// tinyPlanArtifactPath is the tiny planner's delivery artifact — TINY-PLAN.md
// at the worktree root (the amended tiny_plan output contract). The plan
// phase writes it into the same worktree every sub-task's gate checks, so
// the flow's own delivery rides every check's allowed set (tinyScopeCheck):
// the gate must never park on the plan artifact the flow itself seeded the
// worktree with.
const tinyPlanArtifactPath = "TINY-PLAN.md"

// tinyScopeCheck runs a sub-task's structural write-scope gate at the
// acceptance point, on the shared checkWriteScope machinery. The allowed
// set is this sub-task's declared target files plus every earlier accepted
// sub-task's — accepted work is never retro-flagged — plus the flow's own
// plan artifact (tinyPlanArtifactPath) on every check, before and after the
// final one alike: the planner wrote it into this worktree before any
// sub-task ran, and the flow's delivery must never trip its own gate. The
// final sub-task, whose diff carries the whole plan's accepted work, adds
// the run's AllowedPaths policy on top. The diff is taken against HEAD,
// which the marker-gated acceptance commit (tinySubtaskCommitChangeID)
// advances at each accepted sub-task, so every check judges exactly the
// work no earlier acceptance has committed, with the union still governing
// the pre-commit diff it runs against. A violating diff parks the run for
// the maintainer with the offending paths named; the gate never strips.
func (r *pipelineRun) tinyScopeCheck(st template.TinySubtask, index, total int) error {
	allowed := make([]string, 0, len(r.tinyScopeAccepted)+len(st.TargetFiles)+len(r.input.AllowedPaths)+1)
	allowed = append(allowed, r.tinyScopeAccepted...)
	allowed = append(allowed, st.TargetFiles...)
	if index == total {
		allowed = append(allowed, r.input.AllowedPaths...)
	}
	allowed = append(allowed, tinyPlanArtifactPath)
	return r.checkWriteScopeIn(allowed, r.input.FrozenPaths,
		fmt.Sprintf("tiny subtask %d left its write scope — its target files plus every earlier accepted sub-task's — and stripping files silently is not an option", st.ID))
}

// tinyParseRepairChangeID gates the parse round's bracket-closure repair
// behind its own version marker, for the same replay reason as the
// pipeline.go markers (visibilityChangeID and friends): the repair changes
// whether the parse round's re-ask activity is scheduled, so a run whose
// history was recorded before the repair and replayed by an upgraded
// worker would issue commands that history does not hold and wedge at the
// next worker upgrade. Pre-marker replays parse with the comma strip only,
// exactly as their history recorded. The memo stamp (ParseQueueRepaired)
// needs no gate of its own — repaired can only fire when the gated repair
// did.
const tinyParseRepairChangeID = "tiny-parse-closer-repair"

func tinyParseRepairEnabled(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, tinyParseRepairChangeID, workflow.DefaultVersion, 1) == 1
}

// tinyScopeChangeID gates the tiny sub-task write-scope contract behind its
// own version marker, for the same replay reason as tinyParseRepairChangeID:
// the contract changes which commands the workflow issues, in two places at
// once. The parse round's validation now rejects a subtask without target
// files, routing a reply that pre-marker history accepted into the re-ask;
// and the acceptance gate now dispatches the write-scope activity per
// sub-task and can park where that history recorded an accept. A run whose
// history was recorded before the marker and replayed by an upgraded worker
// would issue commands that history does not hold and wedge at the next
// worker upgrade, so both halves switch together: pre-marker replays parse
// with the old contract and accept without a scope check, exactly as the
// code that recorded them did.
const tinyScopeChangeID = "tiny-subtask-scope-gate"

func tinyScopeGateEnabled(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, tinyScopeChangeID, workflow.DefaultVersion, 1) == 1
}

// tinySubtaskCommitChangeID gates the tiny per-sub-task acceptance commit
// behind its own version marker, for the same replay reason as
// tinyScopeChangeID: committing at the acceptance point issues a command
// the recorded histories never hold — the CommitAcceptedWorkActivity
// dispatch — so a run whose history was recorded before this marker and
// replayed by an upgraded worker would wedge issuing commands its history
// does not hold. Pre-marker replays accept without committing, exactly as
// the code that recorded them did: the gate's diff-vs-HEAD base stays at
// the run's creation commit for them, which the accepted union in
// tinyScopeCheck still governs. The commit rides inside the scope-gate
// branch on purpose — it is part of the gated acceptance contract, running
// after the check that must stay clean and before the accepted union
// advances — so a pre-scope-marker replay (whose acceptance never held a
// commit either) is covered by the branch it cannot enter.
const tinySubtaskCommitChangeID = "tiny-subtask-acceptance-commit"

func tinySubtaskCommitEnabled(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, tinySubtaskCommitChangeID, workflow.DefaultVersion, 1) == 1
}

// tinyParseSalvageChangeID gates the parse stage's tool-parse salvage
// behind its own version marker, for the same replay reason as
// tinyParseRepairChangeID and tinyScopeChangeID: arming the salvage seat
// changes which commands the workflow issues — the kill surfaces as the
// salvage sentinel with a parsing-AI activity scheduled behind it, where
// pre-marker history recorded the park alone — so a run whose history was
// recorded before the marker and replayed by an upgraded worker would
// issue commands that history does not hold and wedge at the next worker
// upgrade. Pre-marker replays take the unarmed path exactly as their
// history recorded. The memo stamp (ParseSalvaged) needs no gate of its
// own — it can only fire when the gated salvage did.
const tinyParseSalvageChangeID = "tiny-parse-salvage"

func tinyParseSalvageEnabled(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, tinyParseSalvageChangeID, workflow.DefaultVersion, 1) == 1
}

// tinyPlanReviewChangeID gates the tiny flow's plan-review phase behind
// its own version marker, for the same replay reason as
// tinyParseRepairChangeID: the phase changes which commands the workflow
// issues — reviewer rounds and a re-plan round appear between the plan
// round and the parse round, where pre-marker history recorded none — so
// a run whose history was recorded before the marker and replayed by an
// upgraded worker would issue commands that history does not hold and
// wedge at the next worker upgrade. Pre-marker replays send the draft
// plan straight to parsing, exactly as the code that recorded them did.
// The memo stamp (PlanReviewSkipped) needs no marker of its own — but it
// must not ride the off branch blindly: the opt-out branch re-checks this
// gate, so only marker-carrying opt-out runs issue the upsert. A memo
// upsert is a recorded history event, and a pre-marker replay (which
// lands in the same off branch without carrying the marker) would wedge
// issuing one its history does not hold.
const tinyPlanReviewChangeID = "tiny-plan-review"

func tinyPlanReviewEnabled(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, tinyPlanReviewChangeID, workflow.DefaultVersion, 1) == 1
}

// tinyPlanReviewLapsChangeID gates the plan-review phase's counter-loop
// shape (up to maxTinyPlanReviewLaps revise-and-re-review laps) behind
// its own version marker, for the same replay reason as
// tinyPlanReviewChangeID: on a non-converging plan the loop issues more
// tiny-plan-reask and reviewer rounds than the single-lap shape
// pre-marker history recorded, so a run whose history was recorded
// before this marker and replayed by an upgraded worker would wedge
// issuing commands its history does not hold. Pre-marker replays keep
// the recorded single-lap unrolled behavior — one re-plan lap, park on
// the second non-approval, the recorded park text included.
// tinyPlanReviewChangeID itself is never renamed, reordered, or removed:
// recorded histories replay against it.
const tinyPlanReviewLapsChangeID = "tiny-plan-review-laps"

func tinyPlanReviewLapsEnabled(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, tinyPlanReviewLapsChangeID, workflow.DefaultVersion, 1) == 1
}

// tinyQueueValidationChangeID gates the parse queue's structural
// validation (validateTinyQueue) behind its own version marker, for the
// same replay reason as tinyParseRepairChangeID: the validation routes a
// reply pre-marker history accepted — a queue with gapped, duplicated, or
// reordered ids, or unsafe target paths — into the parse round's re-ask,
// changing which commands the workflow issues. Pre-marker replays accept
// the queue exactly as the code that recorded them did.
const tinyQueueValidationChangeID = "tiny-queue-validation"

func tinyQueueValidationEnabled(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, tinyQueueValidationChangeID, workflow.DefaultVersion, 1) == 1
}

// tinyPlanArtifactChangeID gates the tiny planner's TINY-PLAN.md artifact
// contract behind its own version marker, for the same replay reason as
// tinyPlanReviewChangeID: the contract changes which commands the plan
// phase issues (a resume continuation keyed on the artifact read) and adds
// a workflow.SideEffect read the plan phase never recorded before, so a
// run whose history was recorded before the marker and replayed by an
// upgraded worker would wedge on both. Pre-marker replays keep the round's
// terminal prose reply as the plan text and the bare-kill park, exactly as
// the code that recorded them ran.
const tinyPlanArtifactChangeID = "tiny-plan-artifact"

func tinyPlanArtifactEnabled(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, tinyPlanArtifactChangeID, workflow.DefaultVersion, 1) == 1
}

// tinyPlanArtifactLapsChangeID gates the plan-review re-plan laps'
// TINY-PLAN.md resolution behind its own version marker, for the same replay
// reason as tinyPlanArtifactChangeID: a marker-carrying lap resolves its
// re-plan round through the artifact face — a SideEffect read after every
// lap where pre-lap-marker history recorded the terminal-prose hand-off
// alone, plus the face's resume continuation and park on an absent file —
// so a run whose history was recorded before this marker and replayed by
// an upgraded worker would wedge issuing commands it does not hold.
// Pre-marker replays keep the recorded terminal-prose lap exactly as the
// code that recorded them ran.
const tinyPlanArtifactLapsChangeID = "tiny-plan-artifact-laps"

func tinyPlanArtifactLapsEnabled(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, tinyPlanArtifactLapsChangeID, workflow.DefaultVersion, 1) == 1
}

// planReview runs one plan-review round over the draft plan. The focus is
// the reviewer prompt's only copy of what was asked — the run's task plus
// the plan under judgment (the taskFocus shape) — and the planReview flag
// frames the round as a plan review: the empty diff is the phase order's
// design, the prompt's plan-verification contract replaces the NO-DIFF
// one, and the phase rule (judge the plan, write no code) rides in the
// prompt. The round keys its standing verdict under its own reviewer
// (reviewerKey.plan) so it never shares verdict state with the sub-task
// reviews this flow runs later, and freshReviews keeps every round a
// brand-new reviewer conversation.
func (r *pipelineRun) planReview(plan string) (activities.ReviewResult, error) {
	var session string // freshReviews: never read, never written
	return r.review(reviewOpts{
		focus:      fmt.Sprintf("the plan for this run. The task:\n\n%s\n\nThe plan:\n\n%s", r.input.Prompt, plan),
		role:       activities.RoleDevReview,
		session:    &session,
		planReview: true,
	})
}

// tinyPlanReaskText is the plan round's one artifact re-ask, composed
// workflow-side like the re-plan lap's prompt above: the planner delivered
// no TINY-PLAN.md, and the correction rides the same planner conversation — the
// model sees its previous work and fixes it. The plan prompt rides above
// it (the parse re-ask's own shape), so a continuation whose recorded
// conversation was lost still opens on the full contract. Not an
// overridable prompt file: the overridable vocabulary is pinned to the
// embedded prompts/*.md stems, and the plan contract itself already rides
// the plan prompt above this text.
const tinyPlanReaskText = "Your previous reply wrote no TINY-PLAN.md at the worktree root, and the plan's only delivery is that file: write the plan to TINY-PLAN.md at the worktree root now with the write tool — one complete file, structured per the output contract above. The prose afterward is narration; the workflow reads the file from disk."

// planArtifactRead is one recorded TINY-PLAN.md read: the file's text when it
// exists and carries non-blank content, and the read error's text when the
// read failed for a reason absence cannot explain (a permissions or I/O
// fault — the run fails on it rather than reading it as "no plan was
// written"). The error crosses as text because the value rides history.
type planArtifactRead struct {
	Text string `json:"text,omitempty"`
	Err  string `json:"err,omitempty"`
}

// readPlanArtifact reads TINY-PLAN.md at the worktree root — the tiny planner's
// delivery artifact (the amended tiny_plan output contract). Absence is a
// decision face, not an error: a missing or blank file reads as "" and the
// caller decides what that means (one re-ask, then the park). The read
// rides workflow.SideEffect, not an activity: a fresh execution reads the
// file once and the recorded value replays instead of re-reading a file
// the run may have since changed — workflow-side file I/O without a
// replay wedge, and no new activity class the plan phase's recorded
// histories would not hold.
func (r *pipelineRun) readPlanArtifact() (string, error) {
	var out planArtifactRead
	if err := workflow.SideEffect(r.ctx, func(ctx workflow.Context) interface{} {
		data, err := os.ReadFile(filepath.Join(r.worktree.WorktreePath, tinyPlanArtifactPath))
		switch {
		case err == nil:
			return planArtifactRead{Text: string(data)}
		case os.IsNotExist(err):
			return planArtifactRead{}
		default:
			return planArtifactRead{Err: err.Error()}
		}
	}).Get(&out); err != nil {
		return "", fmt.Errorf("read plan artifact: %w", err)
	}
	if out.Err != "" {
		return "", fmt.Errorf("read plan artifact: %s", out.Err)
	}
	if strings.TrimSpace(out.Text) == "" {
		return "", nil
	}
	return out.Text, nil
}

// planArtifact resolves the plan text from the planner's TINY-PLAN.md artifact
// (the amended tiny_plan output contract — the round's terminal prose is
// narration, not the plan). Present, the file's contents replace whatever
// the round's terminal face carried — the delivered reply and the salvage
// capture alike — and ride review and parsing unchanged. Absent — any
// ending: a delivered round, a salvaged kill, or a capture-less kill —
// exactly one resume continuation asks for the artifact (tinyPlanReaskText
// under the full plan prompt, resumed in the planner conversation); the
// terminal prose never stands in for the file. The continuation is always
// followed by a second read: the file ends the face whenever it landed —
// a no-delivery kill on the re-ask round comes back here un-parked
// (defer-armed, its salvage capture ignored) so that read can see a file
// the dying round wrote first — and only a still-missing file parks, the
// parse seat having no artifact to transcribe. A no-delivery kill folds
// into that park record; every other re-ask death fails onward, and the
// blank/thinking-bloat shape stays parked.
func (r *pipelineRun) planArtifact(planPrompt string) (string, error) {
	plan, err := r.readPlanArtifact()
	if err != nil {
		return "", err
	}
	if plan != "" {
		return plan, nil
	}
	r.logger.Warn("Planner round wrote no TINY-PLAN.md; re-asking once for the artifact")
	// Defer-armed like the opening round: the re-ask runs unflagged and
	// its canonical shape under the TINY-PLAN.md contract is "write the file,
	// then narrate" — exactly the face the two-strike no-delivery kill
	// parks. The kill must return here un-parked so the second read
	// below can see a file the round wrote before dying; the salvage arm
	// rides along because runAgent reads it before the defer (and its
	// capture is prose here too — ignored).
	var reaskCapture string
	r.noDeliverySalvage = &reaskCapture
	r.noDeliveryDefer = true
	// The stage tag is distinct from the plan-review re-plan lap's
	// "tiny-plan-reask" on purpose: two round kinds — this artifact
	// re-ask and the reviewer's re-plan — share one planner conversation,
	// and forensics (hands round-ids, park reasons) must be able to tell
	// them apart.
	_, reaskErr := r.runAgent(planPrompt+"\n\n"+tinyPlanReaskText, "tiny-plan-artifact-reask", activities.RolePlanner, &r.plannerSession)
	r.noDeliverySalvage = nil
	r.noDeliveryDefer = false
	if plan, err = r.readPlanArtifact(); err != nil {
		return "", err
	}
	if plan != "" {
		return plan, nil
	}
	if reaskErr != nil {
		if isAgentNoDelivery(reaskErr) {
			return "", r.park(fmt.Sprintf("%s — and TINY-PLAN.md is still absent: the output contract names TINY-PLAN.md at the worktree root as the plan's only delivery, and the parse seat has no artifact to transcribe", noDeliveryParkReason("tiny-plan-artifact-reask", reaskErr)))
		}
		return "", fmt.Errorf("plan artifact re-ask round: %w", reaskErr)
	}
	return "", r.park("the planner wrote no TINY-PLAN.md and the re-ask did not either — the output contract names TINY-PLAN.md at the worktree root as the plan's only delivery, and the parse seat has no artifact to transcribe")
}

// tinyPlanPlaceholderPath is tiny_parse.md's own example path. A
// transcription that echoes the placeholder instead of the plan's real
// files would aim every tiny-step at a file that does not exist; the
// queue validation rejects it outright.
const tinyPlanPlaceholderPath = "path/from/repo/root"

// validateTinyQueue is the parse queue's structural validation, against
// the approved plan's own transcription contract (tiny_parse.md). The ids
// must be 1-based, sequential, and in execution order — the plan's
// sections are numbered from 1 and the parse round is barred from adding,
// dropping, merging, splitting, or reordering sub-tasks, so an id-gapped,
// duplicated, or reordered queue is provably not a faithful transcription
// of the approved plan — and every target file must name a safe
// repo-relative path: non-empty, never absolute, never climbing out of
// the repository through a ".." element, and never the prompt's own
// placeholder. Deterministic JSON-and-string work over the parsed queue —
// safe to call from workflow code. Gated by tinyQueueValidationEnabled
// (see tinyQueueValidationChangeID).
func validateTinyQueue(subtasks []template.TinySubtask) error {
	for i, st := range subtasks {
		if st.ID != i+1 {
			return fmt.Errorf("subtask %d carries id %d — ids must be 1-based, sequential, and in execution order, transcribed from the plan's numbered sections", i+1, st.ID)
		}
		for _, p := range st.TargetFiles {
			if p == "" {
				return fmt.Errorf("subtask %d (id %d) carries an empty target file", i+1, st.ID)
			}
			if filepath.IsAbs(p) {
				return fmt.Errorf("subtask %d (id %d) target file %q is an absolute path — target files are repo-relative paths", i+1, st.ID, p)
			}
			for _, seg := range strings.Split(p, "/") {
				if seg == ".." {
					return fmt.Errorf("subtask %d (id %d) target file %q climbs out of the repository — target files stay under the repo root", i+1, st.ID, p)
				}
			}
			if p == tinyPlanPlaceholderPath {
				return fmt.Errorf("subtask %d (id %d) target file is the prompt's own placeholder %q, not a file named by the plan", i+1, st.ID, tinyPlanPlaceholderPath)
			}
		}
	}
	return nil
}

// parseTinyPlan extracts the parse round's subtask queue from its reply.
// The parse round's output contract is the raw JSON array and nothing
// else, so the parse is strict: the whole reply — whitespace trimmed, one
// wrapping markdown code fence tolerated — must unmarshal as the array.
// There is no bracket slicing: the extractor this replaces took the text
// from the first "[" through the last "]", so a stray bracketed phrase
// anywhere in surrounding prose (a "[Draft]" note) widened the slice and
// broke an otherwise valid queue; under the two-phase planner the parse
// round owns the wire format outright, so a full-string unmarshal is both
// available and stricter. Validated for the fields the loop cannot run
// without. On a failed unmarshal, two deterministic repairs are attempted
// before the error is returned — each absorbs a syntax class small
// self-hosted models emit routinely and repeat on correction, so it is
// absorbed for free and the parse round's single re-ask stays available
// for damage that actually needs the model (prose, truncation, wrong
// shape): appendImpliedClosers completes a reply whose every element was
// already fully written but whose final closing brackets were dropped,
// accepted only when the closed text re-parses in full and passes the
// validation below, and never silently — repaired reports the rescue so
// the caller warns and stamps the run memo; then stripTrailingCommas. The
// two are never composed: each runs on the original text alone, so a reply
// cut off right after a complete element plus a comma gains neither repair
// and keeps spending the re-ask (appendImpliedClosers carries the full
// rationale). repair gates the closure for replay — a history predating
// tinyParseRepairChangeID must decide the parse exactly as the code that
// recorded it did. targets gates the target-files contract the same way
// (tinyScopeChangeID): a subtask with no target files has nothing for the
// acceptance gate to enforce, so the gated-on parse rejects it into the
// parse round's re-ask, while a pre-marker replay accepts the queue exactly
// as the code that recorded it did. Pure string/JSON work —
// deterministic, so it is safe to call from workflow code.
func parseTinyPlan(text string, repair, targets bool) ([]template.TinySubtask, bool, error) {
	if s := stripCodeFence(strings.TrimSpace(text)); s != "" {
		text = s
	}
	var out []template.TinySubtask
	closed := false
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		// Only a full parse of the repaired text is accepted; anything
		// still broken keeps the original error — the re-ask quotes it,
		// so it must describe the reply the model actually wrote.
		if repair {
			if fixed := appendImpliedClosers([]byte(text)); fixed != nil && json.Unmarshal(fixed, &out) == nil {
				closed = true
			}
		}
		if !closed {
			out = nil
			if fixed := stripTrailingCommas([]byte(text)); json.Unmarshal(fixed, &out) != nil {
				return nil, false, fmt.Errorf("reply is not the required raw JSON array: %w", err)
			}
		}
	}
	if len(out) == 0 {
		return nil, false, fmt.Errorf("the JSON array is empty")
	}
	for i, st := range out {
		if st.Description == "" {
			return nil, false, fmt.Errorf("subtask %d (id %d) carries no description", i+1, st.ID)
		}
		if len(st.AcceptanceCriteria) == 0 {
			return nil, false, fmt.Errorf("subtask %d (id %d) carries no acceptance criteria", i+1, st.ID)
		}
		if targets && len(st.TargetFiles) == 0 {
			return nil, false, fmt.Errorf("subtask %d (id %d) carries no target files", i+1, st.ID)
		}
	}
	return out, closed, nil
}

// appendImpliedClosers returns b with the closing brackets its open-bracket
// depth still implies appended — "]" and "}" in reverse opening order — or
// nil when nothing may be closed. An element-less reply may never be
// closed: the gate demands at least one "{" in the reply, so a degenerate
// bracket-only fragment (the one-token "[") keeps the original parse error
// and spends the re-ask instead of closing into a fabricated empty queue
// whose failure would be misdescribed as an array the model wrote. The
// walk is string-aware exactly like
// stripTrailingCommas: a bracket inside a string literal (escapes
// included) is content and is never balanced against, and a walk that ends
// inside an unterminated string closes nothing — a reply cut off mid-value
// is a genuine truncation, and inventing the quote that ends it would
// fabricate content, the one thing this repair may not do. Mismatched
// brackets pop whatever is innermost on purpose: the closed text is
// accepted only on a full re-parse plus the caller's per-field validation,
// so wrongly nested text has no route through this repair. Deliberately
// not composed with the comma strip: the strip runs its own path on the
// original text, so a reply cut off right after a complete element plus a
// comma gains neither repair and keeps spending the re-ask — closing AND
// stripping one text would silently accept a shortened queue, the
// truncation-masking outcome the strict parse exists to prevent.
// Deterministic string/JSON work — safe to call from workflow code.
func appendImpliedClosers(b []byte) []byte {
	// Element gate: a reply with no "{" carries no subtask object to
	// complete, whatever brackets it opened — see the doc comment.
	if bytes.IndexByte(b, '{') < 0 {
		return nil
	}
	var open []byte
	inString := false
	for i := 0; i < len(b); i++ {
		if inString {
			switch b[i] {
			case '\\': // escape: the next byte is content too
				i++
			case '"':
				inString = false
			}
			continue
		}
		switch b[i] {
		case '"':
			inString = true
		case '[', '{':
			open = append(open, b[i])
		case ']', '}':
			if len(open) > 0 {
				open = open[:len(open)-1]
			}
		}
	}
	if inString || len(open) == 0 {
		return nil
	}
	closed := make([]byte, len(b), len(b)+len(open))
	copy(closed, b)
	for i := len(open) - 1; i >= 0; i-- {
		c := byte('}')
		if open[i] == '[' {
			c = ']'
		}
		closed = append(closed, c)
	}
	return closed
}

// stripTrailingCommas removes commas directly preceding a closing brace
// or bracket — JSON's one purely decorative syntax error — walking the
// bytes with string awareness: a comma inside a string literal (escapes
// included) is content and is never touched, so the repair cannot corrupt
// a value on its way to fixing the syntax. Multi-byte UTF-8 never carries
// ASCII bytes, so the byte walk is encoding-safe. Deliberately not a
// truncation repair, and the truncation-masking hole (a truncated plan
// unmarshaled as a complete queue with subtasks silently missing) stays
// closed two ways: this strip and the bracket closure (appendImpliedClosers)
// are never composed — each runs on the original text alone, so a reply
// cut off right after a complete element plus a comma ends in a comma the
// strip cannot drop (no closing bracket follows it) and gains neither
// repair — and the closure is accepted only on a full re-parse of the
// closed text plus the per-field validation, with the run memo stamped
// when it fires. Single pass, in place (w never passes i), no parse:
// deterministic, so it is safe to call from workflow code.
func stripTrailingCommas(b []byte) []byte {
	w, inString := 0, false
	for i := 0; i < len(b); i++ {
		c := b[i]
		if inString {
			b[w] = c
			w++
			switch {
			case c == '\\' && i+1 < len(b): // escape: the next byte is content too
				i++
				b[w] = b[i]
				w++
			case c == '"':
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
			b[w] = c
			w++
		case ',':
			j := i + 1
			for j < len(b) && (b[j] == ' ' || b[j] == '\t' || b[j] == '\n' || b[j] == '\r') {
				j++
			}
			if j < len(b) && (b[j] == '}' || b[j] == ']') {
				continue // drop the comma; the closing bracket copies on its own pass
			}
			b[w] = c
			w++
		default:
			b[w] = c
			w++
		}
	}
	return b[:w]
}

// stripCodeFence drops one wrapping markdown code fence from a reply: a
// leading fence line (three or more backticks, optionally followed by an
// info string such as "json") and a trailing fence line when present. The
// parse round is told to reply with the bare array, but a fence is the one
// formatting wrapper models emit anyway and it carries no information —
// trimming it keeps the strict parse from spending the round's only
// re-ask on decoration. Any other prose stays and fails the parse. A
// fenced reply always spans lines, so a single-line reply is returned
// unchanged — ponytail: a single-line fence-plus-array ("```json [...]"
// with no newline) is the one shape this line-based strip cannot see, so
// such a reply spends the parse round's re-ask on its fence.
func stripCodeFence(s string) string {
	first, rest, found := strings.Cut(s, "\n")
	if !found || !strings.HasPrefix(strings.TrimLeft(first, " \t"), "```") {
		return s
	}
	lines := strings.Split(strings.TrimRight(rest, "\n"), "\n")
	if last := len(lines) - 1; strings.HasPrefix(strings.TrimLeft(lines[last], " \t"), "```") {
		lines = lines[:last]
	}
	return strings.Join(lines, "\n")
}
