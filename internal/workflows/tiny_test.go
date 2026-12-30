package workflows

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/daedalus-garage/wings/internal/activities"
	"github.com/daedalus-garage/wings/internal/config"
	"github.com/daedalus-garage/wings/internal/template"
)

// twoSubtaskProsePlan is a well-formed plan round reply: the prose plan the
// planner's pure-generation round emits, which the parse round transcribes.
const twoSubtaskProsePlan = "Sub-task 1 (implement, adder.go): add the adder — Add(2,2) returns 4.\nSub-task 2 (implement, mul.go): multiply the adder — Mul(3,2) returns 6."

// twoSubtaskPlan is a well-formed parse round reply: two atomic sub-tasks
// transcribed from that plan, the second building on the first.
const twoSubtaskPlan = `[{"id":1,"type":"implement","target_files":["adder.go"],"description":"add the adder","acceptance_criteria":["adder.go defines Add","Add(2,2) returns 4"]},{"id":2,"type":"implement","target_files":["mul.go"],"description":"multiply the adder","acceptance_criteria":["mul.go defines Mul","Mul(3,2) returns 6"]}]`

// stubTinyRun wires the shared happy-path defaults for a tiny run: a
// worktree, green-discovered suite, an in-scope write-scope gate, finalize,
// and cleanup. Tests script the recorders they care about — a violating
// scope result is `scope.res` set after the stub.
func stubTinyRun(t *testing.T) (*testsuite.TestWorkflowEnvironment, *agentRecorder, *reviewerRecorder, *suiteRecorder, *scopeRecorder) {
	t.Helper()
	env := newTestEnv(t)
	// The stub worktree is a real per-test directory: the plan-artifact
	// face reads TINY-PLAN.md under it via a workflow.SideEffect, so the path
	// must exist on disk and stay test-scoped (never a host path like
	// /wt/issue-42). Tests stage the artifact by writing agents.worktree.
	wt := t.TempDir()
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: wt}, nil)
	// The plan-artifact face reads TINY-PLAN.md under the worktree, so the stub
	// stages the shared prose plan as the artifact — the plan phase's
	// delivery contract. Tests pinning the missing-artifact face remove it;
	// tests asserting other plan text overwrite it before the run.
	if err := os.WriteFile(filepath.Join(wt, "TINY-PLAN.md"), []byte(twoSubtaskProsePlan), 0o600); err != nil {
		t.Fatalf("write TINY-PLAN.md: %v", err)
	}
	agents := &agentRecorder{env: env, worktree: wt}
	agents.record()
	reviews := &reviewerRecorder{env: env}
	reviews.record()
	_, suites := stubTestPhase(env)
	scope := &scopeRecorder{env: env}
	scope.record()
	commitRecorderFor(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	return env, agents, reviews, suites, scope
}

// commitRecorders maps each test environment to its acceptance-commit
// recorder — the same per-env handout probeRecorderFor uses, so tests
// asserting the tiny acceptance-commit dispatch reach the recorder
// stubTinyRun installed without changing the stub's signature.
var commitRecorders sync.Map // map[*testsuite.TestWorkflowEnvironment]*commitRecorder

// commitRecorder captures every CommitAcceptedWorkActivity dispatch — the
// tiny flow's per-sub-task acceptance commit — and answers the recorded
// head a real commit would return. Every completing tiny run dispatches it
// once per accepted sub-task (marker-gated), so the stub rides stubTinyRun.
// Maybe: park paths never reach an acceptance commit, and the dispatch
// counts live in the tests' explicit len(inputs) assertions.
type commitRecorder struct {
	env    *testsuite.TestWorkflowEnvironment
	inputs []activities.CommitAcceptedWorkInput
}

func (r *commitRecorder) record() {
	r.env.OnActivity(activities.CommitAcceptedWorkActivity, mock.Anything, mock.Anything).Maybe().
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.CommitAcceptedWorkInput); ok {
					r.inputs = append(r.inputs, in)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.CommitAcceptedWorkInput) (string, error) {
			return "stubhead111", nil
		})
}

// commitRecorderFor returns the environment's acceptance-commit recorder,
// installing the stub on first use. stubTinyRun calls it so every tiny run
// survives the acceptance points' dispatches, and scripting tests call it
// again to reach the same recorder.
func commitRecorderFor(env *testsuite.TestWorkflowEnvironment) *commitRecorder {
	if v, ok := commitRecorders.Load(env); ok {
		return v.(*commitRecorder)
	}
	r := &commitRecorder{env: env}
	commitRecorders.Store(env, r)
	r.record()
	return r
}

// TestParseTinyPlan pins the parse round's reply contract: strict — the
// whole reply, whitespace trimmed and one wrapping markdown code fence
// dropped, must unmarshal as the raw TinySubtask JSON array. There is no
// bracket slicing, so an array wrapped in prose is rejected (the parse
// round owns the wire format outright); an empty array, a reply without an
// array, malformed JSON, and a sub-task missing its description or
// acceptance criteria are all rejected too, because the atomic loop cannot
// run without them. Two syntax classes are repaired deterministically
// before the reply costs its re-ask: a comma directly before a closing
// bracket is stripped, and a reply whose every element was already
// complete but whose final closers were dropped is closed — accepted only
// when the closed text re-parses in full and passes the per-field
// validation, and reported through the repaired flag so the caller can
// stamp the run (the comma strip is never reported; only the closure rides
// the run memo). String content is untouched by both, a reply cut off
// mid-value is never closed (inventing the quote would fabricate content),
// an element-less reply is never closed either (a bracket-only fragment
// keeps its parse error instead of closing into a fabricated empty queue),
// the two repairs are never composed, and a failure after repair still
// reports the error for the reply as written. The flag's gate side is
// pinned in TestParseTinyPlanRepairGate.
func TestParseTinyPlan(t *testing.T) {
	valid := twoSubtaskPlan
	for _, c := range []struct {
		name     string
		text     string
		wantN    int
		wantErr  string
		wantDesc string
		repaired bool
	}{{
		name:  "raw array",
		text:  valid,
		wantN: 2,
	}, {
		name:  "array in a wrapping code fence",
		text:  "```json\n" + valid + "\n```\n",
		wantN: 2,
	}, {
		// A fence is the one formatting wrapper tolerated; a missing closer
		// still strips (the leading fence line is enough).
		name:  "array under an unclosed fence",
		text:  "```json\n" + valid,
		wantN: 2,
	}, {
		// The old extractor took the text from the first "[" through the
		// last "]", so prose around the array parsed; the strict parse
		// rejects it.
		name:    "array wrapped in prose",
		text:    "Here is the plan:\n" + valid + "\nLet me know if this works!",
		wantErr: "reply is not the required raw JSON array",
	}, {
		// The deterministic trailing-comma repair: the one syntax class
		// small models emit routinely is stripped and the parse retried
		// before the reply spends its re-ask — after the last subtask, the
		// last field, inside a nested array, across a newline, and inside
		// the code fence the reply may wrap.
		name:  "trailing comma after the last subtask",
		text:  valid[:len(valid)-1] + ",]",
		wantN: 2,
	}, {
		name:  "trailing comma after the last field",
		text:  `[{"id":1,"type":"implement","target_files":["a.go"],"description":"do it","acceptance_criteria":["a.go exists"],}]`,
		wantN: 1,
	}, {
		name:  "trailing comma in a nested criteria array",
		text:  `[{"id":1,"type":"implement","target_files":["a.go"],"description":"do it","acceptance_criteria":["a.go exists","it compiles",]}]`,
		wantN: 1,
	}, {
		name: "trailing comma across a newline",
		text: `[
  {"id":1,"type":"implement","target_files":["a.go"],"description":"do it","acceptance_criteria":["a.go exists"]},
]`,
		wantN: 1,
	}, {
		name:  "trailing comma inside a code fence",
		text:  "```json\n" + `[{"id":1,"type":"implement","target_files":["a.go"],"description":"do it","acceptance_criteria":["a.go exists"]},]` + "\n```",
		wantN: 1,
	}, {
		// A comma inside a string literal is content, never a repair
		// candidate: the value must survive the strip byte-exact — a naive
		// byte sweep would silently rewrite it to "fix a] bug".
		name:     "comma inside a string survives the repair",
		text:     `[{"id":1,"type":"implement","target_files":["a.go"],"description":"fix a,] bug","acceptance_criteria":["a.go exists"],}]`,
		wantN:    1,
		wantDesc: "fix a,] bug",
	}, {
		// Escaped quotes keep the scanner inside the string: the in-string
		// comma after one stays and the value round-trips exactly — a
		// quote-toggle scanner would leave the string at the escape and
		// strip that comma, silently rewriting the description.
		name:     "escaped quotes keep string state during the repair",
		text:     `[{"id":1,"type":"implement","target_files":["a.go"],"description":"say \"a,] ok","acceptance_criteria":["a.go exists"],}]`,
		wantN:    1,
		wantDesc: `say "a,] ok`,
	}, {
		// The deterministic bracket-closure repair: a reply whose every
		// element was complete but whose final closers were dropped is
		// closed and accepted on the full re-parse, with repaired
		// reporting the rescue (the caller warns and stamps the run
		// memo). The motivating shape: the whole queue present, only the
		// array's final "]" missing.
		name:     "missing final bracket closes",
		text:     valid[:len(valid)-1],
		wantN:    2,
		repaired: true,
	}, {
		// Closers append in reverse opening order: an element cut right
		// after its last field's array still needs "}" and then "]".
		name:     "missing closers after the last field close",
		text:     `[{"id":1,"type":"implement","target_files":["a.go"],"description":"do it","acceptance_criteria":["a.go exists"]`,
		wantN:    1,
		repaired: true,
	}, {
		// Brackets inside string literals are content and are never
		// balanced against — the walk is string-aware exactly like the
		// comma strip, so a description full of brackets closes to a
		// queue carrying it byte-exact.
		name:     "brackets inside a string never balance the walk",
		text:     `[{"id":1,"type":"implement","target_files":["a.go"],"description":"fix {the} [bug]","acceptance_criteria":["a.go exists"]`,
		wantN:    1,
		wantDesc: "fix {the} [bug]",
		repaired: true,
	}, {
		// A walk that ends inside an unterminated string closes nothing:
		// a reply cut off mid-value is genuine truncation, and inventing
		// the quote that ends it would fabricate content — the one thing
		// the closure may not do.
		name:    "unterminated string closes nothing",
		text:    `[{"id":1,"type":"implement","target_files":["a.go"],"description":"cut off`,
		wantErr: "reply is not the required raw JSON array",
	}, {
		// The element gate on the closure: a reply carrying no subtask
		// object — the degenerate one-token "[" a starved round emits —
		// is never closed into a fabricated "[]", whose "empty array"
		// failure would misdescribe a queue the model never wrote. The
		// original parse error stands and the re-ask is spent instead.
		name:    "bracket-only fragment closes nothing",
		text:    "[",
		wantErr: "reply is not the required raw JSON array",
	}, {
		// The repairs are never composed: this element was cut off right
		// after a dangling field comma, so its closure only parses
		// together with the comma strip — closing AND stripping one text
		// would silently accept a complete-looking queue, the
		// truncation-masking outcome the strict parse exists to prevent.
		// The reply keeps failing and spends the re-ask.
		name:    "closure and comma strip are never composed",
		text:    `[{"id":1,"type":"implement","target_files":["a.go"],"description":"do it","acceptance_criteria":["a.go exists"],`,
		wantErr: "reply is not the required raw JSON array",
	}, {
		// The closure never bypasses validation: closed text is held to
		// the same per-field contract, so an element whose criteria
		// array closes empty is rejected like any other.
		name:    "closed subtask still validated",
		text:    `[{"id":1,"type":"implement","target_files":["a.go"],"description":"do it","acceptance_criteria":[`,
		wantErr: "carries no acceptance criteria",
	}, {
		// Deliberately not a truncation repair, from either direction:
		// this reply was cut off right after a complete element plus a
		// comma. The closure walk finds the array still open and appends
		// its "]", but the closed text (",]") fails the full re-parse —
		// and the repairs never compose — so the reply still fails and
		// spends the re-ask instead of unmarshaling a shortened queue as
		// complete.
		name:    "truncated reply is not auto-closed",
		text:    `[{"id":1,"type":"implement","target_files":["a.go"],"description":"do it","acceptance_criteria":["a.go exists"]},`,
		wantErr: "reply is not the required raw JSON array",
	}, {
		// The error the re-ask quotes must describe the reply as written:
		// a failure after the strip keeps the original unmarshal error
		// (']' after the comma), not the repaired text's ('H' in the prose).
		name:    "repair failure keeps the original error",
		text:    valid[:len(valid)-1] + ",]\nHope this helps!",
		wantErr: "invalid character ']'",
	}, {
		// The repair never skips validation: a stripped-down empty object
		// still needs the fields the atomic loop cannot run without.
		name:    "repaired subtask still validated",
		text:    `[{"id":1,}]`,
		wantErr: "carries no description",
	}, {
		// ponytail ceiling of the line-based fence strip (tiny.go): a
		// single-line fence-plus-array is invisible to it and spends the
		// parse round's re-ask.
		name:    "single-line fence and array",
		text:    "```json " + valid,
		wantErr: "reply is not the required raw JSON array",
	}, {
		name:    "no array",
		text:    "I cannot plan this task, sorry.",
		wantErr: "reply is not the required raw JSON array",
	}, {
		name:    "empty array",
		text:    "[]",
		wantErr: "empty",
	}, {
		name:    "malformed JSON",
		text:    `[{"id": 1, "description": }]`,
		wantErr: "invalid character",
	}, {
		name:    "subtask without description",
		text:    `[{"id":1,"acceptance_criteria":["c1"]}]`,
		wantErr: "carries no description",
	}, {
		name:    "subtask without acceptance criteria",
		text:    `[{"id":1,"description":"do it"}]`,
		wantErr: "carries no acceptance criteria",
	}, {
		// The acceptance gate enforces the declared scope, so a subtask
		// with nothing declared for it cannot run: the missing field and
		// the explicit empty array both reject into the parse round's
		// re-ask (the gate side is pinned in TestParseTinyPlanTargetGate).
		name:    "subtask without target files",
		text:    `[{"id":1,"type":"implement","description":"do it","acceptance_criteria":["a.go exists"]}]`,
		wantErr: "carries no target files",
	}, {
		name:    "subtask with empty target files",
		text:    `[{"id":1,"type":"implement","target_files":[],"description":"do it","acceptance_criteria":["a.go exists"]}]`,
		wantErr: "carries no target files",
	}} {
		t.Run(c.name, func(t *testing.T) {
			got, repaired, err := parseTinyPlan(c.text, true, true)
			if c.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), c.wantErr) {
					t.Fatalf("parseTinyPlan(%q) err = %v, want it to contain %q", c.text, err, c.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseTinyPlan(%q): %v", c.text, err)
			}
			if repaired != c.repaired {
				t.Fatalf("parsed with repaired = %v, want %v (only the bracket closure reports a repair, never the comma strip)", repaired, c.repaired)
			}
			if len(got) != c.wantN {
				t.Fatalf("parsed %d subtasks, want %d", len(got), c.wantN)
			}
			if c.wantDesc != "" && got[0].Description != c.wantDesc {
				t.Fatalf("parsed description = %q, want %q (the repair must not touch string content)", got[0].Description, c.wantDesc)
			}
		})
	}
	if got, _, err := parseTinyPlan(valid, true, true); err != nil || got[1].Description != "multiply the adder" ||
		len(got[1].AcceptanceCriteria) != 2 || got[1].TargetFiles[0] != "mul.go" {
		t.Errorf("parseTinyPlan fields = %+v (err %v), want the wire schema's named fields carried through", got, err)
	}
}

// TestParseTinyPlanRepairGate pins the replay gate around the closure
// repair: the workflow passes its GetVersion marker as parseTinyPlan's
// repair flag, so the false side must decide exactly as the code that
// recorded pre-marker history did — the closure is off (a missing-closer
// reply fails and spends the re-ask), while the comma strip predates the
// marker and stays on, repairing without reporting a repair (only the
// closure is ever reported; the run memo rides that report alone). Both
// markers off: targets=false beside repair=false is the full pre-marker
// parse.
func TestParseTinyPlanRepairGate(t *testing.T) {
	closable := twoSubtaskPlan[:len(twoSubtaskPlan)-1] // every element complete, the final "]" dropped
	if _, repaired, err := parseTinyPlan(closable, false, false); err == nil || repaired {
		t.Errorf("parseTinyPlan(closable reply, repair=false) = repaired %v, err %v, want the gated-off closure to reject the reply", repaired, err)
	}
	got, repaired, err := parseTinyPlan(closable+",]", false, false)
	if err != nil || repaired || len(got) != 2 {
		t.Errorf("parseTinyPlan(trailing-comma reply, repair=false) = (%d subtasks, repaired %v, err %v), want the ungated comma strip to repair without reporting", len(got), repaired, err)
	}
}

// TestParseTinyPlanTargetGate pins the replay gate around the target-files
// contract: parseTinyPlan's targets flag carries the tiny scope marker, so
// the false side must decide exactly as the code that recorded pre-marker
// history did — a subtask without target files was a valid queue then and
// parses there still — while the gated-on side rejects it into the parse
// round's re-ask (the acceptance gate has nothing to enforce without it).
func TestParseTinyPlanTargetGate(t *testing.T) {
	noTargets := `[{"id":1,"type":"implement","description":"do it","acceptance_criteria":["a.go exists"]}]`
	if got, _, err := parseTinyPlan(noTargets, false, false); err != nil || len(got) != 1 {
		t.Errorf("parseTinyPlan(no-targets reply, targets=false) = (%d subtasks, err %v), want the gated-off contract to accept the queue as pre-marker history recorded it", len(got), err)
	}
	if _, _, err := parseTinyPlan(noTargets, false, true); err == nil || !strings.Contains(err.Error(), "carries no target files") {
		t.Errorf("parseTinyPlan(no-targets reply, targets=true) err = %v, want the target-files rejection that spends the re-ask", err)
	}
}

// TestTinyWorkflowHappyPath pins the tiny flow's shape end to end: the plan
// round opens the planner's own conversation (RolePlanner), the parse round
// opens a fresh session of
// its own (the plan text rides its prompt verbatim, so the planner's
// exploration never inflates the parse prompt) and stays out of that
// conversation for good, each sub-task implements in the chained worker
// conversation — opened cold by the first tiny-step, which carries the
// approved plan as prompt text — while every review is a
// fresh session judged against exactly that sub-task's acceptance criteria,
// a red suite blocks approval even under an approving review (its logs ride
// the fix prompt, green logs stay out of the review prompt), each acceptance
// clears the structural write-scope gate on the sub-task's targets stacked
// on every accepted sub-task's (checked only at the acceptance point, so
// in-scope work costs no new rounds or prompts), and an accepted queue
// finalizes.
func TestTinyWorkflowHappyPath(t *testing.T) {
	env, agents, reviews, suites, scope := stubTinyRun(t)

	agents.script = []agentStep{
		{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
		{result: activities.AgentRunResult{Text: twoSubtaskPlan, SessionID: "dev-2"}},
		{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
		{result: activities.AgentRunResult{Text: "fixed the failure", SessionID: "dev-4"}},
		{result: activities.AgentRunResult{Text: "fixed the shape", SessionID: "dev-5"}},
		{result: activities.AgentRunResult{Text: "step two done", SessionID: "dev-6"}},
	}
	// Round 1 approves while the suite is red (and must still loop);
	// round 2 rejects a green suite (comments-only fix prompt); round 3
	// and sub-task 2's review approve. The plan review approves up front —
	// its round is inputs[0] below, the sub-task rounds follow it.
	reviews.script = []reviewStep{
		{result: activities.ReviewResult{Approved: true}},
		{result: activities.ReviewResult{Approved: true, Comments: "verdict yes despite the red suite"}},
		{result: activities.ReviewResult{Approved: false, Comments: "the shape is wrong"}},
		{result: activities.ReviewResult{Approved: true}},
	}
	// Sub-task 2's review repeats the last verdict.
	reviews.stub = []activities.ReviewResult{{Approved: true}}
	suites.script = []suiteStep{
		// The preflight baseline runs green; sub-task 1 then needs two
		// rounds (red, green, green), sub-task 2 one (green).
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestAdd"}},
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
	}
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()

	branch, err := runTiny(t, env)
	if err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if branch != "wings/issue-42-1" {
		t.Errorf("branch = %q, want the finalize deliverable", branch)
	}

	// Worker rounds: plan, parse, step 1, fix 1, fix 2, step 2 — the
	// plan and re-plan rounds chain the planner's own conversation
	// (RolePlanner), the parse round opens a fresh session that stays out
	// of every chain, and the coding rounds chain the dev conversation
	// the first tiny-step opens cold (the plan reaches it only as prompt
	// text — never the planner's session state).
	if len(agents.inputs) != 6 {
		t.Fatalf("agent ran %d times, want 6 (plan, parse, step, fix, fix, step)", len(agents.inputs))
	}
	if got := agents.inputs[0].SessionID; got != "" {
		t.Errorf("planner SessionID = %q, want empty (the planner conversation starts cold)", got)
	}
	if got := agents.inputs[0].Role; got != activities.RolePlanner {
		t.Errorf("plan round Role = %v, want %v (the planner stage is its own role and conversation)", got, activities.RolePlanner)
	}
	if p := agents.inputs[0].Prompt; !strings.Contains(p, "implement the feature") || !strings.Contains(p, "PLANNER") {
		t.Errorf("planner prompt should carry the task through the tiny plan template, got:\n%s", p)
	}
	if got := agents.inputs[1].SessionID; got != "" {
		t.Errorf("parse round SessionID = %q, want empty (the parse round opens a fresh session — the planner's exploration must not inflate the parse prompt)", got)
	}
	if got := agents.inputs[1].Role; got != activities.RoleDev {
		t.Errorf("parse round Role = %v, want %v (the parse seat is a coding-model round)", got, activities.RoleDev)
	}
	if p := agents.inputs[1].Prompt; !strings.Contains(p, twoSubtaskProsePlan) ||
		!strings.Contains(p, "raw JSON array") || !strings.Contains(p, `"acceptance_criteria"`) {
		t.Errorf("parse prompt should carry the plan it transcribes and the JSON array contract, got:\n%s", p)
	}
	for i, wantSession := range []string{"", "dev-3", "dev-4", "dev-5"} {
		if got := agents.inputs[i+2].SessionID; got != wantSession {
			t.Errorf("worker round %d SessionID = %q, want %q (the coding rounds chain the dev conversation the first tiny-step opens cold — the planner's session is not theirs)", i+2, got, wantSession)
		}
		if got := agents.inputs[i+2].Role; got != activities.RoleDev {
			t.Errorf("worker round %d Role = %v, want %v (every coding round resolves as dev)", i+2, got, activities.RoleDev)
		}
	}
	if p := agents.inputs[2].Prompt; !strings.Contains(p, "sub-tasks 1 of 2") || !strings.Contains(p, "add the adder") ||
		!strings.Contains(p, "Add(2,2) returns 4") {
		t.Errorf("step prompt should carry sub-task 1 of 2 with its own description and criteria, got:\n%s", p)
	}
	// The approved plan rides exactly the first tiny-step's prompt — the
	// coding model's conversation opens there and inherits it; the second
	// sub-task's prompt must not re-carry the plan (its conversation
	// already holds it from the first prompt).
	if p := agents.inputs[2].Prompt; !strings.Contains(p, twoSubtaskProsePlan) {
		t.Errorf("first step prompt should carry the approved plan as context (the planner session is not shared), got:\n%s", p)
	}
	if p := agents.inputs[5].Prompt; strings.Contains(p, twoSubtaskProsePlan) {
		t.Errorf("second step prompt should not re-carry the plan (the first tiny-step's prompt already put it in the dev conversation), got:\n%s", p)
	}
	if p := agents.inputs[3].Prompt; !strings.Contains(p, "--- FAIL: TestAdd") ||
		strings.Contains(p, "Reviewer comments") {
		t.Errorf("fix prompt for a red-suite round should carry the failing logs and no reviewer comments (the round approved), got:\n%s", p)
	}
	if p := agents.inputs[4].Prompt; !strings.Contains(p, "the shape is wrong") || strings.Contains(p, "--- FAIL: TestAdd") {
		t.Errorf("fix prompt for a green-suite round should carry only the reviewer comments, got:\n%s", p)
	}
	if p := agents.inputs[5].Prompt; !strings.Contains(p, "sub-tasks 2 of 2") || !strings.Contains(p, "multiply the adder") {
		t.Errorf("step 2 prompt should carry sub-task 2 of 2, got:\n%s", p)
	}

	// Reviews: the plan review first, then one fresh session per sub-task
	// round, judged against exactly the current sub-task's criteria; red
	// logs travel, green logs stay out.
	// Role: the plan review and every sub-task but the last review as the
	// plain reviewer; the last sub-task's reviews are the run's terminal
	// review (its worktree diff carries the whole plan's accepted work)
	// and resolve as the final-review role.
	if len(reviews.inputs) != 5 {
		t.Fatalf("reviewer ran %d times, want 5 (plan + three rounds for sub-task 1, one for sub-task 2)", len(reviews.inputs))
	}
	if !reviews.inputs[0].PlanReview {
		t.Error("plan review PlanReview = false, want the plan-verification framing flagged — without it the empty-diff guard parks every plan round")
	}
	if got := reviews.inputs[0].Focus; got != "the plan for this run. The task:\n\nimplement the feature\n\nThe plan:\n\n"+twoSubtaskProsePlan {
		t.Errorf("plan review Focus = %q, want the task and the plan under judgment", got)
	}
	if reviews.inputs[0].AcceptanceCriteria != nil {
		t.Errorf("plan review AcceptanceCriteria = %v, want nil (no sub-task criteria exist yet)", reviews.inputs[0].AcceptanceCriteria)
	}
	if reviews.inputs[1].PlanReview {
		t.Error("first sub-task review PlanReview = true, want the sub-task framing")
	}
	for i, in := range reviews.inputs {
		wantRole := activities.RoleDevReview
		if i == 4 {
			wantRole = activities.RoleFinalReview
		}
		if !in.FreshReview {
			t.Errorf("review %d FreshReview = false, want true (no review resumes another's conversation)", i)
		}
		if in.SessionID != "" {
			t.Errorf("review %d SessionID = %q, want empty (fresh review mode never resumes)", i, in.SessionID)
		}
		if in.Role != wantRole {
			t.Errorf("review %d Role = %v, want %v", i, in.Role, wantRole)
		}
	}
	planFocus := "the plan for this run. The task:\n\nimplement the feature\n\nThe plan:\n\n" + twoSubtaskProsePlan
	for i, want := range []string{
		planFocus, "subtask 1 (add the adder)", "subtask 1 (add the adder)",
		"subtask 1 (add the adder)", "subtask 2 (multiply the adder)",
	} {
		if got := reviews.inputs[i].Focus; got != want {
			t.Errorf("review %d Focus = %q, want %q", i, got, want)
		}
	}
	for i, want := range [][]string{
		nil,
		{"adder.go defines Add", "Add(2,2) returns 4"},
		{"adder.go defines Add", "Add(2,2) returns 4"},
		{"adder.go defines Add", "Add(2,2) returns 4"},
		{"mul.go defines Mul", "Mul(3,2) returns 6"},
	} {
		got := reviews.inputs[i].AcceptanceCriteria
		if want == nil {
			if got != nil {
				t.Errorf("review %d criteria = %v, want nil", i, got)
			}
			continue
		}
		if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
			t.Errorf("review %d criteria = %v, want %v (the reviewer judges exactly this sub-task)", i, got, want)
		}
	}
	if logs := reviews.inputs[1].TestLogs; !strings.Contains(logs, "--- FAIL: TestAdd") {
		t.Errorf("red round's review TestLogs = %q, want the failing suite output relayed", logs)
	}
	for i := 2; i < len(reviews.inputs); i++ {
		if logs := reviews.inputs[i].TestLogs; logs != "" {
			t.Errorf("green round's review %d TestLogs = %q, want empty (the reviewer runs the suite itself)", i, logs)
		}
	}

	if len(suites.runs) != 5 {
		t.Fatalf("suite ran %d times, want 5 (preflight + one per sub-task round)", len(suites.runs))
	}
	if got := suites.runs[0].Command; got != "go test ./..." {
		t.Errorf("suite command = %q, want the discovered command re-run per round", got)
	}

	// The write-scope gate runs exactly at each acceptance point — two
	// calls for two sub-tasks, never on the red or comment-rejected
	// rounds between them — each against the diff's scope: the sub-task's
	// own targets plus every earlier accepted sub-task's (the final check
	// carries the whole plan's union) plus the flow's own plan artifact,
	// whose delivery rides every check (tinyPlanArtifactPath). In-scope
	// work pays no new rounds or prompts: the agent, review, and suite
	// counts above are unchanged by the gate.
	if len(scope.inputs) != 2 {
		t.Fatalf("write-scope gate ran %d times, want 2 (one per acceptance point — never on a red or comment-rejected round)", len(scope.inputs))
	}
	for i, want := range [][]string{
		{"adder.go", "TINY-PLAN.md"},
		{"adder.go", "mul.go", "TINY-PLAN.md"},
	} {
		if !reflect.DeepEqual(scope.inputs[i].Allowed, want) {
			t.Errorf("scope check %d Allowed = %v, want %v (the sub-task's targets on top of every accepted sub-task's)", i, scope.inputs[i].Allowed, want)
		}
		if len(scope.inputs[i].Frozen) != 0 {
			t.Errorf("scope check %d Frozen = %v, want empty (the tiny flow declares no frozen paths)", i, scope.inputs[i].Frozen)
		}
	}
	env.AssertExpectations(t)
}

// TestTinyWorkflowParseRetry pins the parse round's one strict re-ask: a
// malformed first reply is re-asked inside the parse round's own
// conversation — the re-ask carries the parse prompt (and so the plan) with
// the failure appended, never a re-run of the planner — and a parseable
// second reply proceeds while an unparseable one parks the run.
func TestTinyWorkflowParseRetry(t *testing.T) {
	oneSubtaskQueue := `[{"id":1,"type":"implement","target_files":["a.go"],"description":"do it","acceptance_criteria":["a.go exists"]}]`
	t.Run("second reply parses", func(t *testing.T) {
		env, agents, reviews, _, _ := stubTinyRun(t)
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
			{result: activities.AgentRunResult{Text: "a chatty reply, no array in sight.", SessionID: "dev-2"}},
			{result: activities.AgentRunResult{Text: oneSubtaskQueue, SessionID: "dev-3"}},
		}
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()
		if _, err := runTiny(t, env); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if len(agents.inputs) != 4 {
			t.Fatalf("agent ran %d times, want 4 (plan, parse, re-ask, step)", len(agents.inputs))
		}
		if got := agents.inputs[2].SessionID; got != "dev-2" {
			t.Errorf("re-ask SessionID = %q, want %q (resumed in the parse round's own conversation)", got, "dev-2")
		}
		retry := agents.inputs[2].Prompt
		if !strings.Contains(retry, "could not be parsed as the required JSON array") ||
			!strings.Contains(retry, twoSubtaskProsePlan) {
			t.Errorf("re-ask prompt should carry the parse failure under the parse prompt's plan, got:\n%s", retry)
		}
		if strings.Contains(retry, "PLANNER") {
			t.Errorf("re-ask prompt = the parse round's conversation, never a planner re-run, got:\n%s", retry)
		}
		if got := agents.inputs[3].SessionID; got != "" {
			t.Errorf("worker step SessionID = %q, want empty (the step opens the coding conversation cold — the plan rides its prompt; the planner's and the parse round's sessions are both out of the chain)", got)
		}
	})
	t.Run("second reply parks", func(t *testing.T) {
		env, agents, reviews, suites, _ := stubTinyRun(t)
		garbage := activities.AgentRunResult{Text: "still just chatting."}
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
			{result: garbage}, {result: garbage},
		}
		// The plan review approves up front; the park is the parse round's.
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		err := runTinyErr(t, env)
		for _, want := range []string{ErrAwaitingMaintainer.Error(), "parse round could not produce a parseable subtask queue"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		if len(agents.inputs) != 3 {
			t.Errorf("agent ran %d times, want 3 (plan, parse, one re-ask)", len(agents.inputs))
		}
		if len(reviews.inputs) != 1 {
			t.Errorf("reviewer ran %d times, want 1 (the approved plan review — the park is the parse round's)", len(reviews.inputs))
		}
		if len(suites.runs) != 1 {
			t.Errorf("suite ran %d times, want 1 (preflight only)", len(suites.runs))
		}
	})
	t.Run("a targetless reply re-asks, and a second one parks", func(t *testing.T) {
		// The scope gate's parse contract routes through the same re-ask:
		// a reply that unmarshals fine but declares no target files spends
		// the re-ask with the specific failure quoted (the model can fix
		// exactly that), and a second one parks the run. The re-asked
		// parseTinyPlan call must carry the flag too — a retry that forgot
		// it would accept a targetless queue, whose acceptance then runs
		// the gate on an empty allowed set: a check that short-circuits
		// without an activity, silently fencing nothing.
		env, agents, reviews, suites, _ := stubTinyRun(t)
		targetless := `[{"id":1,"type":"implement","description":"do it","acceptance_criteria":["a.go exists"]}]`
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
			{result: activities.AgentRunResult{Text: targetless}},
			{result: activities.AgentRunResult{Text: targetless}},
		}
		// The plan review approves up front; the park is the parse round's.
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		err := runTinyErr(t, env)
		for _, want := range []string{
			ErrAwaitingMaintainer.Error(),
			"parse round could not produce a parseable subtask queue",
			"carries no target files",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		if len(agents.inputs) != 3 {
			t.Fatalf("agent ran %d times, want 3 (plan, parse, one re-ask — the targetless queue never ran)", len(agents.inputs))
		}
		if retry := agents.inputs[2].Prompt; !strings.Contains(retry, "carries no target files") || strings.Contains(retry, "PLANNER") {
			t.Errorf("re-ask prompt should carry the target-files failure inside the parse round's own conversation, got:\n%s", retry)
		}
		if len(reviews.inputs) != 1 {
			t.Errorf("reviewer ran %d times, want 1 (the approved plan review — the park is the parse round's)", len(reviews.inputs))
		}
		if len(suites.runs) != 1 {
			t.Errorf("suite ran %d times, want 1 (preflight only)", len(suites.runs))
		}
		// No AssertExpectations: this pin is the park shape, not the mock
		// bookkeeping (TestTinyWorkflowScopeGateParks carries the
		// expectation-audited park).
	})
}

// TestTinyWorkflowParseRepair pins the closure repair's run-level surface:
// a parse reply whose every element was complete but whose final closers
// were dropped is closed, the queue runs to finalize, and the rescue is
// stamped on the run memo (ParseQueueRepaired) — durable and run-visible,
// not just logged. The routine comma strip is not a repair and stamps
// nothing, and a pre-marker replay (GetVersion pinned to the default)
// parses with the strip alone: the same closable reply fails there and
// spends the parse round's re-ask, exactly as the history that recorded it
// did.
func TestTinyWorkflowParseRepair(t *testing.T) {
	// oneClosableQueue is the complete one-subtask queue missing only its
	// final closers — the shape the closure repair exists for.
	oneClosableQueue := `[{"id":1,"type":"implement","target_files":["a.go"],"description":"do it","acceptance_criteria":["a.go exists"]`

	t.Run("closed queue finalizes and stamps the run memo", func(t *testing.T) {
		env, agents, reviews, _, _ := stubTinyRun(t)
		env.OnUpsertMemo(map[string]interface{}{"ParseQueueRepaired": true}).Return(nil).Once()
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
			{result: activities.AgentRunResult{Text: oneClosableQueue, SessionID: "dev-2"}},
			{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
		}
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()

		branch, err := runTiny(t, env)
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if branch != "wings/issue-42-1" {
			t.Errorf("branch = %q, want the finalize deliverable", branch)
		}
		if len(agents.inputs) != 3 {
			t.Fatalf("agent ran %d times, want 3 (plan, parse, step — the closed queue needed no re-ask)", len(agents.inputs))
		}
		// The memo assertion rides AssertExpectations: exactly one stamp,
		// exactly the ParseQueueRepaired map.
		env.AssertExpectations(t)
	})

	t.Run("the comma strip is not a repair", func(t *testing.T) {
		env, agents, reviews, _, _ := stubTinyRun(t)
		env.OnUpsertMemo(map[string]interface{}{"ParseQueueRepaired": true}).Never()
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
			{result: activities.AgentRunResult{Text: oneClosableQueue + "},]", SessionID: "dev-2"}},
			{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
		}
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()

		if _, err := runTiny(t, env); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if len(agents.inputs) != 3 {
			t.Fatalf("agent ran %d times, want 3 (plan, parse, step — the comma strip absorbed the reply without a re-ask)", len(agents.inputs))
		}
		env.AssertExpectations(t)
	})

	t.Run("a pre-marker replay spends the re-ask", func(t *testing.T) {
		env, agents, reviews, _, scope := stubTinyRun(t)
		env.OnUpsertMemo(map[string]interface{}{"ParseQueueRepaired": true}).Never()
		env.OnGetVersion(tinyParseRepairChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
			// The closable reply fails the gated-off parse...
			{result: activities.AgentRunResult{Text: oneClosableQueue, SessionID: "dev-2"}},
			// ...and the correction carries the closers.
			{result: activities.AgentRunResult{Text: oneClosableQueue + "}]", SessionID: "dev-3"}},
			{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-4"}},
		}
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()

		if _, err := runTiny(t, env); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if len(agents.inputs) != 4 {
			t.Fatalf("agent ran %d times, want 4 (plan, parse, re-ask, step — the closure must not fire on a pre-marker replay)", len(agents.inputs))
		}
		if got := agents.inputs[2].SessionID; got != "dev-2" {
			t.Errorf("re-ask SessionID = %q, want %q (resumed in the parse round's own conversation)", got, "dev-2")
		}
		if retry := agents.inputs[2].Prompt; !strings.Contains(retry, "could not be parsed as the required JSON array") {
			t.Errorf("re-ask prompt should carry the parse failure, got:\n%s", retry)
		}
		if got := agents.inputs[3].SessionID; got != "" {
			t.Errorf("worker step SessionID = %q, want empty (the step opens the coding conversation cold — the plan rides its prompt; the planner's and the parse round's sessions are both out of the chain)", got)
		}
		// The two markers are independent: this replay pins only the parse
		// repair off, so the scope gate still fires at the acceptance of
		// the corrected queue.
		if len(scope.inputs) != 1 {
			t.Errorf("write-scope gate ran %d times, want 1 (the scope marker is independent of the parse-repair marker)", len(scope.inputs))
		}
		env.AssertExpectations(t)
	})
}

// TestTinyWorkflowNoSuiteParks pins the gate: tiny's every-round ground
// truth is the native suite, so a repository with no discoverable suite
// parks before any agent budget is spent.
func TestTinyWorkflowNoSuiteParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	var agentCalls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { agentCalls++ }).
		Return(activities.AgentRunResult{}, nil).Maybe()
	env.OnActivity(activities.ResolveTestCommandActivity, mock.Anything, mock.Anything).
		Return("", activities.ErrNoSuite)
	var cleanupCount int
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { cleanupCount++ }).
		Return(nil).Once()

	in := baseInput()
	in.Flow = "tiny"
	env.ExecuteWorkflow(TinyWorkflow, in)

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want a park error for a suite-less repository")
	}
	for _, want := range []string{ErrAwaitingMaintainer.Error(), "tiny requires a discoverable native test suite"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if agentCalls != 0 {
		t.Errorf("agent ran %d times, want 0 (park before any agent budget is spent)", agentCalls)
	}
	if cleanupCount != 1 {
		t.Errorf("cleanup ran %d times, want 1 (the untouched worktree is preserved for continue)", cleanupCount)
	}
	env.AssertExpectations(t)
}

// TestTinyWorkflowContinuedPreflightGate pins the gate skip through the one
// flow that consumes the gate's return value: on a validated continue tiny
// executes no baseline suite, and the resolved command still rides out of
// the skip — the run reaches its planner (never the suite-less park an
// empty command would trigger) and keeps the per-round ground truth the
// flow exists for. The feature-dev continue pins discard the return value,
// so a skip that stopped returning the command leaves them green while
// every continued tiny run parks; the count here also catches a skip that
// regressed into executing the baseline.
func TestTinyWorkflowContinuedPreflightGate(t *testing.T) {
	env, agents, reviews, suites, _ := stubTinyRun(t)

	agents.script = []agentStep{
		{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
		// The queue carries one sub-task: the loop converges after its
		// first green round and finalizes.
		{result: activities.AgentRunResult{Text: `[{"id":1,"type":"implement","target_files":["adder.go"],"description":"add the adder","acceptance_criteria":["adder.go defines Add","Add(2,2) returns 4"]}]`, SessionID: "dev-2"}},
		{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
	}
	reviews.stub = []activities.ReviewResult{{Approved: true}}
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()

	in := baseInput()
	in.Flow = "tiny"
	in.BaseBranch = "aborted/issue-42"
	in.BaselineValidated = true
	env.ExecuteWorkflow(TinyWorkflow, in)

	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if branch != "wings/issue-42-1" {
		t.Errorf("branch = %q, want the finalize deliverable", branch)
	}
	if len(agents.inputs) == 0 {
		t.Fatalf("no agent rounds ran on a validated continue — the skip must open the planner session, not park")
	}
	if p := agents.inputs[0].Prompt; !strings.Contains(p, "PLANNER") {
		t.Errorf("first agent round prompt = %q, want the planner — the skip opens the session, it does not park the run", p)
	}
	if len(suites.runs) != 1 {
		t.Errorf("suite ran %d times, want 1 (the sub-task round's ground truth alone — no baseline execution on a validated continue)", len(suites.runs))
	}
	env.AssertExpectations(t)
}

// TestTinyWorkflowReviewHaltsParks pins the maintainer-halt path: a review
// that declares the sub-task impossible as stated parks the run with the
// sub-task's identity and the reviewer's reason, instead of looping.
func TestTinyWorkflowReviewHaltsParks(t *testing.T) {
	env, agents, reviews, _, _ := stubTinyRun(t)
	agents.script = []agentStep{
		{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
		{result: activities.AgentRunResult{Text: `[{"id":1,"type":"implement","target_files":["a.go"],"description":"do it","acceptance_criteria":["a.go exists"]}]`}},
	}
	// The plan review approves up front; the halt below is the sub-task
	// review's.
	reviews.script = []reviewStep{
		{result: activities.ReviewResult{Approved: true}},
		{result: activities.ReviewResult{NeedsMaintainer: true, Comments: "the criteria contradict each other"}},
	}

	err := runTinyErr(t, env)
	for _, want := range []string{ErrAwaitingMaintainer.Error(), "tiny subtask 1 review halted the run", "the criteria contradict each other"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if len(agents.inputs) != 3 {
		t.Errorf("agent ran %d times, want 3 (plan, parse, step, no fix loop after the halt)", len(agents.inputs))
	}
	env.AssertExpectations(t)
}

// TestTinyWorkflowSubtaskRoundCapParks pins the per-sub-task convergence
// cap: a sub-task that cannot reach a green suite plus an approving review
// within maxTinyStepRounds ground-truth rounds parks the run — the suite
// and the reviewer both stay live through every round, and the counter
// counts rounds, not agent calls. The queue is a faithful transcription of
// the plan (ids 1..N, sequential — the structural validation would park an
// id-gapped queue at parse): every warm-up sub-task converges on its green
// round, and the last sub-task is the stubborn one whose red rounds hit the
// cap.
func TestTinyWorkflowSubtaskRoundCapParks(t *testing.T) {
	env, agents, reviews, suites, _ := stubTinyRun(t)
	// A seven-sub-task queue: warm-ups 1..6 converge, sub-task 7 is the
	// stubborn one.
	steps := make([]string, maxTinyStepRounds-2)
	for i := range steps {
		steps[i] = fmt.Sprintf(`{"id":%d,"type":"fix","target_files":["a.go"],"description":"warm-up %d","acceptance_criteria":["a.go compiles"]}`, i+1, i+1)
	}
	steps = append(steps, `{"id":7,"type":"fix","target_files":["a.go"],"description":"the stubborn one","acceptance_criteria":["a.go compiles"]}`)
	stubbornQueue := "[" + strings.Join(steps, ",") + "]"
	agents.script = []agentStep{
		{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
		{result: activities.AgentRunResult{Text: stubbornQueue}},
	}
	// Every round after the green preflight baseline: red suite, approving
	// review — approval must never land while the suite is red, until the
	// cap parks the run.
	reviews.stub = []activities.ReviewResult{{Approved: true}}
	// The warm-ups' ground truth is green (preflight + one converging round
	// each); the stubborn sub-task's capped rounds are all red.
	warmups := maxTinyStepRounds - 2
	script := make([]suiteStep, 1+warmups+maxTinyStepRounds)
	for i := range script {
		script[i] = suiteStep{result: activities.TestResult{Passed: i < 1+warmups, Logs: "ok"}}
	}
	for i := 1 + warmups; i < len(script); i++ {
		script[i] = suiteStep{result: activities.TestResult{Passed: false, Logs: "--- FAIL: round"}}
	}
	suites.script = script

	err := runTinyErr(t, env)
	for _, want := range []string{ErrAwaitingMaintainer.Error(), "tiny subtask 7 failed to converge", fmt.Sprintf("%d ground-truth rounds", maxTinyStepRounds), "the stubborn one"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// Suite: the green preflight, one green round per converged warm-up,
	// then the stubborn sub-task's capped red rounds.
	if len(suites.runs) != 1+warmups+maxTinyStepRounds {
		t.Errorf("suite ran %d times, want %d (preflight + one per warm-up + the capped rounds)", len(suites.runs), 1+warmups+maxTinyStepRounds)
	}
	// Reviewer: the plan review, one per warm-up round, one per capped
	// round.
	if len(reviews.inputs) != 1+warmups+maxTinyStepRounds {
		t.Errorf("reviewer ran %d times, want %d (the plan review + one per warm-up + one per capped round)", len(reviews.inputs), 1+warmups+maxTinyStepRounds)
	}
	// plan + parse + one implement per sub-task + one fix per capped round
	// including the last — the park follows the final spent fix, its output
	// never ground-truthed.
	if len(agents.inputs) != 2+(warmups+1)+maxTinyStepRounds {
		t.Errorf("agent ran %d times, want %d (plan, parse, one step per sub-task, one fix per capped round including the last)", len(agents.inputs), 2+(warmups+1)+maxTinyStepRounds)
	}
	env.AssertExpectations(t)
}

// TestTinyWorkflowScopeGateParks pins the hard write-scope gate's park: a
// worktree diff that leaves the sub-task's declared write scope parks the
// run at the acceptance point — the same point the suite and the reviewer
// just cleared — for the maintainer, with the offending paths named, and
// never spends a fix round on work the gate has already rejected. The suite
// stays in charge of ordering: a red round is never consulted (its fix loop
// runs first), so the gate only ever judges a diff that is already green
// and approved.
func TestTinyWorkflowScopeGateParks(t *testing.T) {
	violating := activities.ScopeResult{Violations: []string{"extra.go: outside this flow's allowed paths"}}
	t.Run("out-of-scope diff parks at the acceptance gate", func(t *testing.T) {
		env, agents, reviews, suites, scope := stubTinyRun(t)
		scope.res = violating
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
			{result: activities.AgentRunResult{Text: twoSubtaskPlan}},
			{result: activities.AgentRunResult{Text: "step one done"}},
		}
		// The plan review approves up front; the sub-task round's approval
		// is what admits the scope gate.
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		suites.script = []suiteStep{
			{result: activities.TestResult{Passed: true, Logs: "ok"}},
			{result: activities.TestResult{Passed: true, Logs: "ok"}},
		}

		err := runTinyErr(t, env)
		for _, want := range []string{
			ErrAwaitingMaintainer.Error(),
			"tiny subtask 1 left its write scope",
			"extra.go: outside this flow's allowed paths",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		if len(agents.inputs) != 3 {
			t.Errorf("agent ran %d times, want 3 (plan, parse, step — no fix round for work the gate has rejected)", len(agents.inputs))
		}
		if len(scope.inputs) != 1 {
			t.Errorf("write-scope gate ran %d times, want 1 (the first sub-task's acceptance)", len(scope.inputs))
		}
		if len(reviews.inputs) != 2 {
			t.Errorf("reviewer ran %d times, want 2 (plan review + the approving sub-task round)", len(reviews.inputs))
		}
		if len(suites.runs) != 2 {
			t.Errorf("suite ran %d times, want 2 (preflight + the green acceptance round)", len(suites.runs))
		}
		env.AssertExpectations(t)
	})

	t.Run("a red suite blocks ahead of the scope check", func(t *testing.T) {
		env, agents, reviews, suites, scope := stubTinyRun(t)
		scope.res = violating
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
			{result: activities.AgentRunResult{Text: twoSubtaskPlan}},
			{result: activities.AgentRunResult{Text: "step one done"}},
			{result: activities.AgentRunResult{Text: "fixed the failure"}},
		}
		// The plan review and both sub-task rounds approve — the red suite
		// is what keeps the loop running, never the reviewer.
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		suites.script = []suiteStep{
			{result: activities.TestResult{Passed: true, Logs: "ok"}},
			{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestAdd"}},
			{result: activities.TestResult{Passed: true, Logs: "ok"}},
		}

		err := runTinyErr(t, env)
		for _, want := range []string{ErrAwaitingMaintainer.Error(), "tiny subtask 1 left its write scope", "extra.go"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		if len(agents.inputs) != 4 {
			t.Errorf("agent ran %d times, want 4 (plan, parse, step, fix — the red round ran its fix loop before the gate judged)", len(agents.inputs))
		}
		if len(scope.inputs) != 1 {
			t.Errorf("write-scope gate ran %d times, want 1 (only after the green round — the red round was never consulted)", len(scope.inputs))
		}
		env.AssertExpectations(t)
	})
}

// TestTinyWorkflowScopeGateRunPolicy pins the run-level policy
// interaction: the flow's own AllowedPaths ride the final sub-task's check
// — the one whose diff carries the whole run's accepted work — as an
// additive widening of the accepted union, never a second restriction on
// the declared targets. A policy narrower than the union cannot reject a
// target, and an overlapping one is simply absorbed into it. The frozen
// policy is the other half: it rides every check unchanged, mid-plan and
// final — the gate stacks target files onto the allowed set, it never
// lifts the run's frozen paths. The flow's own plan artifact rides every
// check too (tinyPlanArtifactPath), appended after the policy. The
// recorder answers clean on both runs, so the pin is the exact allowed and
// frozen sets the activity receives: the matching itself is
// VerifyWriteScopeActivity's own tested contract.
func TestTinyWorkflowScopeGateRunPolicy(t *testing.T) {
	run := func(t *testing.T, allowedPaths []string) *scopeRecorder {
		t.Helper()
		env, agents, reviews, _, scope := stubTinyRun(t)
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
			{result: activities.AgentRunResult{Text: twoSubtaskPlan}},
			{result: activities.AgentRunResult{Text: "step one done"}},
			{result: activities.AgentRunResult{Text: "step two done"}},
		}
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()
		in := baseInput()
		in.Flow = "tiny"
		in.AllowedPaths = allowedPaths
		in.FrozenPaths = []string{".ai-jail/"}
		env.ExecuteWorkflow(TinyWorkflow, in)
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		var branch string
		if err := env.GetWorkflowResult(&branch); err != nil {
			t.Fatalf("workflow result: %v", err)
		}
		return scope
	}

	t.Run("a policy narrower than the declared targets cannot reject them", func(t *testing.T) {
		scope := run(t, []string{"adder.go"})
		if len(scope.inputs) != 2 {
			t.Fatalf("write-scope gate ran %d times, want 2", len(scope.inputs))
		}
		want := []string{"adder.go", "mul.go", "adder.go", "TINY-PLAN.md"}
		if !reflect.DeepEqual(scope.inputs[1].Allowed, want) {
			t.Errorf("final scope check Allowed = %v, want %v (accepted union plus the run's policy, appended as declared, plus the flow's plan artifact)", scope.inputs[1].Allowed, want)
		}
		for i := range scope.inputs {
			if !reflect.DeepEqual(scope.inputs[i].Frozen, []string{".ai-jail/"}) {
				t.Errorf("scope check %d Frozen = %v, want the run's frozen policy riding every check, mid-plan and final", i, scope.inputs[i].Frozen)
			}
		}
	})

	t.Run("an overlapping policy widens the final union", func(t *testing.T) {
		scope := run(t, []string{"mul.go", "docs/extra.md"})
		if len(scope.inputs) != 2 {
			t.Fatalf("write-scope gate ran %d times, want 2", len(scope.inputs))
		}
		want := []string{"adder.go", "mul.go", "mul.go", "docs/extra.md", "TINY-PLAN.md"}
		if !reflect.DeepEqual(scope.inputs[1].Allowed, want) {
			t.Errorf("final scope check Allowed = %v, want %v (the run-level paths ride only the final check)", scope.inputs[1].Allowed, want)
		}
		if !reflect.DeepEqual(scope.inputs[0].Allowed, []string{"adder.go", "TINY-PLAN.md"}) {
			t.Errorf("first scope check Allowed = %v, want %v (the run-level policy never widens a mid-plan check; the plan artifact rides every check)", scope.inputs[0].Allowed, []string{"adder.go", "TINY-PLAN.md"})
		}
	})
}

// TestTinyWorkflowScopeGateReplay pins the scope marker's replay side: a
// history recorded before the marker replays with the old parse contract —
// a queue without target files parses and runs without spending the re-ask
// — and without the acceptance gate's activity dispatch or its park. Both
// halves switch together (tinyScopeChangeID), so the one pinned marker
// covers both.
func TestTinyWorkflowScopeGateReplay(t *testing.T) {
	env, agents, reviews, suites, scope := stubTinyRun(t)
	env.OnGetVersion(tinyScopeChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	// The queue the old contract accepted: no target_files at all.
	preMarkerQueue := `[{"id":1,"type":"implement","description":"do it","acceptance_criteria":["a.go exists"]}]`
	agents.script = []agentStep{
		{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
		{result: activities.AgentRunResult{Text: preMarkerQueue}},
		{result: activities.AgentRunResult{Text: "step one done"}},
	}
	reviews.stub = []activities.ReviewResult{{Approved: true}}
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()

	branch, err := runTiny(t, env)
	if err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if branch != "wings/issue-42-1" {
		t.Errorf("branch = %q, want the finalize deliverable", branch)
	}
	if len(agents.inputs) != 3 {
		t.Errorf("agent ran %d times, want 3 (plan, parse, step — the pre-marker parse contract accepted the queue without a re-ask)", len(agents.inputs))
	}
	if len(scope.inputs) != 0 {
		t.Errorf("write-scope gate ran %d times, want 0 (a pre-marker replay never dispatches the gate's activity)", len(scope.inputs))
	}
	// The acceptance commit rides inside the scope-gate branch — part of
	// the same gated acceptance contract — so this replay never commits
	// either, though its own marker is independent and stays armed.
	if commits := commitRecorderFor(env); len(commits.inputs) != 0 {
		t.Errorf("acceptance commit dispatched %d times, want 0 (a pre-scope-marker replay never reaches the commit inside the gated branch)", len(commits.inputs))
	}
	if len(suites.runs) != 2 {
		t.Errorf("suite ran %d times, want 2 (preflight + the accepted round — the suite gate predates this marker and stays on)", len(suites.runs))
	}
	env.AssertExpectations(t)
}

// TestTinyWorkflowAcceptanceCommit pins the acceptance-commit contract
// (tinySubtaskCommitChangeID): at each sub-task's acceptance point — the
// suite green, the reviewer approved, the scope gate clean — exactly one
// commit dispatch carries the run's authorship flag and names the accepted
// sub-task, so accepted work is a durable commit the moment the loop moves
// on, before the accepted union advances. Replay safety: a history recorded
// before the marker replays without the dispatch (commands its history does
// not hold would wedge), while the scope gate's own marker stays
// independent; and a diff the gate rejects parks ahead of any commit — the
// commit rides the acceptance point, never a violating one.
func TestTinyWorkflowAcceptanceCommit(t *testing.T) {
	// acceptingRun wires the shared two-subtask happy path with the run's
	// authorship on; the subtests execute it (or its marked variant) and
	// read the recorders.
	acceptingRun := func(t *testing.T) (*testsuite.TestWorkflowEnvironment, *agentRecorder, *reviewerRecorder, *commitRecorder, *scopeRecorder) {
		t.Helper()
		env, agents, reviews, _, scope := stubTinyRun(t)
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
			{result: activities.AgentRunResult{Text: twoSubtaskPlan}},
			{result: activities.AgentRunResult{Text: "step one done"}},
			{result: activities.AgentRunResult{Text: "step two done"}},
		}
		// The plan review approves up front; the sub-task rounds repeat it.
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		return env, agents, reviews, commitRecorderFor(env), scope
	}

	t.Run("each accepted sub-task commits once at its acceptance point", func(t *testing.T) {
		env, agents, reviews, commits, scope := acceptingRun(t)
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()

		in := baseInput()
		in.Flow = "tiny"
		in.Authorship = true
		env.ExecuteWorkflow(TinyWorkflow, in)
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		var branch string
		if err := env.GetWorkflowResult(&branch); err != nil {
			t.Fatalf("workflow result: %v", err)
		}
		if branch != "wings/issue-42-1" {
			t.Errorf("branch = %q, want the finalize deliverable", branch)
		}
		if len(commits.inputs) != 2 {
			t.Fatalf("acceptance commit dispatched %d times, want 2 (exactly one per accepted sub-task)", len(commits.inputs))
		}
		for i, want := range []activities.CommitAcceptedWorkInput{
			{WorktreePath: agents.worktree, Authorship: true, Message: "wings: tiny subtask 1 accepted"},
			{WorktreePath: agents.worktree, Authorship: true, Message: "wings: tiny subtask 2 accepted"},
		} {
			if commits.inputs[i] != want {
				t.Errorf("acceptance commit %d = %+v, want %+v (the run's worktree, the wings authorship flag, the sub-task-naming message)", i, commits.inputs[i], want)
			}
		}
		// The commit rode behind each acceptance's scope gate: two checks,
		// one commit each, in the same order.
		if len(scope.inputs) != 2 {
			t.Errorf("write-scope gate ran %d times, want 2 (the commit dispatches only at the acceptance points the gate cleared)", len(scope.inputs))
		}
		// The empty-diff detector's base (ReviewInput.BaseHead) follows the
		// sanctioned commits: reviews before the first acceptance carry the
		// recorded base (empty here — the stub records none), the review
		// after it carries the commit's returned HEAD.
		if len(reviews.inputs) != 3 {
			t.Fatalf("reviewer ran %d times, want 3 (plan + one per sub-task)", len(reviews.inputs))
		}
		if got := reviews.inputs[1].BaseHead; got != "" {
			t.Errorf("first sub-task review BaseHead = %q, want the recorded base — its commit had not fired yet (the review clears the acceptance)", got)
		}
		if got := reviews.inputs[2].BaseHead; got != "stubhead111" {
			t.Errorf("second sub-task review BaseHead = %q, want the first acceptance commit's HEAD (the detector's base advances with the sanctioned commit)", got)
		}
		env.AssertExpectations(t)
	})

	t.Run("a pre-marker replay never commits", func(t *testing.T) {
		env, _, _, commits, scope := acceptingRun(t)
		env.OnGetVersion(tinySubtaskCommitChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()

		in := baseInput()
		in.Flow = "tiny"
		in.Authorship = true
		env.ExecuteWorkflow(TinyWorkflow, in)
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if len(commits.inputs) != 0 {
			t.Errorf("acceptance commit dispatched %d times, want 0 (a pre-marker replay accepts exactly as the history recorded it — no commit commands)", len(commits.inputs))
		}
		// The markers are independent: this replay pins only the commit
		// marker off, so the scope gate still fires at both acceptances.
		if len(scope.inputs) != 2 {
			t.Errorf("write-scope gate ran %d times, want 2 (the scope marker is independent of the acceptance-commit marker)", len(scope.inputs))
		}
		env.AssertExpectations(t)
	})

	t.Run("a scope-violating acceptance never commits", func(t *testing.T) {
		env, _, _, commits, scope := acceptingRun(t)
		scope.res = activities.ScopeResult{Violations: []string{"extra.go: outside this flow's allowed paths"}}

		in := baseInput()
		in.Flow = "tiny"
		in.Authorship = true
		env.ExecuteWorkflow(TinyWorkflow, in)
		err := env.GetWorkflowError()
		for _, want := range []string{ErrAwaitingMaintainer.Error(), "tiny subtask 1 left its write scope", "extra.go: outside this flow's allowed paths"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		if len(scope.inputs) != 1 {
			t.Errorf("write-scope gate ran %d times, want 1 (the park is the first sub-task's acceptance check)", len(scope.inputs))
		}
		if len(commits.inputs) != 0 {
			t.Errorf("acceptance commit dispatched %d times, want 0 — the commit rides the acceptance point behind the gate, and this diff never cleared it", len(commits.inputs))
		}
		env.AssertExpectations(t)
	})
}

// TestTinyWorkflowScopeGatePlanArtifact pins the plan-artifact exemption at
// the workflow seam (tinyPlanArtifactPath): the planner writes TINY-PLAN.md
// into the same worktree every sub-task's gate checks — untracked, no
// sub-task's target, not in the run's AllowedPaths — so the flow's own
// delivery rode every check's allowed set or the gate parked the run
// deterministically from the first acceptance on (dino-tiny-bootstrap). The
// REAL VerifyWriteScopeActivity judges these runs against a real git
// fixture worktree, never a stub verdict: a diff of exactly the plan
// artifact plus the in-scope targets completes, and an out-of-scope extra
// file in the same worktree still parks with the existing reason text.
func TestTinyWorkflowScopeGatePlanArtifact(t *testing.T) {
	// realScopeRun wires the two-subtask happy path against a real git
	// fixture worktree whose untracked diff is exactly the planner's
	// TINY-PLAN.md plus the first sub-task's target — the incident's face —
	// plus any extra files the caller stages. The scope recorder forwards
	// to the real activity, so the run parks or completes on the gate's own
	// judgment. The workflow is not executed here: the subtests control the
	// terminal outcome (finalize rides the completing one).
	realScopeRun := func(t *testing.T, extra map[string]string) (*testsuite.TestWorkflowEnvironment, *scopeRecorder) {
		t.Helper()
		repo := tinyScopeFixtureRepo(t, map[string]string{"README.md": "base\n"})
		// The planner's delivery and the sub-task's new target land as
		// untracked files, exactly as the plan contract and a first
		// implementation round leave them.
		files := map[string]string{
			"TINY-PLAN.md": twoSubtaskProsePlan,
			"adder.go":     "package main\n",
		}
		for name, content := range extra {
			files[name] = content
		}
		for name, content := range files {
			if err := os.WriteFile(filepath.Join(repo, name), []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		env := newTestEnv(t)
		env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
			Return(activities.WorktreeOutput{WorktreePath: repo}, nil)
		agents := &agentRecorder{env: env, worktree: repo}
		agents.record()
		reviews := &reviewerRecorder{env: env}
		reviews.record()
		stubTestPhase(env)
		scope := &scopeRecorder{env: env}
		scope.recordReal()
		commitRecorderFor(env)
		env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
			{result: activities.AgentRunResult{Text: twoSubtaskPlan}},
			{result: activities.AgentRunResult{Text: "step one done"}},
			{result: activities.AgentRunResult{Text: "step two done"}},
		}
		// The plan review approves up front; the sub-task rounds repeat it.
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		return env, scope
	}

	t.Run("the plan artifact rides the allowed set and the acceptance does not park", func(t *testing.T) {
		env, scope := realScopeRun(t, nil)
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()
		env.ExecuteWorkflow(TinyWorkflow, baseInputWithFlow())
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		var branch string
		if err := env.GetWorkflowResult(&branch); err != nil {
			t.Fatalf("workflow result: %v", err)
		}
		if branch != "wings/issue-42-1" {
			t.Errorf("branch = %q, want the finalize deliverable — the run must reach finalize, not park on its own plan artifact", branch)
		}
		if len(scope.inputs) != 2 {
			t.Fatalf("write-scope gate ran %d times, want 2 (one per acceptance point)", len(scope.inputs))
		}
		// The real gate judged the real diff, so the pin is the allowed set
		// it received: the sub-task's targets stacked on the accepted
		// union, with the plan artifact riding every check.
		for i, want := range [][]string{
			{"adder.go", "TINY-PLAN.md"},
			{"adder.go", "mul.go", "TINY-PLAN.md"},
		} {
			if !reflect.DeepEqual(scope.inputs[i].Allowed, want) {
				t.Errorf("scope check %d Allowed = %v, want %v (the flow's own plan artifact rides every check)", i, scope.inputs[i].Allowed, want)
			}
		}
		env.AssertExpectations(t)
	})

	t.Run("an out-of-scope extra file still parks with the existing reason", func(t *testing.T) {
		env, scope := realScopeRun(t, map[string]string{"extra.go": "package main\n"})
		env.ExecuteWorkflow(TinyWorkflow, baseInputWithFlow())
		err := env.GetWorkflowError()
		for _, want := range []string{
			ErrAwaitingMaintainer.Error(),
			"tiny subtask 1 left its write scope",
			"extra.go: outside this flow's allowed paths",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		if len(scope.inputs) != 1 {
			t.Errorf("write-scope gate ran %d times, want 1 (the park is the first sub-task's acceptance check)", len(scope.inputs))
		}
		env.AssertExpectations(t)
	})
}

// tinyScopeFixtureRepo turns a temp dir into a git repository with one
// base commit carrying the given files — the worktree-shaped fixture the
// real write-scope gate diffs against in the workflow-level pins.
func tinyScopeFixtureRepo(t *testing.T, files map[string]string) string {
	t.Helper()
	repo := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repo}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	git("init", "-q")
	for name, content := range files {
		p := filepath.Join(repo, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	git("add", "-A")
	git("-c", "user.name=wings", "-c", "user.email=wings@local", "commit", "-q", "-m", "base")
	return repo
}

// baseInputWithFlow is the tiny run's base input — baseInput's flow set —
// for tests that execute TinyWorkflow without further overrides.
func baseInputWithFlow() PipelineInput {
	in := baseInput()
	in.Flow = "tiny"
	return in
}

// TestTinyWorkflowParkNamesPreservedBranch pins park durability's surfacing
// (Q1 ruling A): cleanup always runs after a park, and its
// preserveAbortedWork snapshot carries the worktree onto the per-issue
// aborted/ branch — so the park reason, the one record the operator reads,
// must name that branch and never read as work loss. The park here is the
// incident's: a green suite and an approving review, then the write-scope
// gate's verdict — and the record names aborted/tiny-issue-42, the
// flow-scoped branch the deferred cleanup commits the worktree onto.
func TestTinyWorkflowParkNamesPreservedBranch(t *testing.T) {
	env, agents, reviews, suites, scope := stubTinyRun(t)
	scope.res = activities.ScopeResult{Violations: []string{"extra.go: outside this flow's allowed paths"}}
	agents.script = []agentStep{
		{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
		{result: activities.AgentRunResult{Text: twoSubtaskPlan}},
		{result: activities.AgentRunResult{Text: "step one done"}},
	}
	// The plan review approves up front; the sub-task round's approval is
	// what admits the scope gate.
	reviews.stub = []activities.ReviewResult{{Approved: true}}
	suites.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
	}

	err := runTinyErr(t, env)
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"tiny subtask 1 left its write scope",
		"extra.go: outside this flow's allowed paths",
		"Work preserved on branch aborted/tiny-issue-42",
		"`wings continue` restarts from it",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if len(agents.inputs) != 3 {
		t.Errorf("agent ran %d times, want 3 (plan, parse, step — the park rides the acceptance gate)", len(agents.inputs))
	}
	if len(scope.inputs) != 1 {
		t.Errorf("write-scope gate ran %d times, want 1", len(scope.inputs))
	}
	// The same record that names the park reason also promises the snapshot:
	// the deferred cleanup dispatch is the preserveAbortedWork trigger.
	env.AssertExpectations(t)
}

// TestValidateTinyQueue pins the parse queue's structural validation,
// gated on by default: the ids must be 1-based, sequential, and in
// execution order (a gapped, duplicated, reordered, or zero-based queue is
// provably not a transcription of the plan's numbered sections), and every
// target file must name a safe repo-relative path — non-empty, never
// absolute, never climbing out through a ".." element, and never the parse
// prompt's own placeholder. A valid queue passes untouched, and only the
// exact ".." segment counts as a climb.
func TestValidateTinyQueue(t *testing.T) {
	mk := func(ids []int, targets ...string) []template.TinySubtask {
		queue := make([]template.TinySubtask, len(ids))
		for i, id := range ids {
			queue[i] = template.TinySubtask{
				ID:                 id,
				Type:               "implement",
				TargetFiles:        targets,
				Description:        "do it",
				AcceptanceCriteria: []string{"a.go exists"},
			}
		}
		return queue
	}
	if err := validateTinyQueue(mk([]int{1, 2}, "adder.go")); err != nil {
		t.Fatalf("validateTinyQueue(valid) = %v, want nil", err)
	}
	for _, c := range []struct {
		name    string
		ids     []int
		targets []string
		wantErr string
	}{
		{"an id gap", []int{1, 3}, []string{"a.go"}, "subtask 2 carries id 3"},
		{"an id starting at zero", []int{0}, []string{"a.go"}, "subtask 1 carries id 0"},
		{"a duplicate id", []int{1, 1}, []string{"a.go"}, "subtask 2 carries id 1"},
		{"a reordered queue", []int{2, 1}, []string{"a.go"}, "subtask 1 carries id 2"},
		{"an empty target file", []int{1}, []string{""}, "carries an empty target file"},
		{"an absolute path", []int{1}, []string{"/etc/passwd"}, "is an absolute path"},
		{"a .. climb", []int{1}, []string{"../outside.go"}, "climbs out of the repository"},
		{"a nested .. climb", []int{1}, []string{"docs/../../escape.go"}, "climbs out of the repository"},
		{"the prompt's own placeholder", []int{1}, []string{"path/from/repo/root"}, "the prompt's own placeholder"},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := validateTinyQueue(mk(c.ids, c.targets...))
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Fatalf("validateTinyQueue() error = %v, want it to contain %q", err, c.wantErr)
			}
		})
	}
	// Only the exact ".." segment is a climb: dot-carrying names are just
	// file names.
	if err := validateTinyQueue(mk([]int{1}, "a..b.go", "go../x", "path.../y")); err != nil {
		t.Errorf("validateTinyQueue(dot-carrying names) = %v, want nil", err)
	}
}

// TestTinyWorkflowPlanReview pins the plan-review phase: the approved plan
// is the only plan the parse round ever transcribes, a changes-requested
// round returns the reviewer's comments to the planner — a re-plan resumed
// in the plan conversation, so it revises its own draft, then a re-review,
// with no swift-digest carry (the worktree never changes between plan
// rounds; the re-review must dispatch). Marker-carrying runs iterate that
// revise-and-re-review lap up to maxTinyPlanReviewLaps times before the
// phase parks — the lap budget and its truthful exhaustion park are pinned
// in TestTinyWorkflowPlanReviewLaps — while a DefaultVersion replay keeps
// the recorded single-lap shape with its park text. A reviewer halt parks
// immediately at any lap, the tiny.disable_plan_review opt-out sends the
// draft straight to parsing with the skip stamped on the run memo, and a
// pre-marker replay skips the phase and stamps nothing. The planner's
// pinned hands contract rides this phase's argv: --skip-tool-check on
// exactly the plan round.
func TestTinyWorkflowPlanReview(t *testing.T) {
	oneSubtaskQueue := `[{"id":1,"type":"implement","target_files":["adder.go"],"description":"add the adder","acceptance_criteria":["adder.go defines Add","Add(2,2) returns 4"]}]`
	planFocus := "the plan for this run. The task:\n\nimplement the feature\n\nThe plan:\n\n"

	t.Run("an approved plan proceeds to parsing", func(t *testing.T) {
		env, agents, reviews, _, _ := stubTinyRun(t)
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
			{result: activities.AgentRunResult{Text: oneSubtaskQueue, SessionID: "dev-2"}},
			{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
		}
		reviews.script = []reviewStep{{result: activities.ReviewResult{Approved: true}}}
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()

		if _, err := runTiny(t, env); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if len(reviews.inputs) != 2 {
			t.Fatalf("reviewer ran %d times, want 2 (plan + sub-task)", len(reviews.inputs))
		}
		in := reviews.inputs[0]
		if !in.PlanReview {
			t.Error("plan review PlanReview = false, want the plan-verification framing flagged")
		}
		if in.Role != activities.RoleDevReview || !in.FreshReview || in.SessionID != "" {
			t.Errorf("plan review = role %v fresh %v session %q, want the fresh dev-review round", in.Role, in.FreshReview, in.SessionID)
		}
		if in.AcceptanceCriteria != nil || in.TestLogs != "" {
			t.Errorf("plan review criteria %v logs %q, want both empty (no sub-task exists yet)", in.AcceptanceCriteria, in.TestLogs)
		}
		if got := in.Focus; got != planFocus+twoSubtaskProsePlan {
			t.Errorf("plan review Focus = %q, want the task and the plan under judgment", got)
		}
		if reviews.inputs[1].PlanReview {
			t.Error("sub-task review PlanReview = true, want the sub-task framing")
		}

		// The planner's pinned hands contract: --skip-tool-check rides
		// exactly the plan round's argv; the parse and step rounds launch
		// with their existing argv.
		if !reflect.DeepEqual(agents.inputs[0].ExtraArgs, []string{"--skip-tool-check"}) {
			t.Errorf("plan round ExtraArgs = %v, want [--skip-tool-check]", agents.inputs[0].ExtraArgs)
		}
		for i := 1; i < len(agents.inputs); i++ {
			if len(agents.inputs[i].ExtraArgs) != 0 {
				t.Errorf("round %d ExtraArgs = %v, want none — the flag clears before the plan round's result is examined", i, agents.inputs[i].ExtraArgs)
			}
		}
		env.AssertExpectations(t)
	})

	t.Run("changes-requested re-plans in the plan conversation and re-reviews once", func(t *testing.T) {
		revisedPlan := "Sub-task 1 (implement, adder.go): add the adder — Add(2,2) returns 4.\nSub-task 2 (docs, README.md): document the adder."
		env, agents, reviews, _, _ := stubTinyRun(t)
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
			// The re-plan round's revision is delivered as TINY-PLAN.md — the
			// artifact face reads the file, never the lap's terminal reply.
			{result: activities.AgentRunResult{Text: revisedPlan, SessionID: "dev-1"}, artifact: revisedPlan},
			{result: activities.AgentRunResult{Text: oneSubtaskQueue, SessionID: "dev-2"}},
			{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
		}
		reviews.script = []reviewStep{
			{result: activities.ReviewResult{Approved: false, Comments: "the second sub-task is not atomic", DiffDigest: "plan-diff"}},
			{result: activities.ReviewResult{Approved: true}},
		}
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()
		// The probe answers every digest question with the plan round's own
		// digest — the swift-carry keying's input, kept armed so a carry
		// regression over plan rounds would still fire (the worktree never
		// changes between plan rounds): the re-review would be skipped and
		// the reviewer-count pin below would catch it. Plan rounds are
		// swift-excluded outright, so the probe total here is the digest
		// gate's baseline captures alone — the recorder cannot tell a
		// capture from a swift probe on the wire.
		probeRecorderFor(env).digest = "plan-diff"

		if _, err := runTiny(t, env); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if len(reviews.inputs) != 3 {
			t.Fatalf("reviewer ran %d times, want 3 (plan CR, re-review, sub-task)", len(reviews.inputs))
		}
		if !reviews.inputs[1].PlanReview {
			t.Error("re-review PlanReview = false, want the plan framing on the second round too")
		}
		if got := reviews.inputs[1].Focus; !strings.Contains(got, revisedPlan) {
			t.Errorf("re-review Focus = %q, want the revised plan under judgment", got)
		}
		// No swift probes (plan rounds iterate on the plan text, never the
		// worktree, so a digest carry could only skip the re-review) but one
		// post-suite baseline capture per suite execution: the preflight
		// baseline and the sub-task suite — two dispatches.
		if probes := probeRecorderFor(env).probes; len(probes) != 2 {
			t.Errorf("the swift digest probe dispatched %d times, want 2 — no swift probes (plan rounds are swift-excluded), but one post-suite baseline capture per suite execution (the preflight baseline and the sub-task suite)", len(probes))
		}
		if len(agents.inputs) != 4 {
			t.Fatalf("agent ran %d times, want 4 (plan, re-plan, parse, step)", len(agents.inputs))
		}
		if got := agents.inputs[1].SessionID; got != "dev-1" {
			t.Errorf("re-plan SessionID = %q, want %q (the planner revises its own draft)", got, "dev-1")
		}
		if got := agents.inputs[1].Role; got != activities.RolePlanner {
			t.Errorf("re-plan Role = %v, want %v (the re-plan rides the planner stage's role and conversation)", got, activities.RolePlanner)
		}
		t.Setenv(config.BugDirEnv, "")
		planPrompt, err := template.TinyPlan("implement the feature", "")
		if err != nil {
			t.Fatalf("build TinyPlan: %v", err)
		}
		replan := agents.inputs[1].Prompt
		if !strings.HasPrefix(replan, planPrompt) ||
			!strings.Contains(replan, "The plan reviewer returned the verdict CHANGES_REQUESTED, requesting changes:") ||
			!strings.Contains(replan, "the second sub-task is not atomic") {
			t.Errorf("re-plan prompt should carry the plan prompt with the reviewer's verdict and comments appended, got:\n%s", replan)
		}
		if p := agents.inputs[2].Prompt; !strings.Contains(p, revisedPlan) {
			t.Errorf("parse prompt should transcribe the revised (approved) plan, got:\n%s", p)
		}
		env.AssertExpectations(t)
	})

	t.Run("a DefaultVersion replay keeps the recorded single-lap shape", func(t *testing.T) {
		// The laps marker gates the counter loop: a history recorded
		// before tinyPlanReviewLapsChangeID replays against DefaultVersion
		// and must run the recorded unrolled shape — one re-plan lap, park
		// on the second non-approval, the recorded park text — or the
		// replay would wedge issuing commands its history does not hold.
		env, agents, reviews, suites, _ := stubTinyRun(t)
		env.OnGetVersion(tinyPlanReviewLapsChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
			{result: activities.AgentRunResult{Text: "a revised plan"}},
		}
		reviews.script = []reviewStep{
			{result: activities.ReviewResult{Approved: false, Comments: "not atomic"}},
			{result: activities.ReviewResult{Approved: false, Comments: "still not atomic"}},
		}

		err := runTinyErr(t, env)
		for _, want := range []string{
			ErrAwaitingMaintainer.Error(),
			"plan review could not converge after re-planning",
			"(verdict CHANGES_REQUESTED again)",
			"the task cannot be completed as stated",
			"still not atomic",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		if len(agents.inputs) != 2 {
			t.Errorf("agent ran %d times, want 2 (plan, re-plan — the recorded single-lap shape, no second lap)", len(agents.inputs))
		}
		if len(reviews.inputs) != 2 {
			t.Errorf("reviewer ran %d times, want 2 (draft, revision — a third round is not bought pre-marker)", len(reviews.inputs))
		}
		if len(suites.runs) != 1 {
			t.Errorf("suite ran %d times, want 1 (preflight only)", len(suites.runs))
		}
		env.AssertExpectations(t)
	})

	t.Run("a plan-review halt parks", func(t *testing.T) {
		env, agents, reviews, _, _ := stubTinyRun(t)
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
		}
		reviews.script = []reviewStep{
			{result: activities.ReviewResult{NeedsMaintainer: true, Comments: "the task contradicts the repository"}},
		}

		err := runTinyErr(t, env)
		for _, want := range []string{
			ErrAwaitingMaintainer.Error(),
			"plan review halted the run",
			"(verdict NEEDS_MAINTAINER)",
			"the task contradicts the repository",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		if len(agents.inputs) != 1 {
			t.Errorf("agent ran %d times, want 1 (the plan alone — nothing proceeds past a halt)", len(agents.inputs))
		}
		env.AssertExpectations(t)
	})

	t.Run("the opt-out skips the phase and stamps the run memo", func(t *testing.T) {
		env, agents, reviews, _, _ := stubTinyRun(t)
		env.OnUpsertMemo(map[string]interface{}{"PlanReviewSkipped": true}).Return(nil).Once()
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
			{result: activities.AgentRunResult{Text: oneSubtaskQueue, SessionID: "dev-2"}},
			{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
		}
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()

		in := baseInput()
		in.Flow = "tiny"
		skip := true
		in.DisablePlanReview = &skip
		env.ExecuteWorkflow(TinyWorkflow, in)
		var branch string
		if err := env.GetWorkflowResult(&branch); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if reviews.inputs[0].PlanReview {
			t.Errorf("first review PlanReview = true, want the draft plan to skip the phase entirely")
		}
		if got := reviews.inputs[0].Focus; !strings.HasPrefix(got, "subtask 1") {
			t.Errorf("first review Focus = %q, want the sub-task (no plan round ran)", got)
		}
		// The memo assertion rides AssertExpectations: exactly one stamp,
		// exactly the PlanReviewSkipped map.
		env.AssertExpectations(t)
	})

	t.Run("an explicit false keeps the review", func(t *testing.T) {
		env, agents, reviews, _, _ := stubTinyRun(t)
		env.OnUpsertMemo(map[string]interface{}{"PlanReviewSkipped": true}).Never()
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
			{result: activities.AgentRunResult{Text: oneSubtaskQueue, SessionID: "dev-2"}},
			{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
		}
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()

		in := baseInput()
		in.Flow = "tiny"
		keep := false
		in.DisablePlanReview = &keep
		env.ExecuteWorkflow(TinyWorkflow, in)
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if !reviews.inputs[0].PlanReview {
			t.Error("first review PlanReview = false, want the explicit false to keep the plan round")
		}
		env.AssertExpectations(t)
	})

	t.Run("a pre-marker replay skips the phase and stamps nothing", func(t *testing.T) {
		env, agents, reviews, _, _ := stubTinyRun(t)
		env.OnGetVersion(tinyPlanReviewChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
		env.OnUpsertMemo(map[string]interface{}{"PlanReviewSkipped": true}).Never()
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
			{result: activities.AgentRunResult{Text: oneSubtaskQueue, SessionID: "dev-2"}},
			{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
		}
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()

		if _, err := runTiny(t, env); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if reviews.inputs[0].PlanReview {
			t.Error("first review PlanReview = true, want a pre-marker replay to parse the draft directly")
		}
		if got := reviews.inputs[0].Focus; !strings.HasPrefix(got, "subtask 1") {
			t.Errorf("first review Focus = %q, want the sub-task (no plan round ran)", got)
		}
		env.AssertExpectations(t)
	})
}

// TestTinyWorkflowPlanReviewLaps pins the plan-review loop's lap budget
// (maxTinyPlanReviewLaps, gated by tinyPlanReviewLapsChangeID): one initial
// review, then up to four revise-and-re-review laps — each re-ask resumed in
// the planner conversation and carrying the LATEST verdict's comments beside
// the original plan prompt — before the phase parks. The two readers of the
// lap counter each get a sequence: the loop bound check exits by approval on
// the fifth review (all four laps exercised, then parse), and the
// exhaustion path parks on the fifth consecutive non-approval with the
// truthful message — lap exhaustion is not task impossibility, so the
// "cannot be completed as stated" phrase stays on the NEEDS_MAINTAINER
// parks alone, which park immediately at any lap. Every sequence here also
// pins the termination argument: the phase reaches an exit (approval, halt,
// exhaustion) within maxTinyPlanReviewLaps+1 reviews.
func TestTinyWorkflowPlanReviewLaps(t *testing.T) {
	oneSubtaskQueue := `[{"id":1,"type":"implement","target_files":["adder.go"],"description":"add the adder","acceptance_criteria":["adder.go defines Add","Add(2,2) returns 4"]}]`

	// commentLaps are four distinct reviewer comments, one per lap: the
	// latest-verbatim assertion reads them off the recorded re-ask prompts.
	commentLaps := []string{
		"lap one: name the error path",
		"lap two: make the criteria concrete",
		"lap three: split the second sub-task",
		"lap four: declare the write scope",
	}

	t.Run("four CR laps then approval on the fifth review proceeds", func(t *testing.T) {
		approvedPlan := "Sub-task 1 (implement, adder.go): add the adder — Add(2,2) returns 4.\nSub-task 2 (implement, mul.go): multiply the adder — Mul(3,2) returns 6."
		env, agents, reviews, suites, _ := stubTinyRun(t)
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
			{result: activities.AgentRunResult{Text: "revision one", SessionID: "dev-1"}},
			{result: activities.AgentRunResult{Text: "revision two", SessionID: "dev-1"}},
			{result: activities.AgentRunResult{Text: "revision three", SessionID: "dev-1"}},
			{result: activities.AgentRunResult{Text: approvedPlan, SessionID: "dev-1"}},
			{result: activities.AgentRunResult{Text: oneSubtaskQueue, SessionID: "dev-2"}},
			{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
		}
		reviews.script = []reviewStep{
			{result: activities.ReviewResult{Approved: false, Comments: commentLaps[0]}},
			{result: activities.ReviewResult{Approved: false, Comments: commentLaps[1]}},
			{result: activities.ReviewResult{Approved: false, Comments: commentLaps[2]}},
			{result: activities.ReviewResult{Approved: false, Comments: commentLaps[3]}},
			{result: activities.ReviewResult{Approved: true}},
		}
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()

		branch, err := runTiny(t, env)
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if branch != "wings/issue-42-1" {
			t.Errorf("branch = %q, want the finalize deliverable", branch)
		}
		// The termination bound, exited by approval: initial review + one
		// per lap = maxTinyPlanReviewLaps+1 plan reviews, then the sub-task
		// round — every one of the four laps was exercised, and the loop
		// still converged inside the run.
		planReviews := maxTinyPlanReviewLaps + 1
		if len(reviews.inputs) != planReviews+1 {
			t.Fatalf("reviewer ran %d times, want %d (%d plan reviews — initial + one per lap — plus the sub-task round)", len(reviews.inputs), planReviews+1, planReviews)
		}
		if !reviews.inputs[planReviews-1].PlanReview {
			t.Error("the approving review PlanReview = false, want the plan framing on the fifth review — approval exits the loop, it does not come from a sub-task round")
		}
		if reviews.inputs[planReviews].PlanReview {
			t.Error("the round after the loop PlanReview = true, want the sub-task framing (approval proceeds to parsing)")
		}
		// plan + one re-plan per lap + parse + step.
		if len(agents.inputs) != 2+maxTinyPlanReviewLaps+1 {
			t.Fatalf("agent ran %d times, want %d (plan, one re-plan per lap, parse, step — all four laps spent their re-plan)", len(agents.inputs), 2+maxTinyPlanReviewLaps+1)
		}
		for i := 1; i <= maxTinyPlanReviewLaps; i++ {
			if got := agents.inputs[i].SessionID; got != "dev-1" {
				t.Errorf("lap %d re-plan SessionID = %q, want %q (every lap revises the same planner conversation)", i, got, "dev-1")
			}
			if got := agents.inputs[i].Role; got != activities.RolePlanner {
				t.Errorf("lap %d re-plan Role = %v, want %v (the re-plan rides the planner stage)", i, got, activities.RolePlanner)
			}
		}
		// Each lap's re-ask carries the plan prompt with exactly the
		// LATEST verdict's comments — an earlier lap's comments ride only
		// the planner conversation's history, never a later lap's prompt.
		t.Setenv(config.BugDirEnv, "")
		planPrompt, err := template.TinyPlan("implement the feature", "")
		if err != nil {
			t.Fatalf("build TinyPlan: %v", err)
		}
		for lap, comment := range commentLaps {
			prompt := agents.inputs[1+lap].Prompt
			if !strings.HasPrefix(prompt, planPrompt) ||
				!strings.Contains(prompt, "The plan reviewer returned the verdict CHANGES_REQUESTED, requesting changes:") ||
				!strings.Contains(prompt, comment) {
				t.Errorf("lap %d re-ask prompt should carry the plan prompt with that lap's verdict comments (%q), got:\n%s", lap+1, comment, prompt)
			}
			for _, earlier := range commentLaps[:lap] {
				if strings.Contains(prompt, earlier) {
					t.Errorf("lap %d re-ask prompt carries an earlier lap's comments (%q) — each lap re-asks with the latest verdict alone, got:\n%s", lap+1, earlier, prompt)
				}
			}
		}
		// The parse seat transcribes the finally approved plan — the
		// fourth lap's revision, not any earlier draft.
		if p := agents.inputs[1+maxTinyPlanReviewLaps].Prompt; !strings.Contains(p, approvedPlan) {
			t.Errorf("parse prompt should transcribe the plan the fifth review approved, got:\n%s", p)
		}
		if len(suites.runs) != 2 {
			t.Errorf("suite ran %d times, want 2 (preflight + the green acceptance round)", len(suites.runs))
		}
		env.AssertExpectations(t)
	})

	t.Run("a fifth consecutive CR parks with the truthful exhaustion message", func(t *testing.T) {
		env, agents, reviews, suites, _ := stubTinyRun(t)
		agents.script = make([]agentStep, 1+maxTinyPlanReviewLaps)
		agents.script[0] = agentStep{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}}
		for i := 1; i < len(agents.script); i++ {
			agents.script[i] = agentStep{result: activities.AgentRunResult{Text: fmt.Sprintf("revision %d", i)}}
		}
		finalComments := "after four laps the criteria are still vague"
		reviews.script = make([]reviewStep, maxTinyPlanReviewLaps+1)
		for i := 0; i < maxTinyPlanReviewLaps; i++ {
			reviews.script[i] = reviewStep{result: activities.ReviewResult{Approved: false, Comments: commentLaps[i]}}
		}
		reviews.script[maxTinyPlanReviewLaps] = reviewStep{result: activities.ReviewResult{Approved: false, Comments: finalComments}}

		err := runTinyErr(t, env)
		for _, want := range []string{
			ErrAwaitingMaintainer.Error(),
			"plan review did not converge after",
			fmt.Sprintf("%d re-plan laps", maxTinyPlanReviewLaps),
			"(final verdict CHANGES_REQUESTED)",
			"maintainer arbitration needed",
			finalComments,
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		// The exhaustion park says what happened and hands the comments to
		// a maintainer — it never claims the task is impossible. That
		// phrase belongs to the NEEDS_MAINTAINER parks alone.
		if strings.Contains(err.Error(), "the task cannot be completed as stated") {
			t.Errorf("exhaustion park error %q must not claim the task cannot be completed as stated", err)
		}
		if len(agents.inputs) != 1+maxTinyPlanReviewLaps {
			t.Errorf("agent ran %d times, want %d (plan + one re-plan per lap — the parse seat never transcribes an unapproved plan)", len(agents.inputs), 1+maxTinyPlanReviewLaps)
		}
		// The termination bound, exited by the park: the phase never
		// spends more than maxTinyPlanReviewLaps+1 reviews.
		if len(reviews.inputs) != maxTinyPlanReviewLaps+1 {
			t.Errorf("reviewer ran %d times, want %d (initial review + one per lap — the exit lands within maxTinyPlanReviewLaps+1 reviews)", len(reviews.inputs), maxTinyPlanReviewLaps+1)
		}
		if len(suites.runs) != 1 {
			t.Errorf("suite ran %d times, want 1 (preflight only)", len(suites.runs))
		}
		env.AssertExpectations(t)
	})

	t.Run("a NEEDS_MAINTAINER verdict on a lap's re-review parks immediately", func(t *testing.T) {
		env, agents, reviews, suites, _ := stubTinyRun(t)
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
			{result: activities.AgentRunResult{Text: "a revised plan"}},
		}
		reviews.script = []reviewStep{
			{result: activities.ReviewResult{Approved: false, Comments: "name the error path"}},
			{result: activities.ReviewResult{NeedsMaintainer: true, Comments: "the task contradicts the repository"}},
		}

		err := runTinyErr(t, env)
		for _, want := range []string{
			ErrAwaitingMaintainer.Error(),
			"plan review halted the run",
			"(verdict NEEDS_MAINTAINER)",
			"the task cannot be completed as stated",
			"the task contradicts the repository",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		if len(agents.inputs) != 2 {
			t.Errorf("agent ran %d times, want 2 (plan, re-plan — a halt parks at any lap, nothing proceeds past it)", len(agents.inputs))
		}
		if len(reviews.inputs) != 2 {
			t.Errorf("reviewer ran %d times, want 2 (the draft, the lap's re-review — a third round is not bought)", len(reviews.inputs))
		}
		if len(suites.runs) != 1 {
			t.Errorf("suite ran %d times, want 1 (preflight only)", len(suites.runs))
		}
		env.AssertExpectations(t)
	})
}

// runTiny executes TinyWorkflow on the env with the base input's flow set
// and returns the finalized branch.
func runTiny(t *testing.T, env *testsuite.TestWorkflowEnvironment) (string, error) {
	t.Helper()
	in := baseInput()
	in.Flow = "tiny"
	var branch string
	env.ExecuteWorkflow(TinyWorkflow, in)
	if err := env.GetWorkflowResult(&branch); err != nil {
		return "", err
	}
	return branch, env.GetWorkflowError()
}

// runTinyErr executes TinyWorkflow and returns the workflow error (for
// park-path tests).
func runTinyErr(t *testing.T, env *testsuite.TestWorkflowEnvironment) error {
	t.Helper()
	in := baseInput()
	in.Flow = "tiny"
	env.ExecuteWorkflow(TinyWorkflow, in)
	return env.GetWorkflowError()
}

// tinySalvageQueue is the parse round's reply transcribing the plan: one
// sub-task, so the loop converges after its first green round.
const tinySalvageQueue = `[{"id":1,"type":"implement","target_files":["adder.go"],"description":"add the adder","acceptance_criteria":["adder.go defines Add","Add(2,2) returns 4"]}]`

// TestTinyWorkflowNoDeliverySalvage pins the plan round's salvage seat: the
// planner round is the one stage armed with the salvage pointer, so a
// deliver-contract kill never fails the run outright. Under the artifact
// face the captured prose is narration — stamped on the run memo (the
// run-visible record a maintainer reads for "why did the deliver contract
// kill?") and then discarded: review and parsing read TINY-PLAN.md, and the
// staged artifact carries the plan text the parse pin reads. The kill is
// never re-run, and the implementation rounds open the dev conversation
// cold — the killed round never returned a session to chain. A kill
// without a capture parks on the artifact face's recovery, not the salvage
// (the sibling subtest pins that shape).
func TestTinyWorkflowNoDeliverySalvage(t *testing.T) {
	t.Run("a captured kill does not fail the run", func(t *testing.T) {
		env, agents, reviews, suites, _ := stubTinyRun(t)
		env.OnUpsertMemo(map[string]interface{}{"PlanProseSalvaged": true}).Return(nil).Once()
		agents.script = []agentStep{
			{err: errNoDeliveryStub},
			{result: activities.AgentRunResult{Text: tinySalvageQueue, SessionID: "dev-2"}},
			{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
		}
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()

		branch, err := runTiny(t, env)
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if branch != "wings/issue-42-1" {
			t.Errorf("branch = %q, want the finalize deliverable", branch)
		}
		if len(agents.inputs) != 3 {
			t.Fatalf("agent ran %d times, want 3 (killed plan, parse, step — the kill is never re-run)", len(agents.inputs))
		}
		parse := agents.inputs[1]
		if got := parse.SessionID; got != "" {
			t.Errorf("parse SessionID = %q, want empty (the parse round always opens fresh)", got)
		}
		if p := parse.Prompt; !strings.Contains(p, tinySalvagePlanText) || strings.Contains(p, "PLANNER") {
			t.Errorf("parse prompt should carry the plan text (the staged TINY-PLAN.md — the kill's capture is narration) under the parse template, never a planner re-run, got:\n%s", p)
		}
		if got := agents.inputs[2].SessionID; got != "" {
			t.Errorf("step SessionID = %q, want empty — the killed round never returned a session, so the dev conversation opens cold", got)
		}
		if len(suites.runs) != 2 {
			t.Errorf("suite ran %d times, want 2 (preflight + the accepted round)", len(suites.runs))
		}
		// The memo assertion rides AssertExpectations: exactly one stamp,
		// exactly the PlanProseSalvaged map.
		env.AssertExpectations(t)
	})

	t.Run("a kill without a capture parks", func(t *testing.T) {
		env, agents, reviews, _, _ := stubTinyRun(t)
		// The stub stages TINY-PLAN.md; this subtest pins the missing-artifact
		// park — the plan kill returns to the face un-parked, the re-ask
		// dies, and the still-missing artifact parks.
		if err := os.Remove(filepath.Join(agents.worktree, "TINY-PLAN.md")); err != nil {
			t.Fatalf("remove TINY-PLAN.md: %v", err)
		}
		env.OnUpsertMemo(map[string]interface{}{"PlanProseSalvaged": true}).Never()
		agents.script = []agentStep{
			{err: errNoDeliveryBareStub},
			{err: errNoDeliveryBareStub},
		}

		err := runTinyErr(t, env)
		for _, want := range []string{
			ErrAwaitingMaintainer.Error(),
			// The park is the re-ask round's own no-delivery kill, recorded
			// by the shared watchdog wording — the killed plan round never
			// parks (the artifact face owns its recovery), and the re-ask
			// stage tag is the artifact re-ask's own.
			`agent round killed on a no-delivery watchdog (stage "tiny-plan-artifact-reask")`,
			errNoDeliveryBareStub.Error(),
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		if len(agents.inputs) != 2 {
			t.Errorf("agent ran %d times, want 2 (killed plan, the one artifact re-ask — the re-ask's death parks) — the kill parks without spending a parse round on an empty salvage", len(agents.inputs))
		}
		if len(reviews.inputs) != 0 {
			t.Errorf("reviewer ran %d times, want 0 (nothing to review without a queue)", len(reviews.inputs))
		}
		// No AssertExpectations: the reviewer recorder's minimum-call
		// expectation can never be met on a park path that runs no review
		// (the tiny parse-retry park tests omit it for the same reason).
	})
}

// TestTinyWorkflowPlanArtifactTerminal pins the TINY-PLAN.md terminal contract:
// a no-delivery planner ending is usable when the artifact exists, and the
// artifact contents—not the round's terminal reply—feed review and parsing.
func TestTinyWorkflowPlanArtifactTerminal(t *testing.T) {
	env, agents, reviews, suites, _ := stubTinyRun(t)
	plan := "# Plan\n\nUse the artifact text.\n"
	if err := os.WriteFile(filepath.Join(agents.worktree, "TINY-PLAN.md"), []byte(plan), 0o600); err != nil {
		t.Fatalf("write TINY-PLAN.md: %v", err)
	}
	agents.script = []agentStep{
		{err: errNoDeliveryBareStub},
		{result: activities.AgentRunResult{Text: tinySalvageQueue, SessionID: "dev-2"}},
		{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
	}
	// The plan review approves up front; the sub-task review (the run's
	// terminal round) repeats the verdict from the stub.
	reviews.script = []reviewStep{{result: activities.ReviewResult{Approved: true}}}
	reviews.stub = []activities.ReviewResult{{Approved: true}}
	suites.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
	}
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()

	branch, err := runTiny(t, env)
	if err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if branch != "wings/issue-42-1" {
		t.Fatalf("branch = %q, want finalized branch", branch)
	}
	if len(agents.inputs) < 2 || !strings.Contains(agents.inputs[1].Prompt, plan) {
		t.Errorf("parse prompt does not carry TINY-PLAN.md contents %q: %+v", plan, agents.inputs)
	}
	if len(reviews.inputs) == 0 || !strings.Contains(reviews.inputs[0].Focus, plan) {
		t.Errorf("review focus does not carry TINY-PLAN.md contents %q: %+v", plan, reviews.inputs)
	}
}

// TestTinyWorkflowPlanArtifactResume pins the missing-artifact recovery:
// exactly one planner continuation asks for TINY-PLAN.md, then a second missing
// artifact parks instead of repeatedly spending planner rounds.
func TestTinyWorkflowPlanArtifactResume(t *testing.T) {
	env, agents, reviews, _, _ := stubTinyRun(t)
	// The stub stages TINY-PLAN.md; this test pins the missing-artifact face.
	if err := os.Remove(filepath.Join(agents.worktree, "TINY-PLAN.md")); err != nil {
		t.Fatalf("remove TINY-PLAN.md: %v", err)
	}
	agents.script = []agentStep{{err: errNoDeliveryBareStub}, {err: errNoDeliveryBareStub}}

	err := runTinyErr(t, env)
	if err == nil || !strings.Contains(err.Error(), errNoDeliveryBareStub.Error()) {
		t.Fatalf("workflow error = %v, want the second no-delivery park", err)
	}
	if len(agents.inputs) != 2 {
		t.Fatalf("planner ran %d times, want exactly one resume continuation", len(agents.inputs))
	}
	if !strings.Contains(agents.inputs[1].Prompt, "TINY-PLAN.md") {
		t.Errorf("resume prompt = %q, want a TINY-PLAN.md request", agents.inputs[1].Prompt)
	}
	if len(reviews.inputs) != 0 {
		t.Errorf("reviewer ran %d times, want none before TINY-PLAN.md exists", len(reviews.inputs))
	}
}

// salvageRecorder captures every TinyParseSalvageActivity dispatch — the
// parse stage's one automatic transcription call — and plays its scripted
// outputs in order before falling back to the last. inputs and timeouts are
// indexed together: inputs[i] ran under the StartToCloseTimeout timeouts[i].
type salvageRecorder struct {
	env      *testsuite.TestWorkflowEnvironment
	inputs   []activities.TinyParseSalvageInput
	timeouts []time.Duration
	script   []activities.TinyParseSalvageOutput
}

func (r *salvageRecorder) record() {
	r.env.OnActivity(activities.TinyParseSalvageActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.TinyParseSalvageInput); ok {
					r.inputs = append(r.inputs, in)
				}
				if ctx, ok := a.(context.Context); ok {
					r.timeouts = append(r.timeouts, activity.GetInfo(ctx).StartToCloseTimeout)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.TinyParseSalvageInput) (activities.TinyParseSalvageOutput, error) {
			if len(r.script) == 0 {
				return activities.TinyParseSalvageOutput{}, errors.New("no stubbed salvage replies")
			}
			out := r.script[0]
			if len(r.script) > 1 {
				r.script = r.script[1:]
			}
			return out, nil
		})
}

// TestTinyWorkflowParseSalvage pins the parse stage's tool-parse salvage:
// a parse round killed on the deliver contract hands its stranded
// transcription prose back as the capture, and the parsing AI gets ONE
// automatic transcription pass at it (the same TinyParse contract the
// round carried, the reply judged by exactly parseTinyPlan) before the
// kill parks. A recovered queue continues the pipeline, stamped ParseSalvaged
// on the run memo beside the repair's stamp; a not-recovered kill — the
// seat's garbage, an unconfigured seat — parks exactly as the unarmed path
// would have, with the identical no-delivery park record. A capture-less
// kill never spends the call (salvaging "" would only move the park one
// call frame). A pre-marker replay takes the unarmed path exactly as its
// history recorded it: no salvage dispatch, the park alone.
func TestTinyWorkflowParseSalvage(t *testing.T) {
	t.Run("a captured parse kill recovers through the parsing AI", func(t *testing.T) {
		env, agents, reviews, suites, scope := stubTinyRun(t)
		env.OnUpsertMemo(map[string]interface{}{"ParseSalvaged": true}).Return(nil).Once()
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
			{err: errNoDeliveryStub},
			{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
		}
		salvage := &salvageRecorder{env: env, script: []activities.TinyParseSalvageOutput{
			{OK: true, Text: tinySalvageQueue},
		}}
		salvage.record()
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()

		branch, err := runTiny(t, env)
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if branch != "wings/issue-42-1" {
			t.Errorf("branch = %q, want the finalize deliverable", branch)
		}
		if len(agents.inputs) != 3 {
			t.Fatalf("agent ran %d times, want 3 (plan, killed parse, step — the kill is never re-run)", len(agents.inputs))
		}
		if len(salvage.inputs) != 1 {
			t.Fatalf("parsing AI called %d times, want exactly one automatic pass", len(salvage.inputs))
		}
		prompt := salvage.inputs[0].Prompt
		if !strings.Contains(prompt, tinySalvagePlanText) || !strings.Contains(prompt, "raw JSON array") {
			t.Errorf("salvage prompt should transcribe the captured stranded prose under the parse contract, got:\n%s", prompt)
		}
		if strings.Contains(prompt, twoSubtaskProsePlan) {
			t.Errorf("salvage prompt rides the capture, never the plan round's own reply, got:\n%s", prompt)
		}
		if got := agents.inputs[2].SessionID; got != "" {
			t.Errorf("step SessionID = %q, want empty — the coding conversation opens cold at the first tiny-step (the plan rides its prompt), never on the planner's or the killed parse round's session", got)
		}
		if len(suites.runs) != 2 {
			t.Errorf("suite ran %d times, want 2 (preflight + the accepted round)", len(suites.runs))
		}
		if len(scope.inputs) != 1 {
			t.Errorf("write-scope gate ran %d times, want 1 (the salvaged queue runs the loop like any other)", len(scope.inputs))
		}
		// The memo assertion rides AssertExpectations: exactly one stamp,
		// exactly the ParseSalvaged map.
		env.AssertExpectations(t)
	})

	t.Run("a capture-less parse kill parks without spending the call", func(t *testing.T) {
		env, agents, reviews, suites, _ := stubTinyRun(t)
		env.OnUpsertMemo(map[string]interface{}{"ParseSalvaged": true}).Never()
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
			{err: errNoDeliveryBareStub},
		}
		// The plan review approves up front; the park is the parse round's.
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		salvage := &salvageRecorder{env: env}
		salvage.record()

		err := runTinyErr(t, env)
		for _, want := range []string{
			ErrAwaitingMaintainer.Error(),
			// The park is the parse round's no-delivery kill, recorded by
			// the shared watchdog wording — no salvage dispatch preceded it.
			`agent round killed on a no-delivery watchdog (stage "tiny-parse")`,
			errNoDeliveryBareStub.Error(),
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		if len(salvage.inputs) != 0 {
			t.Errorf("parsing AI called %d times, want 0 — there is nothing to transcribe", len(salvage.inputs))
		}
		if len(agents.inputs) != 2 {
			t.Errorf("agent ran %d times, want 2 (plan, killed parse — the kill parks)", len(agents.inputs))
		}
		if len(reviews.inputs) != 1 {
			t.Errorf("reviewer ran %d times, want 1 (the approved plan review — the park is the parse round's)", len(reviews.inputs))
		}
		if len(suites.runs) != 1 {
			t.Errorf("suite ran %d times, want 1 (preflight only)", len(suites.runs))
		}
	})

	t.Run("a not-recovered salvage parks as the unarmed path would", func(t *testing.T) {
		env, agents, reviews, suites, _ := stubTinyRun(t)
		env.OnUpsertMemo(map[string]interface{}{"ParseSalvaged": true}).Never()
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
			{err: errNoDeliveryStub},
		}
		// The plan review approves up front; the park is the parse round's.
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		salvage := &salvageRecorder{env: env, script: []activities.TinyParseSalvageOutput{
			{OK: false},
		}}
		salvage.record()

		err := runTinyErr(t, env)
		for _, want := range []string{
			ErrAwaitingMaintainer.Error(),
			`agent round killed on a no-delivery watchdog (stage "tiny-parse")`,
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		if len(salvage.inputs) != 1 {
			t.Errorf("parsing AI called %d times, want exactly one automatic pass", len(salvage.inputs))
		}
		if len(agents.inputs) != 2 {
			t.Errorf("agent ran %d times, want 2 (plan, killed parse — the kill is never re-run)", len(agents.inputs))
		}
		if len(reviews.inputs) != 1 {
			t.Errorf("reviewer ran %d times, want 1 (the approved plan review — the park is the parse round's)", len(reviews.inputs))
		}
		if len(suites.runs) != 1 {
			t.Errorf("suite ran %d times, want 1 (preflight only)", len(suites.runs))
		}
	})

	t.Run("a pre-marker replay never arms the seat", func(t *testing.T) {
		env, agents, reviews, suites, _ := stubTinyRun(t)
		env.OnGetVersion(tinyParseSalvageChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
		env.OnUpsertMemo(map[string]interface{}{"ParseSalvaged": true}).Never()
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
			{err: errNoDeliveryStub},
		}
		// The plan review approves up front; the park is the parse round's.
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		salvage := &salvageRecorder{env: env}
		salvage.record()

		err := runTinyErr(t, env)
		for _, want := range []string{
			ErrAwaitingMaintainer.Error(),
			`agent round killed on a no-delivery watchdog (stage "tiny-parse")`,
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		if len(salvage.inputs) != 0 {
			t.Errorf("parsing AI called %d times, want 0 — a pre-marker replay never dispatches the salvage", len(salvage.inputs))
		}
		if len(agents.inputs) != 2 {
			t.Errorf("agent ran %d times, want 2 (plan, killed parse — the park alone, as the history recorded)", len(agents.inputs))
		}
		if len(reviews.inputs) != 1 {
			t.Errorf("reviewer ran %d times, want 1 (the plan review predates the salvage marker and stays on)", len(reviews.inputs))
		}
		if len(suites.runs) != 1 {
			t.Errorf("suite ran %d times, want 1 (preflight only)", len(suites.runs))
		}
	})
}

// TestTinyWorkflowParseSalvageCeilingAndValidation pins the salvage call's
// own budget and its validation share: the transcription call schedules on
// the configured parse salvage ceiling — both the activity's
// StartToCloseTimeout and the Timeout field the parsing-AI HTTP deadline
// derives from, never the shared 15-minute activity context whose window
// would truncate the configured budget — a zero input (a run predating the
// field) takes the default, and a transcribed queue that fails the
// structural validation is not a recovery: the kill parks exactly as the
// unarmed path would have.
func TestTinyWorkflowParseSalvageCeilingAndValidation(t *testing.T) {
	// runKilledParse arms the salvage seat around a killed parse round and
	// returns the recorder plus the workflow error.
	runKilledParse := func(t *testing.T, salvageTimeout time.Duration, salvageOut activities.TinyParseSalvageOutput) (*salvageRecorder, error) {
		t.Helper()
		env, agents, reviews, _, _ := stubTinyRun(t)
		agents.script = []agentStep{
			{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
			{err: errNoDeliveryStub},
			{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
		}
		salvage := &salvageRecorder{env: env, script: []activities.TinyParseSalvageOutput{salvageOut}}
		salvage.record()
		reviews.stub = []activities.ReviewResult{{Approved: true}}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()

		in := baseInput()
		in.Flow = "tiny"
		in.TinyParseSalvageTimeout = salvageTimeout
		env.ExecuteWorkflow(TinyWorkflow, in)

		if len(salvage.inputs) != 1 {
			t.Fatalf("parsing AI called %d times, want exactly one automatic pass", len(salvage.inputs))
		}
		if len(salvage.timeouts) != 1 {
			t.Fatalf("salvage schedule recorded %d timeouts, want 1", len(salvage.timeouts))
		}
		return salvage, env.GetWorkflowError()
	}

	t.Run("the configured ceiling rides the schedule and the input", func(t *testing.T) {
		salvage, err := runKilledParse(t, 45*time.Minute, activities.TinyParseSalvageOutput{OK: true, Text: tinySalvageQueue})
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if got := salvage.inputs[0].Timeout; got != 45*time.Minute {
			t.Errorf("salvage input Timeout = %v, want the configured 45m (the HTTP deadline derives from it)", got)
		}
		if got := salvage.timeouts[0]; got != 45*time.Minute {
			t.Errorf("salvage StartToCloseTimeout = %v, want the configured 45m — the shared activity context must not truncate it", got)
		}
	})

	t.Run("a zero input ceiling takes the default", func(t *testing.T) {
		salvage, err := runKilledParse(t, 0, activities.TinyParseSalvageOutput{OK: true, Text: tinySalvageQueue})
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if got := salvage.inputs[0].Timeout; got != config.DefaultTinyParseSalvageTimeout {
			t.Errorf("salvage input Timeout = %v, want the default %v", got, config.DefaultTinyParseSalvageTimeout)
		}
		if got := salvage.timeouts[0]; got != config.DefaultTinyParseSalvageTimeout {
			t.Errorf("salvage StartToCloseTimeout = %v, want the default %v", got, config.DefaultTinyParseSalvageTimeout)
		}
	})

	t.Run("a structurally invalid transcription is not a recovery", func(t *testing.T) {
		gapped := `[{"id":7,"type":"implement","target_files":["adder.go"],"description":"add the adder","acceptance_criteria":["adder.go defines Add"]}]`
		salvage, err := runKilledParse(t, 45*time.Minute, activities.TinyParseSalvageOutput{OK: true, Text: gapped})
		for _, want := range []string{
			ErrAwaitingMaintainer.Error(),
			`agent round killed on a no-delivery watchdog (stage "tiny-parse")`,
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("park error %q should contain %q", err, want)
			}
		}
		if got := salvage.inputs[0].Timeout; got != 45*time.Minute {
			t.Errorf("salvage input Timeout = %v, want the configured 45m", got)
		}
	})
}

// TestTinyWorkflowReviewerNoDeliverySalvageReplans pins the reviewer seat's
// salvage at the workflow boundary: the reviewer activity judged a
// no-delivery kill's captured prose itself and returned the synthetic
// changes-requested result — NoVerdict kept (the verdictless strike budget
// must see the round) with the repair layer's LikelyVerdict annotation — so
// the flow treats it exactly like a parsed changes-requested round: the
// planner re-plans in its own conversation (the tiny-plan-reask stage), the
// re-review converges, and the run completes. No park: the kill's
// deliverable reached its judge.
func TestTinyWorkflowReviewerNoDeliverySalvageReplans(t *testing.T) {
	revisedPlan := "Sub-task 1 (implement, adder.go): add the adder — Add(2,2) returns 4.\nSub-task 2 (docs, README.md): document the adder."
	env, agents, reviews, _, _ := stubTinyRun(t)
	agents.script = []agentStep{
		{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "dev-1"}},
		{result: activities.AgentRunResult{Text: revisedPlan, SessionID: "dev-1"}},
		{result: activities.AgentRunResult{Text: tinySalvageQueue, SessionID: "dev-2"}},
		{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
	}
	reviews.script = []reviewStep{
		// The synthetic result the activity's salvage hook returns for a
		// capture the repair layer classified at 0.8: changes-requested,
		// annotated, NoVerdict kept for the strike budget.
		{result: activities.ReviewResult{
			Approved: false, NoVerdict: true,
			LikelyVerdict: "CHANGES_REQUESTED", LikelyConfidence: 0.8,
			Comments: "the plan skips the validation gate",
		}},
		{result: activities.ReviewResult{Approved: true}},
	}
	reviews.stub = []activities.ReviewResult{{Approved: true}}
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()

	branch, err := runTiny(t, env)
	if err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if branch != "wings/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name — no park on a salvaged changes-requested round", branch)
	}
	if len(reviews.inputs) != 3 {
		t.Fatalf("reviewer ran %d times, want 3 (plan CR, re-review, sub-task)", len(reviews.inputs))
	}
	if len(agents.inputs) != 4 {
		t.Fatalf("agent ran %d times, want 4 (plan, re-plan, parse, step)", len(agents.inputs))
	}
	replan := agents.inputs[1].Prompt
	if !strings.Contains(replan, "The plan reviewer returned the verdict CHANGES_REQUESTED, requesting changes:") ||
		!strings.Contains(replan, "the plan skips the validation gate") {
		t.Errorf("re-plan prompt should carry the verdict and the salvaged review's comments, got:\n%s", replan)
	}
	env.AssertExpectations(t)
}

// TestTinyWorkflowReviewerNoDeliveryFailOpenParks pins the fail-open at the
// workflow boundary: a reviewer round that dies on the deliver contract with
// the salvage envelope riding (the shape every activity-side fail-open
// outcome crosses with — empty or colliding capture, unconfigured or failing
// classify) parks the run, the stranded prose kept in the park reason for
// the maintainer. The kill is never re-run.
func TestTinyWorkflowReviewerNoDeliveryFailOpenParks(t *testing.T) {
	env, agents, reviews, _, _ := stubTinyRun(t)
	agents.script = []agentStep{
		{result: activities.AgentRunResult{Text: twoSubtaskProsePlan}},
	}
	reviews.stubErr = errNoDeliveryStub

	err := runTinyErr(t, env)
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"reviewer round killed on a no-delivery watchdog",
		`focus "the plan for this run. The task:`,
		errNoDeliveryStub.Error(),
		tinySalvagePlanText,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err.Error(), want)
		}
	}
	if len(reviews.inputs) != 1 {
		t.Errorf("reviewer ran %d times, want 1 — the kill is never re-run", len(reviews.inputs))
	}
	if len(agents.inputs) != 1 {
		t.Errorf("agent ran %d times, want 1 (the plan alone — the parse seat never transcribes an unapproved plan)", len(agents.inputs))
	}
	env.AssertExpectations(t)
}

// TestTinyChangeIDValues pins the six GetVersion change-ID literals. D2's
// drain-first rename makes the tiny-* spellings the wire truth for every
// new run: a fresh execution records its version markers under exactly
// these strings, so accidental value drift wedges replay for runs started
// since the drift (GetVersion answers DefaultVersion for a changed ID and
// the gated behavior re-decides mid-history), and a stray legacy spelling
// would fork the gate's history. The values are contract, not detail.
func TestTinyChangeIDValues(t *testing.T) {
	for id, want := range map[string]string{
		tinyParseRepairChangeID:     "tiny-parse-closer-repair",
		tinyScopeChangeID:           "tiny-subtask-scope-gate",
		tinyParseSalvageChangeID:    "tiny-parse-salvage",
		tinyPlanReviewChangeID:      "tiny-plan-review",
		tinyPlanReviewLapsChangeID:  "tiny-plan-review-laps",
		tinyQueueValidationChangeID: "tiny-queue-validation",
	} {
		if id != want {
			t.Errorf("change-ID = %q, want %q — the tiny-* literal is the rename's wire contract", id, want)
		}
	}
}
