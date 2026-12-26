package workflows

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/daedalus-garage/wings/internal/activities"
	"github.com/daedalus-garage/wings/internal/config"
)

// depProbeStep is one scripted dependency-probe outcome.
type depProbeStep struct {
	probe activities.DependencyProbe
	err   error
}

// depProbeRecorder captures every CheckDependencyActivity call — the
// workflow gate's one poll per round — and plays its script in order, the
// last entry repeating once exhausted (a wait-then-approve script needs
// only its terminal outcome written once). The captured inputs keep the
// probe's input shape pinned: the gate's dispatch must carry the
// dependency id and — on post-gate executions — the run's repo path, the
// field that lets the real probe verify the dependency's base ref before
// any worktree is built on it.
type depProbeRecorder struct {
	env    *testsuite.TestWorkflowEnvironment
	ids    []string
	inputs []activities.DependencyProbeInput
	script []depProbeStep
}

func (r *depProbeRecorder) record() {
	// The probe itself is registered under its pinned string name by
	// registerPipelineActivities (the worker's registration shape) before
	// any mock exists — the test environment refuses an OnActivity by name
	// for an unregistered activity, and refuses a registration once a mock
	// exists.
	//
	// Maybe: a non-dependent run must never probe at all, and the tests
	// pin the call counts explicitly off ids.
	r.env.OnActivity(activities.CheckDependencyActivityName, mock.Anything, mock.Anything).Maybe().
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.DependencyProbeInput); ok {
					r.ids = append(r.ids, in.WorkflowID)
					r.inputs = append(r.inputs, in)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.DependencyProbeInput) (activities.DependencyProbe, error) {
			if len(r.script) == 0 {
				return activities.DependencyProbe{}, errors.New("no scripted probes")
			}
			step := r.script[0]
			if len(r.script) > 1 {
				r.script = r.script[1:]
			}
			return step.probe, step.err
		})
}

// depVisSnapshot is the run-visibility reading a dependent-run probe takes:
// the gate's pending stamp, the WingsDependsOn upsert (readVis in
// visibility_test.go predates the third attribute), and the
// WingsStartedAt release stamp — zero when absent (legacy replays, runs
// still waiting).
type depVisSnapshot struct {
	Status    string
	DependsOn string
	StartedAt time.Time
}

// readDepVis reads the attributes from the executing workflow's info — the
// raw payloads, decoded with the default converter exactly the way
// `wings`'s list rendering decodes a listed execution.
func readDepVis(ctx workflow.Context) depVisSnapshot {
	dc := converter.GetDefaultDataConverter()
	fields := workflow.GetInfo(ctx).SearchAttributes.GetIndexedFields()
	var s depVisSnapshot
	if p, ok := fields[WingsStatusAttr]; ok {
		_ = dc.FromPayload(p, &s.Status)
	}
	if p, ok := fields[WingsDependsOnAttr]; ok {
		_ = dc.FromPayload(p, &s.DependsOn)
	}
	if p, ok := fields[WingsStartedAtAttr]; ok {
		_ = dc.FromPayload(p, &s.StartedAt)
	}
	return s
}

// registerDepVisProbe registers the dep-vis wrapper workflow and returns
// its execute half, which runs the wrapper and captures the attributes
// read after the flow returned. The split exists for ordering: the
// environment refuses a workflow registration once a workflow mock exists
// (the same rule registerPipelineActivities defers to), so a test arming
// a version mock between setup and execution registers first and executes
// after the mocks — the forced shape of TestDependentRunLegacyReplayGate.
func registerDepVisProbe(env *testsuite.TestWorkflowEnvironment, flow func(workflow.Context, PipelineInput) (string, error)) func(PipelineInput) depVisSnapshot {
	final := new(depVisSnapshot)
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context, input PipelineInput) (string, error) {
		if err := workflow.SetQueryHandler(ctx, "vis", func() (depVisSnapshot, error) {
			return readDepVis(ctx), nil
		}); err != nil {
			return "", err
		}
		_, err := flow(ctx, input)
		*final = readDepVis(ctx)
		return "", err
	}, workflow.RegisterOptions{Name: "depVisProbe"})
	return func(in PipelineInput) depVisSnapshot {
		env.ExecuteWorkflow("depVisProbe", in)
		return *final
	}
}

// runDepVisProbe executes flow behind a "vis" query handler and captures
// the attributes read after the flow returned — the same shape as
// runVisProbe, with the dependency attributes included.
func runDepVisProbe(t *testing.T, env *testsuite.TestWorkflowEnvironment, flow func(workflow.Context, PipelineInput) (string, error), in PipelineInput) depVisSnapshot {
	t.Helper()
	return registerDepVisProbe(env, flow)(in)
}

// runPokeProbe executes flow behind a wrapper that captures the run's own
// workflow id, the flow's returned branch, and the final visibility
// snapshot — the id the CompleteGreen release poke must name.
func runPokeProbe(t *testing.T, env *testsuite.TestWorkflowEnvironment, flow func(workflow.Context, PipelineInput) (string, error), in PipelineInput) (string, string, depVisSnapshot) {
	t.Helper()
	selfID := ""
	branch := ""
	final := new(depVisSnapshot)
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context, input PipelineInput) (string, error) {
		selfID = workflow.GetInfo(ctx).WorkflowExecution.ID
		b, err := flow(ctx, input)
		branch = b
		*final = readDepVis(ctx)
		return "", err
	}, workflow.RegisterOptions{Name: "pokeProbe"})
	env.ExecuteWorkflow("pokeProbe", in)
	return selfID, branch, *final
}

// depPokeRecorder captures every NotifyDependentsActivity call — the
// dependent-release poke CompleteGreen fires once a run reaches a terminal
// state — and answers each with a successful single-dependent poke.
// Maybe: the legacy replay path and gate-only runs never poke, and the
// tests pin the call counts explicitly off ids.
type depPokeRecorder struct {
	env     *testsuite.TestWorkflowEnvironment
	ids     []string
	stubErr error
}

// record wires the recording mock. The poke's registered name (the
// worker's registration shape) is registered by registerPipelineActivities
// before any mock exists — the test environment refuses an OnActivity by
// name for an unregistered activity, and refuses a registration once a
// mock exists.
func (r *depPokeRecorder) record() {
	r.env.OnActivity(activities.NotifyDependentsActivityName, mock.Anything, mock.Anything).Maybe().
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if id, ok := a.(string); ok {
					r.ids = append(r.ids, id)
				}
			}
		}).
		Return(func(ctx context.Context, id string) (int, error) {
			return 1, r.stubErr
		})
}

// stubDependentHappyPath wires the full feature-dev happy path, capturing
// the created worktree input (what the gate injected into it) and the
// agent rounds (the opener it produced).
func stubDependentHappyPath(t *testing.T, env *testsuite.TestWorkflowEnvironment) (*activities.WorktreeInput, *agentRecorder) {
	t.Helper()
	// Pointer: the capture fills in after this helper returns (the test
	// env executes the workflow on ExecuteWorkflow), so the caller must
	// read through the reference, not a zero copy.
	created := new(activities.WorktreeInput)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.WorktreeInput); ok {
					*created = in
				}
			}
		}).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil).Once()
	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("wings/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	return created, rec
}

// TestDependentRunStartsFromDependencyBranch pins the approving path: the
// gate probes the named dependency verbatim, injects the dependency's
// preserved branch as the worktree base (BaseBranch alone — the input's
// own BaseBranch would flip the opener to a continuation), and the run
// opens as a fresh Implement task, not a Continue.
func TestDependentRunStartsFromDependencyBranch(t *testing.T) {
	env := newTestEnv(t)
	probe := &depProbeRecorder{env: env, script: []depProbeStep{
		{probe: activities.DependencyProbe{Terminal: true, Completed: true, Result: "wings/issue-41-1", Status: "completed"}},
	}}
	probe.record()
	created, rec := stubDependentHappyPath(t, env)

	in := baseInput()
	in.DependsOn = "tf-daeadalus-issue-41"
	env.ExecuteWorkflow(FeatureDevWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(probe.ids) != 1 || probe.ids[0] != in.DependsOn {
		t.Errorf("probe ids = %v, want exactly one probe of %q", probe.ids, in.DependsOn)
	}
	if created.BaseBranch != "wings/issue-41-1" {
		t.Errorf("worktree BaseBranch = %q, want the dependency's preserved branch", created.BaseBranch)
	}
	if len(rec.inputs) == 0 {
		t.Fatal("no agent round ran")
	}
	// Fresh task, not a continuation: the opener is the implement framing,
	// never the continue template's "continuing a previous attempt".
	prompt := rec.inputs[0].Prompt
	if !strings.Contains(prompt, "Implement the change") || strings.Contains(prompt, "continuing a previous attempt") {
		t.Errorf("opening prompt = %.120q..., want the fresh Implement framing", prompt)
	}
	env.AssertExpectations(t)
}

// TestDependentRunWaitsForRunningDependency pins the live-wait path: a
// non-terminal probe keeps the run pending (one sleep per poll — the test
// clock fires the timers), and the approving terminal probe ends the wait
// with the branch injected.
func TestDependentRunWaitsForRunningDependency(t *testing.T) {
	env := newTestEnv(t)
	probe := &depProbeRecorder{env: env, script: []depProbeStep{
		{probe: activities.DependencyProbe{Status: "running"}},
		{probe: activities.DependencyProbe{Terminal: true, Completed: true, Result: "wings/issue-41-1", Status: "completed"}},
	}}
	probe.record()
	created, _ := stubDependentHappyPath(t, env)

	in := baseInput()
	in.DependsOn = "tf-issue-41"
	env.ExecuteWorkflow(FeatureDevWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(probe.ids) != 2 {
		t.Errorf("probe calls = %d (%v), want one running poll then the approving one", len(probe.ids), probe.ids)
	}
	if created.BaseBranch != "wings/issue-41-1" {
		t.Errorf("worktree BaseBranch = %q, want the dependency's preserved branch", created.BaseBranch)
	}
	env.AssertExpectations(t)
}

// stubDormantWorktree stubs both worktree calls with counters, for tests
// whose run must fail before either ever fires (a broken chain preserves
// nothing): the caller asserts both counts read zero.
func stubDormantWorktree(env *testsuite.TestWorkflowEnvironment) (created, cleaned *int) {
	created, cleaned = new(int), new(int)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).Maybe().
		Run(func(mock.Arguments) { *created++ }).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Maybe().
		Run(func(mock.Arguments) { *cleaned++ }).
		Return(nil)
	return created, cleaned
}

// TestDependentRunBreaksOnRefusedStop pins the broken-chain table: a
// dependency that stops without approval — failed, canceled, terminated,
// timed out, or completed parked — releases the run by default, so a break
// needs an explicit refusal: the config's skip_<state>: false per state
// (--dep-skip=false rides the input as DepSkip, pinned end to end by the
// knob's own test below). The refusal breaks the chain into the canceled
// stop before anything was started: no worktree is created, no cleanup ever
// runs, the error names both the dependency and the state that broke the
// chain — and it is the cancellation close ("this run was canceled"), not
// the raw workflow failure the break used to be.
func TestDependentRunBreaksOnRefusedStop(t *testing.T) {
	off := false
	for _, c := range []struct {
		name   string
		step   depProbeStep
		state  string
		noSkip func(*config.DependencyConfig)
	}{
		{"failed", depProbeStep{probe: activities.DependencyProbe{Terminal: true, Status: "failed"}}, "failed", func(d *config.DependencyConfig) { d.SkipFailed = &off }},
		{"canceled", depProbeStep{probe: activities.DependencyProbe{Terminal: true, Status: "canceled"}}, "canceled", func(d *config.DependencyConfig) { d.SkipCanceled = &off }},
		{"terminated", depProbeStep{probe: activities.DependencyProbe{Terminal: true, Status: "terminated"}}, "terminated", func(d *config.DependencyConfig) { d.SkipCanceled = &off }},
		{"timed out", depProbeStep{probe: activities.DependencyProbe{Terminal: true, Status: "timed out"}}, "timed out", func(d *config.DependencyConfig) { d.SkipStuck = &off }},
		{"parked", depProbeStep{probe: activities.DependencyProbe{Terminal: true, Completed: true, Result: ParkedResult("needs the maintainer"), Status: "completed"}}, "parked", func(d *config.DependencyConfig) { d.SkipParked = &off }},
	} {
		t.Run(c.name, func(t *testing.T) {
			env := newTestEnv(t)
			probe := &depProbeRecorder{env: env, script: []depProbeStep{c.step}}
			probe.record()
			created, cleaned := stubDormantWorktree(env)

			in := baseInput()
			in.DependsOn = "tf-issue-41"
			in.Dependency = config.DependencyConfig{FallbackBranch: "release-base"}
			c.noSkip(&in.Dependency)
			env.ExecuteWorkflow(FeatureDevWorkflow, in)

			err := env.GetWorkflowError()
			if err == nil {
				t.Fatal("want the workflow to stop on the refused dependency")
			}
			for _, want := range []string{"chain is broken", "this run was canceled", c.state} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("stop error = %v, want the canceled break diagnostic naming %q", err, c.state)
				}
			}
			if strings.Contains(err.Error(), "this run failed") || strings.Contains(err.Error(), ErrAwaitingMaintainer.Error()) {
				t.Errorf("stop error = %v — the break is the canceled stop, not the raw failure and not a park", err)
			}
			if *created != 0 || *cleaned != 0 {
				t.Errorf("worktree created %d times, cleaned %d times — a broken chain must stop before anything was started", *created, *cleaned)
			}
		})
	}

	// The replay pin: the break replaces the recorded raw workflow failure
	// — a Failed close carrying the "chain is broken" error — with a
	// cancellation close, so it rides its own version marker. A recorded
	// break replaying against the marker's absence fails again,
	// byte-identically, instead of replaying into a nondeterministic
	// cancellation.
	t.Run("a pre-marker replay fails again, raw", func(t *testing.T) {
		env := newTestEnv(t)
		probe := &depProbeRecorder{env: env, script: []depProbeStep{
			{probe: activities.DependencyProbe{Terminal: true, Status: "failed"}},
		}}
		probe.record()
		created, cleaned := stubDormantWorktree(env)
		env.OnGetVersion(chainBreakCanceledChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)

		in := baseInput()
		in.DependsOn = "tf-issue-41"
		// The refusing knob is what reaches the break path at all — the
		// default releases — so the replay carries the same refusal.
		off := false
		in.Dependency = config.DependencyConfig{FallbackBranch: "release-base", SkipFailed: &off}
		env.ExecuteWorkflow(FeatureDevWorkflow, in)

		err := env.GetWorkflowError()
		if err == nil {
			t.Fatal("want the workflow to fail on the replayed break")
		}
		for _, want := range []string{"chain is broken", "this run failed", "failed"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("break error = %v, want the raw failure diagnostic naming the state", err)
			}
		}
		if strings.Contains(err.Error(), "this run was canceled") || strings.Contains(err.Error(), ErrAwaitingMaintainer.Error()) {
			t.Errorf("break error = %v — the pre-marker replay is the raw failure, not the canceled stop and not a park", err)
		}
		if *created != 0 || *cleaned != 0 {
			t.Errorf("worktree created %d times, cleaned %d times — a broken chain must fail before anything was started", *created, *cleaned)
		}
	})
}

// TestDependentRunCapsFailingProbes pins the transient-error ceiling: a
// permanently failing probe retries once per poll interval until the
// consecutive-failure cap, then fails the run loudly instead of pending
// forever.
func TestDependentRunCapsFailingProbes(t *testing.T) {
	env := newTestEnv(t)
	probe := &depProbeRecorder{env: env, script: []depProbeStep{
		{err: errors.New("probe exploded")},
	}}
	probe.record()
	created, cleaned := stubDormantWorktree(env)

	in := baseInput()
	in.DependsOn = "tf-issue-41"
	env.ExecuteWorkflow(FeatureDevWorkflow, in)

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow to fail at the probe-failure cap")
	}
	want := fmt.Sprintf("failed %d probes in a row", maxConsecutiveTimeouts)
	if !strings.Contains(err.Error(), want) {
		t.Errorf("error = %v, want the cap diagnostic %q", err, want)
	}
	if len(probe.ids) != maxConsecutiveTimeouts {
		t.Errorf("probe calls = %d, want exactly the cap (%d)", len(probe.ids), maxConsecutiveTimeouts)
	}
	if *created != 0 || *cleaned != 0 {
		t.Errorf("worktree created %d times, cleaned %d times — a capped-out gate fails before anything was started", *created, *cleaned)
	}
}

// TestDependentRunStampsCanceledOnBreak pins the visibility contract of the
// wait and the break: the gate upserts WingsDependsOn (what `wings list`
// renders) and stamps WingsStatus pending while it waits — the value that
// says a run is live but owns no work — and when the chain breaks the stop
// stamps WingsStatus canceled over it, the gate's own stamp (stopCanceled
// stamps before the error propagates), so even a run replaying without the
// CompleteGreen registration reads broken, not pending. CompleteGreen
// re-stamps the same canceled at the choke point.
func TestDependentRunStampsCanceledOnBreak(t *testing.T) {
	off := false
	env := newTestEnv(t)
	probe := &depProbeRecorder{env: env, script: []depProbeStep{
		{probe: activities.DependencyProbe{Status: "running"}},
		{probe: activities.DependencyProbe{Terminal: true, Status: "failed"}},
	}}
	probe.record()
	stubDormantWorktree(env)

	// Mid-wait, deep inside the fallback wait and before the breaking
	// re-probe, the run reads pending.
	var mid depVisSnapshot
	env.RegisterDelayedCallback(func() {
		val, err := env.QueryWorkflow("vis")
		if err != nil {
			t.Errorf("mid-wait vis query: %v", err)
		} else if err := val.Get(&mid); err != nil {
			t.Errorf("decode mid-wait vis snapshot: %v", err)
		}
	}, time.Minute)

	in := baseInput()
	in.DependsOn = "tf-issue-41"
	in.Dependency = config.DependencyConfig{FallbackBranch: "release-base", SkipFailed: &off}
	final := runDepVisProbe(t, env, FeatureDevWorkflow, in)

	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "chain is broken") {
		t.Fatalf("workflow error = %v, want the canceled break", err)
	}
	if mid.Status != string(StatusPending) {
		t.Errorf("mid-wait WingsStatus = %q, want %q — the during-wait stamp that says the run owns no work", mid.Status, StatusPending)
	}
	if mid.DependsOn != in.DependsOn {
		t.Errorf("mid-wait WingsDependsOn = %q, want %q", mid.DependsOn, in.DependsOn)
	}
	if final.Status != string(StatusCanceled) {
		t.Errorf("final WingsStatus = %q, want %q — the canceled stop's stamp over the during-wait pending", final.Status, StatusCanceled)
	}
	if final.DependsOn != in.DependsOn {
		t.Errorf("WingsDependsOn = %q, want %q", final.DependsOn, in.DependsOn)
	}
}

// TestNonDependentRunNeverProbes pins that an empty DependsOn skips the
// gate entirely: no CheckDependencyActivity call, and the worktree's
// BaseBranch stays empty — a plain fresh run's shape, unchanged.
func TestNonDependentRunNeverProbes(t *testing.T) {
	env := newTestEnv(t)
	probe := &depProbeRecorder{env: env, script: []depProbeStep{
		{probe: activities.DependencyProbe{Terminal: true, Status: "failed"}},
	}}
	probe.record()
	created, _ := stubDependentHappyPath(t, env)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(probe.ids) != 0 {
		t.Errorf("probe calls = %v, want none — the gate is skipped without a dependency", probe.ids)
	}
	if created.BaseBranch != "" {
		t.Errorf("worktree BaseBranch = %q, want empty — a fresh run starts from HEAD", created.BaseBranch)
	}
	env.AssertExpectations(t)
}

// TestDependencyReleases pins the release table the gate reads: the knob
// (skip) is the whole decision while it is present — unset (the arg absent)
// and explicitly true are the same release-past-everything default, an
// explicit false refuses every stopped state. With the arg absent the
// config's own posture applies: a section explicitly disabled refuses every
// stopped state, otherwise each stopped state releases past its
// skip_<state> key — defaulted on, so a plain section with a fallback
// branch releases past all of them. Paused (has not stopped) and a vanished
// id ("not found" — a broken submit, never a state to release past) refuse
// structurally, whatever the knob says, and a release's nowhere-to-land is
// the gate's face, not this predicate's.
func TestDependencyReleases(t *testing.T) {
	on := true
	off := false
	full := config.DependencyConfig{FallbackBranch: "release-base"}
	zero := config.DependencyConfig{}
	disabled := config.DependencyConfig{FallbackBranch: "release-base", Enabled: &off}
	noParked := config.DependencyConfig{FallbackBranch: "release-base", SkipParked: &off}
	noFailed := config.DependencyConfig{FallbackBranch: "release-base", SkipFailed: &off}
	noCanceled := config.DependencyConfig{FallbackBranch: "release-base", SkipCanceled: &off}
	allOff := config.DependencyConfig{
		FallbackBranch: "release-base",
		SkipParked:     &off,
		SkipFailed:     &off,
		SkipStuck:      &off,
		SkipCanceled:   &off,
	}

	for _, c := range []struct {
		name  string
		cfg   config.DependencyConfig
		state string
		skip  *bool
		want  bool
	}{
		{"the default releases parked", full, "parked", nil, true},
		{"the default releases failed", full, "failed", nil, true},
		{"the default releases timed out", full, "timed out", nil, true},
		{"the default releases canceled", full, "canceled", nil, true},
		{"the default releases terminated", full, "terminated", nil, true},
		{"the default releases past a zero section's park", zero, "parked", nil, true},
		{"the default releases past a zero section's failure", zero, "failed", nil, true},
		{"the default releases past a zero section's timeout", zero, "timed out", nil, true},
		{"the default releases past a zero section's cancelation", zero, "canceled", nil, true},
		{"the default releases past a zero section's termination", zero, "terminated", nil, true},
		{"an explicit true releases parked", zero, "parked", &on, true},
		{"an explicit true releases failed", zero, "failed", &on, true},
		{"an explicit true releases timed out", zero, "timed out", &on, true},
		{"an explicit true releases canceled", zero, "canceled", &on, true},
		{"an explicit true releases terminated", zero, "terminated", &on, true},
		{"an explicit true releases past a disabled section's park", disabled, "parked", &on, true},
		{"an explicit true releases past a disabled section's failure", disabled, "failed", &on, true},
		{"an explicit false refuses parked", full, "parked", &off, false},
		{"an explicit false refuses failed", full, "failed", &off, false},
		{"an explicit false refuses timed out", full, "timed out", &off, false},
		{"an explicit false refuses canceled", full, "canceled", &off, false},
		{"an explicit false refuses terminated", full, "terminated", &off, false},
		{"an explicit false refuses past a zero section", zero, "failed", &off, false},
		{"an explicit false overrides skip_failed true", func() config.DependencyConfig {
			f := full
			f.SkipFailed = &on
			return f
		}(), "failed", &off, false},
		{"skip_parked false refuses only parked", noParked, "parked", nil, false},
		{"skip_parked false releases failed", noParked, "failed", nil, true},
		{"skip_failed false refuses failed", noFailed, "failed", nil, false},
		{"skip_failed false releases parked", noFailed, "parked", nil, true},
		{"skip_canceled false refuses canceled", noCanceled, "canceled", nil, false},
		{"skip_canceled false refuses terminated too", noCanceled, "terminated", nil, false},
		{"skip_canceled false releases timed out", noCanceled, "timed out", nil, true},
		{"every skip flag false refuses everything", allOff, "parked", nil, false},
		{"every skip flag false refuses everything too", allOff, "canceled", nil, false},
		{"a disabled section refuses parked", disabled, "parked", nil, false},
		{"a disabled section refuses failed", disabled, "failed", nil, false},
		{"a disabled section refuses timed out", disabled, "timed out", nil, false},
		{"a disabled section refuses canceled", disabled, "canceled", nil, false},
		{"a disabled section refuses terminated", disabled, "terminated", nil, false},
		{"an explicit true overrides a disabled section's refusal — the knob is the whole decision", disabled, "failed", &on, true},
		{"an explicit false overrides a releasing section", full, "parked", &off, false},
		{"paused is outside every skip set", full, "paused", nil, false},
		{"paused refuses even with an explicit true", full, "paused", &on, false},
		{"a vanished id is outside every skip set", full, "not found", nil, false},
		{"a vanished id refuses even with an explicit true", full, "not found", &on, false},
		{"a vanished id refuses even past a zero section", zero, "not found", &on, false},
		{"an unknown status refuses", full, "completed", nil, false},
		{"an unknown status refuses even with an explicit true", full, "completed", &on, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := DependencyReleases(c.cfg, c.state, c.skip); got != c.want {
				t.Errorf("DependencyReleases(%+v, %q, skip=%v) = %v, want %v", c.cfg, c.state, c.skip, got, c.want)
			}
		})
	}
}

// TestDependentRunReleasesPastParkedDependency pins the release path end to
// end: a dependency that stopped in a skip-listed state does not stop the
// run — the gate starts it anyway from the resolved fallback branch
// (injected as the worktree's BaseBranch, exactly like an approving
// dependency's preserved branch), and the dependent starts its work rather
// than breaking. The default knob releases the parked completion now, so
// the plain section needs no flag at all; the explicit true is the
// identical release the CLI's `--dep-skip=true` spells.
func TestDependentRunReleasesPastParkedDependency(t *testing.T) {
	t.Run("the default knob releases the parked completion", func(t *testing.T) {
		env := newTestEnv(t)
		probe := &depProbeRecorder{env: env, script: []depProbeStep{
			{probe: activities.DependencyProbe{Terminal: true, Completed: true, Result: ParkedResult("needs the maintainer"), Status: "completed"}},
		}}
		probe.record()
		created, rec := stubDependentHappyPath(t, env)

		in := baseInput()
		in.DependsOn = "tf-issue-41"
		in.Dependency = config.DependencyConfig{FallbackBranch: "release-base"}
		env.ExecuteWorkflow(FeatureDevWorkflow, in)

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v — the default release must fire, not break", err)
		}
		if len(probe.ids) != 1 {
			t.Errorf("probe calls = %v, want exactly one", probe.ids)
		}
		if created.BaseBranch != "release-base" {
			t.Errorf("worktree BaseBranch = %q, want the resolved fallback branch", created.BaseBranch)
		}
		if len(rec.inputs) == 0 {
			t.Fatal("no agent round ran — a released run starts its work")
		}
		env.AssertExpectations(t)
	})

	t.Run("an explicit dep-skip=true releases the parked completion identically", func(t *testing.T) {
		env := newTestEnv(t)
		probe := &depProbeRecorder{env: env, script: []depProbeStep{
			{probe: activities.DependencyProbe{Terminal: true, Completed: true, Result: ParkedResult("needs the maintainer"), Status: "completed"}},
		}}
		probe.record()
		created, _ := stubDependentHappyPath(t, env)

		in := baseInput()
		in.DependsOn = "tf-issue-41"
		on := true
		in.Dependency = config.DependencyConfig{FallbackBranch: "release-base"}
		in.DepSkip = &on
		env.ExecuteWorkflow(FeatureDevWorkflow, in)

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v — the explicit release must fire", err)
		}
		if created.BaseBranch != "release-base" {
			t.Errorf("worktree BaseBranch = %q, want the resolved fallback branch", created.BaseBranch)
		}
		env.AssertExpectations(t)
	})
}

// TestDependentRunReleaseStampsStartedAt pins the released child's clock:
// a release past a stopped dependency stamps WingsStartedAt exactly like an
// approving dependency does — TIME bills from the gate's release, not the
// wait — and the stamp is the chain-break marker's second face: a
// pre-marker release (the recorded chain breaks having no stamp to replay)
// releases without it, so replay neither wedges on the new command nor
// rewrites an old run's clock.
func TestDependentRunReleaseStampsStartedAt(t *testing.T) {
	steps := []depProbeStep{
		{probe: activities.DependencyProbe{Terminal: true, Completed: true, Result: ParkedResult("needs the maintainer"), Status: "completed"}},
	}

	t.Run("the released run stamps WingsStartedAt", func(t *testing.T) {
		env := newTestEnv(t)
		probe := &depProbeRecorder{env: env, script: steps}
		probe.record()
		stubDependentHappyPath(t, env)

		in := baseInput()
		in.DependsOn = "tf-issue-41"
		in.Dependency = config.DependencyConfig{FallbackBranch: "release-base"}
		final := runDepVisProbe(t, env, FeatureDevWorkflow, in)

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v — the default release must fire", err)
		}
		if final.StartedAt.IsZero() {
			t.Error("WingsStartedAt absent, want the release stamp — the released child bills TIME from the gate's release, not the wait")
		}
		env.AssertExpectations(t)
	})

	t.Run("a pre-marker replay releases without the stamp", func(t *testing.T) {
		env := newTestEnv(t)
		// The wrapper registers before any mock — the environment refuses
		// a registration once a workflow mock exists — then the version
		// mock arms before the run: the recorded history carrying no
		// chain-break marker, GetVersion hands back the default, and the
		// release path must not issue the stamp command.
		run := registerDepVisProbe(env, FeatureDevWorkflow)
		env.OnGetVersion(chainBreakCanceledChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
		probe := &depProbeRecorder{env: env, script: steps}
		probe.record()
		stubDependentHappyPath(t, env)

		in := baseInput()
		in.DependsOn = "tf-issue-41"
		in.Dependency = config.DependencyConfig{FallbackBranch: "release-base"}
		final := run(in)

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v — a release replays even pre-marker", err)
		}
		if !final.StartedAt.IsZero() {
			t.Errorf("WingsStartedAt = %v, want absent — a pre-marker release records no stamp", final.StartedAt)
		}
		env.AssertExpectations(t)
	})
}

// TestDependentRunSkipKnobPastStoppedDependency pins the --dep-skip knob
// end to end (riding the input as DepSkip): the default — the arg absent —
// releases past every stopped state whatever the section's per-state skip
// flags say, so the run starts from the fallback branch like any released
// run. An explicit false is the global refusal: every stopped state breaks
// the chain into the canceled stop. With the arg absent the section's own
// posture still applies beneath the defaults — enabled: false is the
// whole-section refusal, end to end the same canceled break. The knob is
// not a license against a vanished id — a "not found" probe breaks the
// chain under every knob — and a release with nowhere to land (an empty
// fallback branch) stops canceled too.
func TestDependentRunSkipKnobPastStoppedDependency(t *testing.T) {
	on := true
	off := false

	t.Run("a section left disabled refuses into the canceled stop", func(t *testing.T) {
		// The knob absent, the config's own posture applies: enabled: false
		// is the whole-section refusal — the same canceled break an explicit
		// skip=false rides (the knob's table pins the row; this is the gate
		// face end to end).
		env := newTestEnv(t)
		probe := &depProbeRecorder{env: env, script: []depProbeStep{
			{probe: activities.DependencyProbe{Terminal: true, Status: "failed"}},
		}}
		probe.record()
		created, cleaned := stubDormantWorktree(env)

		in := baseInput()
		in.DependsOn = "tf-issue-41"
		disabled := false
		in.Dependency = config.DependencyConfig{Enabled: &disabled, FallbackBranch: "skip-base"}
		env.ExecuteWorkflow(FeatureDevWorkflow, in)

		err := env.GetWorkflowError()
		if err == nil || !strings.Contains(err.Error(), "chain is broken") || !strings.Contains(err.Error(), "this run was canceled") {
			t.Fatalf("workflow error = %v, want the canceled break — a section left disabled refuses with the arg absent", err)
		}
		if *created != 0 || *cleaned != 0 {
			t.Errorf("worktree created %d times, cleaned %d times — the refusal fires before anything started", *created, *cleaned)
		}
		env.AssertExpectations(t)
	})

	t.Run("an explicit dep-skip=true releases past a disabled section's parked completion", func(t *testing.T) {
		env := newTestEnv(t)
		probe := &depProbeRecorder{env: env, script: []depProbeStep{
			{probe: activities.DependencyProbe{Terminal: true, Completed: true, Result: ParkedResult("needs the maintainer"), Status: "completed"}},
		}}
		probe.record()
		created, _ := stubDependentHappyPath(t, env)

		in := baseInput()
		in.DependsOn = "tf-issue-41"
		disabled := false
		in.Dependency = config.DependencyConfig{Enabled: &disabled, FallbackBranch: "skip-base"}
		in.DepSkip = &on
		env.ExecuteWorkflow(FeatureDevWorkflow, in)

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v — the explicit release covers the park whatever the section says", err)
		}
		if created.BaseBranch != "skip-base" {
			t.Errorf("worktree BaseBranch = %q, want the resolved fallback branch", created.BaseBranch)
		}
		env.AssertExpectations(t)
	})

	t.Run("an explicit dep-skip=false refuses a failed dependency into the canceled stop", func(t *testing.T) {
		env := newTestEnv(t)
		probe := &depProbeRecorder{env: env, script: []depProbeStep{
			{probe: activities.DependencyProbe{Terminal: true, Status: "failed"}},
		}}
		probe.record()
		created, cleaned := stubDormantWorktree(env)

		in := baseInput()
		in.DependsOn = "tf-issue-41"
		in.Dependency = config.DependencyConfig{FallbackBranch: "skip-base"}
		in.DepSkip = &off
		env.ExecuteWorkflow(FeatureDevWorkflow, in)

		err := env.GetWorkflowError()
		if err == nil || !strings.Contains(err.Error(), "chain is broken") || !strings.Contains(err.Error(), "this run was canceled") {
			t.Fatalf("workflow error = %v, want the canceled break — an explicit false refuses the release", err)
		}
		if strings.Contains(err.Error(), ErrAwaitingMaintainer.Error()) {
			t.Errorf("break error = %v — the break is the canceled stop, not a park", err)
		}
		if *created != 0 || *cleaned != 0 {
			t.Errorf("worktree created %d times, cleaned %d times — the refusal fires before anything started", *created, *cleaned)
		}
	})

	t.Run("a release with no fallback branch stops canceled — nowhere to land", func(t *testing.T) {
		// The submit resolves the branch for every chained run (runstart),
		// so an empty branch here is hand-crafted or legacy input — the
		// loud refusal is the replay-safe direction: nowhere to land is a
		// canceled stop before any worktree, branch, or round existed.
		env := newTestEnv(t)
		probe := &depProbeRecorder{env: env, script: []depProbeStep{
			{probe: activities.DependencyProbe{Terminal: true, Status: "failed"}},
		}}
		probe.record()
		created, cleaned := stubDormantWorktree(env)

		in := baseInput()
		in.DependsOn = "tf-issue-41"
		in.Dependency = config.DependencyConfig{}
		env.ExecuteWorkflow(FeatureDevWorkflow, in)

		err := env.GetWorkflowError()
		if err == nil || !strings.Contains(err.Error(), "the release has nowhere to land") {
			t.Fatalf("workflow error = %v, want the nowhere-to-land refusal", err)
		}
		if strings.Contains(err.Error(), "forced release") || strings.Contains(err.Error(), ErrAwaitingMaintainer.Error()) {
			t.Errorf("stop error = %v — the release knob is gone; the refusal is the canceled stop, not the forced-release failure or a park", err)
		}
		if *created != 0 || *cleaned != 0 {
			t.Errorf("worktree created %d times, cleaned %d times — the refusal fires before anything started", *created, *cleaned)
		}
	})

	t.Run("the knob does not release past a vanished id", func(t *testing.T) {
		env := newTestEnv(t)
		probe := &depProbeRecorder{env: env, script: []depProbeStep{
			{probe: activities.DependencyProbe{Terminal: true, Status: "not found"}},
		}}
		probe.record()
		created, cleaned := stubDormantWorktree(env)

		in := baseInput()
		in.DependsOn = "tf-issue-41"
		in.Dependency = config.DependencyConfig{FallbackBranch: "skip-base"}
		in.DepSkip = &on
		env.ExecuteWorkflow(FeatureDevWorkflow, in)

		err := env.GetWorkflowError()
		if err == nil || !strings.Contains(err.Error(), "chain is broken") || !strings.Contains(err.Error(), "this run was canceled") {
			t.Fatalf("workflow error = %v, want the canceled break — a vanished id is a broken submit, never a state to release past", err)
		}
		if *created != 0 || *cleaned != 0 {
			t.Errorf("worktree created %d times, cleaned %d times — a broken chain must stop before anything was started", *created, *cleaned)
		}
	})
}

// TestDependentRunWaitsOutPausedDependency pins that paused is not a stop:
// the gate keeps polling a paused dependency — even with every skip flag
// explicitly refused, since paused is outside every skip set — until it
// resumes and approves, and the run then starts from the dependency's
// preserved branch.
func TestDependentRunWaitsOutPausedDependency(t *testing.T) {
	env := newTestEnv(t)
	probe := &depProbeRecorder{env: env, script: []depProbeStep{
		{probe: activities.DependencyProbe{Status: "paused"}},
		{probe: activities.DependencyProbe{Status: "running"}},
		{probe: activities.DependencyProbe{Terminal: true, Completed: true, Result: "wings/issue-41-1", Status: "completed"}},
		{probe: activities.DependencyProbe{Terminal: true, Completed: true, Result: "wings/issue-41-1", Status: "completed"}},
	}}
	probe.record()
	created, _ := stubDependentHappyPath(t, env)

	in := baseInput()
	in.DependsOn = "tf-issue-41"
	off := false
	in.Dependency = config.DependencyConfig{
		FallbackBranch: "release-base",
		SkipParked:     &off,
		SkipFailed:     &off,
		SkipStuck:      &off,
		SkipCanceled:   &off,
	}
	env.ExecuteWorkflow(FeatureDevWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v — a paused dependency must be waited out, not released past or failed", err)
	}
	if len(probe.ids) != 3 {
		t.Errorf("probe calls = %d (%v), want paused polled, then running, then the approval", len(probe.ids), probe.ids)
	}
	if created.BaseBranch != "wings/issue-41-1" {
		t.Errorf("worktree BaseBranch = %q, want the dependency's preserved branch once it approved", created.BaseBranch)
	}
	env.AssertExpectations(t)
}

// TestDependentRunPokeReleasesGate pins the poke-when-done release: the
// wakeup signal the dependency's CompleteGreen sends lands seconds into
// the wait — long before any fallback-scale timer — the gate re-probes at
// once and starts, stamping WingsStartedAt as the run's first moment of
// real work.
func TestDependentRunPokeReleasesGate(t *testing.T) {
	env := newTestEnv(t)
	probe := &depProbeRecorder{env: env, script: []depProbeStep{
		{probe: activities.DependencyProbe{Status: "running"}},
		{probe: activities.DependencyProbe{Terminal: true, Completed: true, Result: "wings/issue-41-1", Status: "completed"}},
	}}
	probe.record()
	stubDependentHappyPath(t, env)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow("wakeup", "") }, 5*time.Second)

	in := baseInput()
	in.DependsOn = "tf-issue-41"
	start := env.Now()
	final := runDepVisProbe(t, env, FeatureDevWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	// Under a minute: the signal plus one release-grace wait — not the
	// 30-minute fallback, and not even the legacy minute poll.
	if elapsed := env.Now().Sub(start); elapsed >= time.Minute {
		t.Errorf("run released after %v, want the poke's grace cadence (signal, then one re-probe)", elapsed)
	}
	if len(probe.ids) != 2 {
		t.Errorf("probe calls = %d (%v), want the initial poll then the poke-triggered re-probe", len(probe.ids), probe.ids)
	}
	if final.StartedAt.IsZero() {
		t.Error("WingsStartedAt absent, want the release stamp — runtime bills from the gate's release, not the dispatch")
	}
	env.AssertExpectations(t)
}

// TestDependentRunPokeGraceIsBounded pins what a poke buys: one signal
// grants the grace cadence for a bounded stretch — the poked gate keeps
// re-probing through misses, but once the grant runs out the wait falls
// back to the long timer instead of re-probing forever.
func TestDependentRunPokeGraceIsBounded(t *testing.T) {
	env := newTestEnv(t)
	// The grant covers the poke's own re-probe plus maxPostPokeProbes
	// grace waits' worth after it; the approving probe lands one wait
	// later, on the fallback.
	script := make([]depProbeStep, 0, maxPostPokeProbes+3)
	for i := 0; i < maxPostPokeProbes+2; i++ {
		script = append(script, depProbeStep{probe: activities.DependencyProbe{Status: "running"}})
	}
	script = append(script, depProbeStep{probe: activities.DependencyProbe{
		Terminal: true, Completed: true, Result: "wings/issue-41-1", Status: "completed"}})
	probe := &depProbeRecorder{env: env, script: script}
	probe.record()
	stubDependentHappyPath(t, env)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow("wakeup", "") }, 5*time.Second)

	in := baseInput()
	in.DependsOn = "tf-issue-41"
	start := env.Now()
	runDepVisProbe(t, env, FeatureDevWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	// The initial poll, maxPostPokeProbes+1 probes at the grace cadence
	// while the dependency stays running, then — the grant spent — the
	// approving probe on the fallback timer.
	if len(probe.ids) != maxPostPokeProbes+3 {
		t.Errorf("probe calls = %d (%v), want the initial poll, %d grace probes, and the approving fallback probe", len(probe.ids), probe.ids, maxPostPokeProbes+1)
	}
	if elapsed := env.Now().Sub(start); elapsed < depFallbackInterval || elapsed >= 2*depFallbackInterval {
		t.Errorf("run released after %v, want exactly one fallback wait after the grant runs out (%d grace probes, then the approving fallback probe)", elapsed, maxPostPokeProbes)
	}
	env.AssertExpectations(t)
}

// TestDependentRunFallbackReleasesGate pins the no-poke path: an
// ungraceful dependency death leaves nothing to signal, and the gate still
// releases on the long fallback wait instead of pending forever.
func TestDependentRunFallbackReleasesGate(t *testing.T) {
	env := newTestEnv(t)
	probe := &depProbeRecorder{env: env, script: []depProbeStep{
		{probe: activities.DependencyProbe{Status: "running"}},
		{probe: activities.DependencyProbe{Terminal: true, Completed: true, Result: "wings/issue-41-1", Status: "completed"}},
	}}
	probe.record()
	stubDependentHappyPath(t, env)

	in := baseInput()
	in.DependsOn = "tf-issue-41"
	start := env.Now()
	runDepVisProbe(t, env, FeatureDevWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if elapsed := env.Now().Sub(start); elapsed < depFallbackInterval {
		t.Errorf("run released after %v, want the fallback wait — nothing poked the gate", elapsed)
	}
	if len(probe.ids) != 2 {
		t.Errorf("probe calls = %d (%v), want one poll then the fallback re-probe", len(probe.ids), probe.ids)
	}
	env.AssertExpectations(t)
}

// TestDependentRunLegacyReplayGate pins the replay contract of the second
// generation: with the dependency-gate-wakeup marker absent from the
// recorded history — GetVersion hands back the default — the gate waits
// out the frozen minute poll, the wrapper never pokes, and no
// WingsStartedAt stamp exists, so an in-flight run replaying on an
// upgraded worker neither wedges on new commands nor changes its clock.
func TestDependentRunLegacyReplayGate(t *testing.T) {
	env := newTestEnv(t)
	poke := &depPokeRecorder{env: env}
	probe := &depProbeRecorder{env: env, script: []depProbeStep{
		{probe: activities.DependencyProbe{Status: "running"}},
		{probe: activities.DependencyProbe{Terminal: true, Completed: true, Result: "wings/issue-41-1", Status: "completed"}},
	}}
	probe.record()
	poke.record()
	stubDependentHappyPath(t, env)

	// Ordering is forced here rather than through runDepVisProbe: the
	// environment refuses workflow registrations once a workflow mock
	// exists, so the wrapper registers first and the version mock — the
	// recorded history carrying no dependency-gate-wakeup marker, GetVersion
	// hands back the default — lands between registration and execution.
	final := new(depVisSnapshot)
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context, input PipelineInput) (string, error) {
		_, err := CompleteGreen(FeatureDevWorkflow)(ctx, input)
		*final = readDepVis(ctx)
		return "", err
	}, workflow.RegisterOptions{Name: "legacyDepProbe"})
	env.OnGetVersion(dependencyWakeupChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)

	in := baseInput()
	in.DependsOn = "tf-issue-41"
	start := env.Now()
	env.ExecuteWorkflow("legacyDepProbe", in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	elapsed := env.Now().Sub(start)
	if elapsed < depPollInterval || elapsed >= depFallbackInterval {
		t.Errorf("run released after %v, want the legacy minute poll (>= %v) and not the new fallback (< %v)", elapsed, depPollInterval, depFallbackInterval)
	}
	if len(probe.ids) != 2 {
		t.Errorf("probe calls = %d (%v), want one poll then the legacy re-probe", len(probe.ids), probe.ids)
	}
	if len(poke.ids) != 0 {
		t.Errorf("poke calls = %v, want none — a legacy replay runs without the release poke", poke.ids)
	}
	if !final.StartedAt.IsZero() {
		t.Errorf("WingsStartedAt = %v, want absent — a legacy replay records no release stamp", final.StartedAt)
	}
}

// TestCompleteGreenPokesDependents pins the release poke at the
// CompleteGreen choke point: a run reaching a terminal state — approved
// and parked alike — pokes the dependents waiting on it, naming this run's
// own workflow id (what their WingsDependsOn attribute matches), and a
// failed poke leaves the run's own outcome and stamps untouched, the
// fallback poll being the release path it falls back to.
func TestCompleteGreenPokesDependents(t *testing.T) {
	t.Run("an approved run pokes its dependents", func(t *testing.T) {
		env := newTestEnv(t)
		poke := &depPokeRecorder{env: env}
		stubWorktree(t, env)
		rec := &agentRecorder{env: env}
		rec.record()
		rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
		rev.record()
		stubTestPhase(env)
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()
		poke.record()

		selfID, branch, final := runPokeProbe(t, env, CompleteGreen(FeatureDevWorkflow), baseInput())

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if branch != "wings/issue-42-1" {
			t.Errorf("workflow branch = %q, want the preserved branch", branch)
		}
		if len(poke.ids) != 1 || poke.ids[0] != selfID {
			t.Errorf("poke ids = %v, want exactly one naming this run (%q)", poke.ids, selfID)
		}
		if final.Status != string(StatusApproved) {
			t.Errorf("final WingsStatus = %q, want %q — the poke sits beside the terminal stamp, not over it", final.Status, StatusApproved)
		}
		env.AssertExpectations(t)
	})

	t.Run("a parked run pokes its dependents too", func(t *testing.T) {
		env := newTestEnv(t)
		poke := &depPokeRecorder{env: env}
		stubWorktree(t, env)
		rec := &agentRecorder{env: env}
		rec.record()
		rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
			{NeedsMaintainer: true, Comments: "needs the maintainer's secret"},
		}}
		rev.record()
		stubTestPhase(env)
		poke.record()

		selfID, branch, _ := runPokeProbe(t, env, CompleteGreen(FeatureDevWorkflow), baseInput())

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if !IsParkedResult(branch) {
			t.Errorf("workflow branch = %q, want a green completion carrying the park marker", branch)
		}
		if len(poke.ids) != 1 || poke.ids[0] != selfID {
			t.Errorf("poke ids = %v, want exactly one naming this run (%q) — a parked dependency still breaks the chain, and the dependent learns it in seconds", poke.ids, selfID)
		}
		env.AssertExpectations(t)
	})

	t.Run("a failed poke leaves the run's outcome untouched", func(t *testing.T) {
		env := newTestEnv(t)
		poke := &depPokeRecorder{env: env, stubErr: errors.New("visibility store down")}
		stubWorktree(t, env)
		rec := &agentRecorder{env: env}
		rec.record()
		rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
		rev.record()
		stubTestPhase(env)
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("wings/issue-42-1", nil).Once()
		poke.record()

		_, branch, final := runPokeProbe(t, env, CompleteGreen(FeatureDevWorkflow), baseInput())

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v, want the poke failure swallowed — the gate's fallback poll is the release path it drops back to", err)
		}
		if branch != "wings/issue-42-1" {
			t.Errorf("workflow branch = %q, want the preserved branch unchanged by the failed poke", branch)
		}
		if final.Status != string(StatusApproved) {
			t.Errorf("final WingsStatus = %q, want %q", final.Status, StatusApproved)
		}
		env.AssertExpectations(t)
	})
}

// dependencyBaseFixtureRepo builds a real repository carrying the renamed
// base the probe hands a chained run — the surviving ref the incident's
// preserve step left behind (aborted/issue-surface-preflight) — so the
// workflow-level pins can require the injected BaseBranch to resolve in
// the run's own repo.
func dependencyBaseFixtureRepo(t *testing.T) string {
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
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("base\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	git("add", "-A")
	git("-c", "user.name=wings", "-c", "user.email=wings@local", "commit", "-q", "-m", "base")
	git("branch", "aborted/issue-surface-preflight")
	return repo
}

// TestDependentRunStartsFromResolvedDependencyBase pins the incident's
// fix at the workflow seam: the gate's probe dispatch carries the
// dependency id together with this run's repo path — the field that lets
// the real probe verify the dependency's published base against the repo
// and re-resolve wings' renames (pinned activities-side) — and the base
// the probe returns lands as the worktree's BaseBranch, a ref that
// resolves in the run's own repository. The dead dash-shutdown shape — a
// dead feat/ result reaching worktree creation as a raw git exit 128 —
// must be unreachable from here.
func TestDependentRunStartsFromResolvedDependencyBase(t *testing.T) {
	repo := dependencyBaseFixtureRepo(t)
	env := newTestEnv(t)
	// The scripted result is the re-resolved base — what the real probe
	// returns once it has verified it resolves in repo.
	probe := &depProbeRecorder{env: env, script: []depProbeStep{
		{probe: activities.DependencyProbe{Terminal: true, Completed: true, Result: "aborted/issue-surface-preflight", Status: "completed"}},
	}}
	probe.record()
	created, _ := stubDependentHappyPath(t, env)

	in := baseInput()
	in.RepoPath = repo
	in.DependsOn = "tf-issue-surface-preflight"
	env.ExecuteWorkflow(FeatureDevWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(probe.inputs) != 1 {
		t.Fatalf("probe calls = %d, want exactly one", len(probe.inputs))
	}
	if want := (activities.DependencyProbeInput{WorkflowID: "tf-issue-surface-preflight", RepoPath: repo}); probe.inputs[0] != want {
		t.Errorf("probe input = %+v, want %v — the repo path rides the probe so the base is verified before any worktree is created", probe.inputs[0], want)
	}
	if created.BaseBranch != "aborted/issue-surface-preflight" {
		t.Errorf("worktree BaseBranch = %q, want the base the probe resolved", created.BaseBranch)
	}
	// The base resolves in the run's own repository — the invariant a
	// dead published ref used to break at worktree creation.
	if out, err := exec.Command("git", "-C", repo, "rev-parse", "--verify", "--quiet",
		"refs/heads/"+created.BaseBranch).CombinedOutput(); err != nil {
		t.Fatalf("BaseBranch %q does not resolve in %s: %v: %s", created.BaseBranch, repo, err, out)
	}
	env.AssertExpectations(t)
}

// TestDependentRunLegacyProbeInputReplay pins the probe input's replay
// contract (decision 4 of the dead-base fix): with the probe's repo-path
// marker absent from the recorded history — GetVersion hands back the
// default — the gate dispatches the bare workflow id with no repo path,
// today's shape byte-identically, and the recorded result is injected as
// BaseBranch verbatim, dead ref included. An in-flight run replaying on an
// upgraded worker must neither wedge on the new input shape nor change
// what its recorded history did.
func TestDependentRunLegacyProbeInputReplay(t *testing.T) {
	env := newTestEnv(t)
	dead := "feat/issue-surface-preflight-20261223-1300"
	probe := &depProbeRecorder{env: env, script: []depProbeStep{
		{probe: activities.DependencyProbe{Terminal: true, Completed: true, Result: dead, Status: "completed"}},
	}}
	probe.record()
	created, _ := stubDependentHappyPath(t, env)

	// Ordering as in TestDependentRunLegacyReplayGate: the version mock —
	// the recorded history carrying no probe repo-path marker, GetVersion
	// hands back the default — lands after registration and before
	// execution.
	env.OnGetVersion(dependencyProbeRepoPathChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)

	in := baseInput()
	in.DependsOn = "tf-issue-surface-preflight"
	env.ExecuteWorkflow(FeatureDevWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(probe.inputs) != 1 {
		t.Fatalf("probe calls = %d, want exactly one", len(probe.inputs))
	}
	if want := (activities.DependencyProbeInput{WorkflowID: "tf-issue-surface-preflight"}); probe.inputs[0] != want {
		t.Errorf("probe input = %+v, want %v — a pre-gate replay issues the bare workflow id, no repo path", probe.inputs[0], want)
	}
	if created.BaseBranch != dead {
		t.Errorf("worktree BaseBranch = %q, want the recorded result verbatim — today's behavior, byte-identically", created.BaseBranch)
	}
	env.AssertExpectations(t)
}
