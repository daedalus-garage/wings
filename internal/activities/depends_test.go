package activities

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
)

// fakeDepClient answers only the two client calls the dependency probe
// makes — DescribeWorkflowExecution for the state, GetWorkflow(...).Get for
// a completed workflow's result. The embedded nil interface keeps the rest
// of client.Client out of reach: a panic there means the probe grew a new
// dependency, which the test wants loud.
type fakeDepClient struct {
	client.Client
	resp        *workflowservice.DescribeWorkflowExecutionResponse
	describeErr error
	result      string
	resultErr   error
}

func (f *fakeDepClient) DescribeWorkflowExecution(ctx context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	return f.resp, f.describeErr
}

func (f *fakeDepClient) GetWorkflow(ctx context.Context, workflowID string, runID string) client.WorkflowRun {
	return depRun{f}
}

type depRun struct{ f *fakeDepClient }

func (r depRun) GetID() string                  { return "tf-1" }
func (r depRun) GetRunID() string               { return "" }
func (r depRun) GetFirstExecutionRunID() string { return "" }

func (r depRun) Get(ctx context.Context, value interface{}) error {
	return r.get(value)
}

func (r depRun) GetWithOptions(ctx context.Context, value interface{}, _ client.WorkflowRunGetOptions) error {
	return r.get(value)
}

func (r depRun) get(value interface{}) error {
	if r.f.resultErr != nil {
		return r.f.resultErr
	}
	if s, ok := value.(*string); ok {
		*s = r.f.result
	}
	return nil
}

func describeWith(status enums.WorkflowExecutionStatus) *workflowservice.DescribeWorkflowExecutionResponse {
	return &workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: status},
	}
}

// TestCheckDependencyActivity pins the probe's classification contract: a
// vanished id is a terminal non-error ("not found" — the chain's fate, not
// a probe failure), running states (live and continued-as-new) are
// non-terminal, every closed state is terminal, and only a completed
// workflow's recorded result is read (the branch name or park marker the
// workflow gate decides on).
func TestCheckDependencyActivity(t *testing.T) {
	t.Run("a vanished id is terminal, not an error", func(t *testing.T) {
		c := &fakeDepClient{describeErr: serviceerror.NewNotFound("gone")}
		probe, err := NewCheckDependencyActivity(c, "")(context.Background(), DependencyProbeInput{WorkflowID: "tf-1"})
		if err != nil {
			t.Fatalf("probe(not found): %v", err)
		}
		if !probe.Terminal || probe.Completed || probe.Status != "not found" {
			t.Errorf("probe = %+v, want Terminal with status \"not found\"", probe)
		}
	})

	t.Run("live states are not terminal", func(t *testing.T) {
		for _, status := range []enums.WorkflowExecutionStatus{
			enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
			enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW,
		} {
			c := &fakeDepClient{resp: describeWith(status)}
			probe, err := NewCheckDependencyActivity(c, "")(context.Background(), DependencyProbeInput{WorkflowID: "tf-1"})
			if err != nil {
				t.Fatalf("probe(%v): %v", status, err)
			}
			if probe.Terminal || probe.Status != "running" {
				t.Errorf("probe(%v) = %+v, want non-terminal with status \"running\"", status, probe)
			}
		}
	})

	t.Run("paused is its own non-terminal state, not running", func(t *testing.T) {
		// Paused is resumable (`temporal workflow unpause`), not stopped: the
		// old default case reported it Terminal, failing every run chained
		// behind a paused dependency, and the gate tells a paused hold from a
		// plain running wait only by this status string.
		c := &fakeDepClient{resp: describeWith(enums.WORKFLOW_EXECUTION_STATUS_PAUSED)}
		probe, err := NewCheckDependencyActivity(c, "")(context.Background(), DependencyProbeInput{WorkflowID: "tf-1"})
		if err != nil {
			t.Fatalf("probe(paused): %v", err)
		}
		if probe.Terminal || probe.Completed || probe.Status != "paused" {
			t.Errorf("probe(paused) = %+v, want non-terminal with status \"paused\"", probe)
		}
	})

	t.Run("terminal states classify without reading a result", func(t *testing.T) {
		for _, c := range []struct {
			status enums.WorkflowExecutionStatus
			want   string
		}{
			{enums.WORKFLOW_EXECUTION_STATUS_FAILED, "failed"},
			{enums.WORKFLOW_EXECUTION_STATUS_CANCELED, "canceled"},
			{enums.WORKFLOW_EXECUTION_STATUS_TERMINATED, "terminated"},
			{enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT, "timed out"},
		} {
			client := &fakeDepClient{resp: describeWith(c.status)}
			probe, err := NewCheckDependencyActivity(client, "")(context.Background(), DependencyProbeInput{WorkflowID: "tf-1"})
			if err != nil {
				t.Fatalf("probe(%v): %v", c.status, err)
			}
			if !probe.Terminal || probe.Completed || probe.Status != c.want {
				t.Errorf("probe(%v) = %+v, want Terminal with status %q", c.status, probe, c.want)
			}
		}
	})

	t.Run("a completed dependency carries its recorded result", func(t *testing.T) {
		c := &fakeDepClient{
			resp:   describeWith(enums.WORKFLOW_EXECUTION_STATUS_COMPLETED),
			result: "wings/issue-41-1",
		}
		probe, err := NewCheckDependencyActivity(c, "")(context.Background(), DependencyProbeInput{WorkflowID: "tf-1"})
		if err != nil {
			t.Fatalf("probe(completed): %v", err)
		}
		if !probe.Terminal || !probe.Completed || probe.Result != "wings/issue-41-1" || probe.Status != "completed" {
			t.Errorf("probe = %+v, want Terminal+Completed with the preserved branch", probe)
		}
	})

	t.Run("an unreadable completion result fails the probe", func(t *testing.T) {
		c := &fakeDepClient{
			resp:      describeWith(enums.WORKFLOW_EXECUTION_STATUS_COMPLETED),
			resultErr: errors.New("history gone"),
		}
		_, err := NewCheckDependencyActivity(c, "")(context.Background(), DependencyProbeInput{WorkflowID: "tf-1"})
		if err == nil || !strings.Contains(err.Error(), "read result of dependency tf-1") {
			t.Errorf("probe(unreadable result) err = %v, want a wrapped read failure", err)
		}
	})

	t.Run("a non-NotFound describe failure fails the probe", func(t *testing.T) {
		c := &fakeDepClient{describeErr: errors.New("server unreachable")}
		_, err := NewCheckDependencyActivity(c, "")(context.Background(), DependencyProbeInput{WorkflowID: "tf-1"})
		if err == nil || !strings.Contains(err.Error(), "describe dependency tf-1") {
			t.Errorf("probe(unreachable) err = %v, want a wrapped describe failure", err)
		}
	})
}

// pokeSignal is one recorded SignalWorkflow call — the dependent addressed
// and the channel it was poked on.
type pokeSignal struct {
	workflowID string
	runID      string
	signalName string
}

// fakePokeClient answers only the two client calls the dependent-release
// poke makes — ListWorkflow for the still-open dependents, SignalWorkflow
// per hit. The embedded nil interface keeps the rest of client.Client out
// of reach: a panic there means the poke grew a new dependency, which the
// test wants loud (the same guard fakeDepClient uses).
type fakePokeClient struct {
	client.Client
	pages   []*workflowservice.ListWorkflowExecutionsResponse
	listErr error
	lists   []*workflowservice.ListWorkflowExecutionsRequest
	signals []pokeSignal
	// signalFail fails the signal to a dependent whose workflow id it
	// names — a dependent that closed between the listing and the signal.
	signalFail map[string]error
}

func (f *fakePokeClient) ListWorkflow(ctx context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	f.lists = append(f.lists, req)
	if f.listErr != nil {
		return nil, f.listErr
	}
	if len(f.pages) == 0 {
		return &workflowservice.ListWorkflowExecutionsResponse{}, nil
	}
	page := f.pages[0]
	f.pages = f.pages[1:]
	return page, nil
}

func (f *fakePokeClient) SignalWorkflow(ctx context.Context, workflowID string, runID string, signalName string, arg interface{}) error {
	f.signals = append(f.signals, pokeSignal{workflowID: workflowID, runID: runID, signalName: signalName})
	if err, ok := f.signalFail[workflowID]; ok {
		return err
	}
	return nil
}

// TestNotifyDependentsActivity pins the dependent-release poke's contract
// over its client: it lists the still-open executions whose
// WingsDependsOn names the completing workflow, signals each one's
// "wakeup" — the channel the dependency gate races — counts only the
// signals that landed, skips a dependent that closed between the listing
// and the signal (the chain broke meanwhile; the fallback poll loses
// nothing), follows the listing's pages to the end, and turns a failed
// listing into the activity error that leaves every gate on its fallback.
func TestNotifyDependentsActivity(t *testing.T) {
	exec := func(id, runID string) *workflowpb.WorkflowExecutionInfo {
		return &workflowpb.WorkflowExecutionInfo{
			Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: runID},
		}
	}

	t.Run("running dependents are poked by id and run id", func(t *testing.T) {
		c := &fakePokeClient{pages: []*workflowservice.ListWorkflowExecutionsResponse{{
			Executions: []*workflowpb.WorkflowExecutionInfo{exec("tf-dep-1", "run-1"), exec("tf-dep-2", "run-2")},
		}}}
		poked, err := NewNotifyDependentsActivity(c)(context.Background(), "tf-1")
		if err != nil {
			t.Fatalf("poke: %v", err)
		}
		if poked != 2 {
			t.Errorf("poked = %d, want one per listed dependent", poked)
		}
		if len(c.lists) != 1 {
			t.Fatalf("list calls = %d, want one for a single-page listing", len(c.lists))
		}
		if req := c.lists[0]; req.Namespace != "default" {
			t.Errorf("list namespace = %q, want default", req.Namespace)
		} else if want := "WingsDependsOn = 'tf-1' AND ExecutionStatus = 'Running'"; req.Query != want {
			t.Errorf("list query = %q, want %q — the dependent's own upsert names this workflow", req.Query, want)
		}
		want := []pokeSignal{
			{workflowID: "tf-dep-1", runID: "run-1", signalName: "wakeup"},
			{workflowID: "tf-dep-2", runID: "run-2", signalName: "wakeup"},
		}
		if !reflect.DeepEqual(c.signals, want) {
			t.Errorf("signals = %v, want one wakeup per listed execution", c.signals)
		}
	})

	t.Run("a dependent that closed before the signal is skipped, not an error", func(t *testing.T) {
		c := &fakePokeClient{
			pages: []*workflowservice.ListWorkflowExecutionsResponse{{
				Executions: []*workflowpb.WorkflowExecutionInfo{exec("tf-dep-gone", "run-gone"), exec("tf-dep-live", "run-live")},
			}},
			signalFail: map[string]error{"tf-dep-gone": errors.New("execution already completed")},
		}
		poked, err := NewNotifyDependentsActivity(c)(context.Background(), "tf-1")
		if err != nil {
			t.Fatalf("poke: %v", err)
		}
		if poked != 1 {
			t.Errorf("poked = %d, want only the signal that landed", poked)
		}
		if len(c.signals) != 2 {
			t.Errorf("signal attempts = %d, want both listed dependents tried", len(c.signals))
		}
	})

	t.Run("a failed listing fails the activity", func(t *testing.T) {
		c := &fakePokeClient{listErr: errors.New("visibility store down")}
		poked, err := NewNotifyDependentsActivity(c)(context.Background(), "tf-1")
		if err == nil || !strings.Contains(err.Error(), "list dependents of tf-1") || !strings.Contains(err.Error(), "visibility store down") {
			t.Errorf("poke(unreachable listing) err = %v, want the listing failure wrapped with the dependency id", err)
		}
		if poked != 0 {
			t.Errorf("poked = %d, want zero on a failed listing", poked)
		}
		if len(c.signals) != 0 {
			t.Errorf("signal attempts = %d, want none without a listing", len(c.signals))
		}
	})

	t.Run("pages are followed until the token runs out", func(t *testing.T) {
		c := &fakePokeClient{pages: []*workflowservice.ListWorkflowExecutionsResponse{
			{
				Executions:    []*workflowpb.WorkflowExecutionInfo{exec("tf-dep-1", "run-1")},
				NextPageToken: []byte("page-2"),
			},
			{
				Executions: []*workflowpb.WorkflowExecutionInfo{exec("tf-dep-2", "run-2"), exec("tf-dep-3", "run-3")},
			},
		}}
		poked, err := NewNotifyDependentsActivity(c)(context.Background(), "tf-1")
		if err != nil {
			t.Fatalf("poke: %v", err)
		}
		if poked != 3 {
			t.Errorf("poked = %d, want every dependent across both pages", poked)
		}
		if len(c.lists) != 2 {
			t.Fatalf("list calls = %d, want one per page", len(c.lists))
		}
		if len(c.lists[0].GetNextPageToken()) != 0 {
			t.Errorf("first page requested with token %q, want empty — the listing starts from the front", c.lists[0].GetNextPageToken())
		}
		if got := string(c.lists[1].GetNextPageToken()); got != "page-2" {
			t.Errorf("second page requested with token %q, want the first page's token verbatim", got)
		}
	})
}

// TestDependencyProbeInputWireShapes pins the probe input's two recorded
// wire shapes: the legacy bare workflow-id string — payloads recorded
// before the probe carried a repo path, which must replay byte-identically
// on a newer worker — decodes with the repo path empty, the current
// object shape decodes both fields, and a payload of neither shape fails
// the decode. The empty repo path is exactly what
// keeps a replayed probe behaving as the day it was recorded.
func TestDependencyProbeInputWireShapes(t *testing.T) {
	t.Run("the legacy bare workflow id decodes with no repo path", func(t *testing.T) {
		var in DependencyProbeInput
		if err := json.Unmarshal([]byte(`"tf-issue-41"`), &in); err != nil {
			t.Fatalf("decode legacy shape: %v", err)
		}
		if in.WorkflowID != "tf-issue-41" || in.RepoPath != "" {
			t.Errorf("decoded = %+v, want the workflow id and an empty repo path", in)
		}
	})

	t.Run("the object shape decodes both fields", func(t *testing.T) {
		var in DependencyProbeInput
		if err := json.Unmarshal([]byte(`{"WorkflowID":"tf-issue-41","RepoPath":"/repo"}`), &in); err != nil {
			t.Fatalf("decode object shape: %v", err)
		}
		if in.WorkflowID != "tf-issue-41" || in.RepoPath != "/repo" {
			t.Errorf("decoded = %+v, want both fields verbatim", in)
		}
	})

	t.Run("a payload of neither shape fails the decode", func(t *testing.T) {
		// The nearest-miss garbage — an object carrying the wrong field
		// type — decodes as neither wire shape: the probe's input decode
		// fails with the named wrapper, not a silent zero value.
		var in DependencyProbeInput
		err := json.Unmarshal([]byte(`{"WorkflowID":42}`), &in)
		if err == nil || !strings.Contains(err.Error(), "decode dependency probe input") {
			t.Errorf("decode(garbage) err = %v, want a wrapped decode failure", err)
		}
	})
}

// TestCheckDependencyActivityResolvesBaseBranch pins the base-branch
// resolution contract (the dead-dependency-base fix): a completed
// dependency's recorded result must resolve in the repository before the
// gate hands it to worktree creation; a dead in-flight feat/ name
// re-resolves through wings' own two renames — the finalize rename's
// preserved <prefix>/<tail> first, then the preserve rename's
// aborted/<tail minus its run stamp>; and a name nothing resolves fails
// the probe naming the dependency and the dead ref, so the chain breaks at
// the gate with a diagnosable error instead of a raw git exit 128 at the
// dependent's worktree creation. A park marker is not a ref: it rides the
// completed face verbatim for the gate's parked classification, and
// verification never runs for it. Every other probe face (and every legacy
// input) keeps today's shape untouched.
func TestCheckDependencyActivityResolvesBaseBranch(t *testing.T) {
	const depID = "tf-issue-41"
	probe := func(t *testing.T, repo, prefix, result string) (DependencyProbe, error) {
		t.Helper()
		c := &fakeDepClient{
			resp:   describeWith(enums.WORKFLOW_EXECUTION_STATUS_COMPLETED),
			result: result,
		}
		return NewCheckDependencyActivity(c, prefix)(context.Background(), DependencyProbeInput{WorkflowID: depID, RepoPath: repo})
	}

	t.Run("a live branch is returned unchanged", func(t *testing.T) {
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		fixtureGit(t, repo, "branch", "wings/issue-41-1")
		p, err := probe(t, repo, "", "wings/issue-41-1")
		if err != nil {
			t.Fatalf("probe(live branch): %v", err)
		}
		if !p.Terminal || !p.Completed || p.Result != "wings/issue-41-1" || p.Status != "completed" {
			t.Errorf("probe = %+v, want Terminal+Completed carrying the branch verbatim", p)
		}
	})

	t.Run("a dead in-flight name resolves through the finalize rename", func(t *testing.T) {
		// A real landing renamed feat/issue-41-20261223-1300 to this
		// preserved name, and the in-flight one is gone.
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		fixtureGit(t, repo, "branch", "wings/issue-41-20261223-1300")
		p, err := probe(t, repo, "", "feat/issue-41-20261223-1300")
		if err != nil {
			t.Fatalf("probe(fallback to preserved): %v", err)
		}
		if p.Result != "wings/issue-41-20261223-1300" {
			t.Errorf("probe.Result = %q, want the preserved name — the ref a real landing survives under", p.Result)
		}
	})

	t.Run("the preserved prefix rides the worker's config", func(t *testing.T) {
		// The incident's deployment ran prefix patch: the same dead
		// in-flight name must re-resolve under that prefix, not the
		// default wings/ — dependency and dependent share the repo's
		// wings config, so the prefix the finalize renamed under is the
		// prefix the probe re-resolves under.
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		fixtureGit(t, repo, "branch", "patch/issue-surface-preflight-20261223-1300")
		p, err := probe(t, repo, "patch", "feat/issue-surface-preflight-20261223-1300")
		if err != nil {
			t.Fatalf("probe(patch prefix): %v", err)
		}
		if p.Result != "patch/issue-surface-preflight-20261223-1300" {
			t.Errorf("probe.Result = %q, want the patch/ preserved name", p.Result)
		}
	})

	t.Run("a swept in-flight name resolves through the preserve rename", func(t *testing.T) {
		// The incident itself: a clean-tree finalize published the
		// in-flight name, and cleanup's preserve step renamed it to the
		// per-issue aborted/ branch (reflog: aborted/issue-surface-preflight).
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		fixtureGit(t, repo, "branch", "aborted/issue-surface-preflight")
		p, err := probe(t, repo, "", "feat/issue-surface-preflight-20261223-1300")
		if err != nil {
			t.Fatalf("probe(fallback to aborted): %v", err)
		}
		if p.Result != "aborted/issue-surface-preflight" {
			t.Errorf("probe.Result = %q, want the preserve rename's surviving ref", p.Result)
		}
	})

	t.Run("suffixed aborted variants resolve upward, highest first", func(t *testing.T) {
		// The preserve rename lands on the base aborted name only when no
		// worktree holds it checked out; otherwise freeAbortedName sweeps
		// the snapshot to the first free suffixed variant (aborted/<seg>-2,
		// -3, …). A checked-out base plus two aborted runs of the same
		// issue leaves the suffixed snapshots standing: the probe walks
		// upward the same unbounded-until-miss way freeAbortedName loops
		// and continues from the newest surviving snapshot — the highest
		// variant — not the first.
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		fixtureGit(t, repo, "branch", "aborted/issue-surface-preflight-2")
		fixtureGit(t, repo, "branch", "aborted/issue-surface-preflight-3")
		p, err := probe(t, repo, "", "feat/issue-surface-preflight-20261223-1300")
		if err != nil {
			t.Fatalf("probe(suffixed aborted variants): %v", err)
		}
		if p.Result != "aborted/issue-surface-preflight-3" {
			t.Errorf("probe.Result = %q, want the highest surviving suffixed variant — the newest snapshot", p.Result)
		}
	})

	t.Run("the preserve rename handles a flow-scoped name", func(t *testing.T) {
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		fixtureGit(t, repo, "branch", "aborted/labyrinth-issue-264")
		p, err := probe(t, repo, "", "feat/labyrinth-issue-264-20261223-1300")
		if err != nil {
			t.Fatalf("probe(flow-scoped aborted): %v", err)
		}
		if p.Result != "aborted/labyrinth-issue-264" {
			t.Errorf("probe.Result = %q, want the flow-scoped aborted branch", p.Result)
		}
	})

	t.Run("only the run's own stamp is dropped from the tail", func(t *testing.T) {
		// An issue id that itself ends stamp-like keeps its name: the
		// stamp match is anchored to the end, so exactly one trailing
		// -<8 digits>-<4 digits> run goes and the rest stays.
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		fixtureGit(t, repo, "branch", "aborted/issue-20261223-1300")
		p, err := probe(t, repo, "", "feat/issue-20261223-1300-20261223-1400")
		if err != nil {
			t.Fatalf("probe(stamp-like issue id): %v", err)
		}
		if p.Result != "aborted/issue-20261223-1300" {
			t.Errorf("probe.Result = %q, want only the run's own stamp dropped", p.Result)
		}
	})

	t.Run("the finalize rename wins when both renamed forms exist", func(t *testing.T) {
		// The fallback order is deterministic per the ruling — preserved
		// first, then aborted — so a landed run's deliverable outranks an
		// older aborted snapshot of the same issue.
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		fixtureGit(t, repo, "branch", "wings/issue-41-20261223-1300")
		fixtureGit(t, repo, "branch", "aborted/issue-41")
		p, err := probe(t, repo, "", "feat/issue-41-20261223-1300")
		if err != nil {
			t.Fatalf("probe(both renames): %v", err)
		}
		if p.Result != "wings/issue-41-20261223-1300" {
			t.Errorf("probe.Result = %q, want the preserved name ahead of the aborted one", p.Result)
		}
	})

	t.Run("a base nothing resolves fails naming the dependency and the dead ref", func(t *testing.T) {
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		_, err := probe(t, repo, "", "feat/issue-41-20261223-1300")
		if err == nil {
			t.Fatal("probe(dead base, nothing resolves) = nil error, want the gate to fail fast")
		}
		for _, want := range []string{depID, "feat/issue-41-20261223-1300", "and its -2, -3, … suffixed variants"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error = %v, want it to name %q", err, want)
			}
		}
	})

	t.Run("a stampless dead in-flight name fails without candidates", func(t *testing.T) {
		// The preserve construction is only defined for the stamp-tailed
		// names every run builds; a feat/ name without one has no
		// deterministic renamed form to fall back to.
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		_, err := probe(t, repo, "", "feat/issue-41")
		if err == nil {
			t.Fatal("probe(stampless dead feat/ name) = nil error, want the fail-fast face")
		}
		for _, want := range []string{depID, "feat/issue-41"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error = %v, want it to name %q", err, want)
			}
		}
	})

	t.Run("a dead result outside the in-flight namespace fails without candidates", func(t *testing.T) {
		// A preserved branch from a real landing or a config fallback
		// branch has no renamed form; a dead one is a broken chain,
		// named as such.
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		_, err := probe(t, repo, "", "wings/gone-1")
		if err == nil {
			t.Fatal("probe(dead non-feat base) = nil error, want the fail-fast face")
		}
		for _, want := range []string{depID, "wings/gone-1"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error = %v, want it to name %q", err, want)
			}
		}
	})

	t.Run("non-completed probes never consult the repo", func(t *testing.T) {
		// The repo path names a directory no repo lives in: if verification
		// ran, the probe would error. Every non-completed face keeps
		// today's shape untouched.
		missing := filepath.Join(t.TempDir(), "no-repo-here")
		for _, c := range []struct {
			name      string
			status    enums.WorkflowExecutionStatus
			terminal  bool
			completed bool
			state     string
		}{
			{"running", enums.WORKFLOW_EXECUTION_STATUS_RUNNING, false, false, "running"},
			{"continued as new", enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW, false, false, "running"},
			{"paused", enums.WORKFLOW_EXECUTION_STATUS_PAUSED, false, false, "paused"},
			{"failed", enums.WORKFLOW_EXECUTION_STATUS_FAILED, true, false, "failed"},
			{"timed out", enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT, true, false, "timed out"},
		} {
			t.Run(c.name, func(t *testing.T) {
				cl := &fakeDepClient{resp: describeWith(c.status)}
				p, err := NewCheckDependencyActivity(cl, "")(context.Background(), DependencyProbeInput{WorkflowID: depID, RepoPath: missing})
				if err != nil {
					t.Fatalf("probe(%v): %v", c.status, err)
				}
				if p.Terminal != c.terminal || p.Completed != c.completed || p.Status != c.state {
					t.Errorf("probe(%v) = %+v, want today's face unchanged", c.status, p)
				}
			})
		}
	})

	t.Run("an empty completed result skips verification", func(t *testing.T) {
		// A completed workflow with no recorded result has no ref to
		// verify — and no empty string could ever resolve, so the
		// non-empty guard is what keeps this face green.
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		p, err := probe(t, repo, "", "")
		if err != nil {
			t.Fatalf("probe(empty result): %v", err)
		}
		if !p.Completed || p.Result != "" {
			t.Errorf("probe = %+v, want Completed with the empty result carried", p)
		}
	})

	t.Run("a legacy input keeps today's face: the dead name is carried verbatim", func(t *testing.T) {
		// Pre-gate payloads recorded the bare workflow id and decode with
		// the repo path empty: the probe then verifies nothing — exactly
		// the behavior the recorded histories ran under, dead ref
		// included. Replaying them on a newer worker must not change it.
		c := &fakeDepClient{
			resp:   describeWith(enums.WORKFLOW_EXECUTION_STATUS_COMPLETED),
			result: "feat/issue-41-20261223-1300",
		}
		p, err := NewCheckDependencyActivity(c, "")(context.Background(), DependencyProbeInput{WorkflowID: depID})
		if err != nil {
			t.Fatalf("probe(legacy input): %v", err)
		}
		if !p.Completed || p.Result != "feat/issue-41-20261223-1300" {
			t.Errorf("probe = %+v, want the recorded result verbatim — replay must not change behavior", p)
		}
	})

	t.Run("a park marker rides the completed face verbatim", func(t *testing.T) {
		// A parked dependency's recorded completion result is the park
		// marker, not a ref: verification on it would fail three polls in
		// a row and bury the gate's parked classification under a false
		// chain-broken error, so the marker is handed on verbatim for
		// IsParkedResult.
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		p, err := probe(t, repo, "", "PARKED: needs the maintainer")
		if err != nil {
			t.Fatalf("probe(park marker): %v", err)
		}
		if !p.Terminal || !p.Completed || p.Result != "PARKED: needs the maintainer" || p.Status != "completed" {
			t.Errorf("probe = %+v, want Terminal+Completed carrying the marker verbatim", p)
		}
	})

	t.Run("a park marker never touches the repo", func(t *testing.T) {
		// The repo path names a directory no repo lives in: any git call
		// against it errors, so a probe that succeeds here proved the
		// marker skipped verification entirely — a marker is a reason,
		// not a ref, and no repo consult is ever owed for it.
		missing := filepath.Join(t.TempDir(), "no-repo-here")
		p, err := probe(t, missing, "", "PARKED: needs the maintainer")
		if err != nil {
			t.Fatalf("probe(park marker, no repo): %v", err)
		}
		if !p.Completed || p.Result != "PARKED: needs the maintainer" {
			t.Errorf("probe = %+v, want the marker verbatim without consulting the repo", p)
		}
	})
}

// TestDependencyBaseReResolvesThroughRealRenames pins the probe's fallback
// constructions against the real rename code paths: the fixture runs
// FinalizeWorktreeActivity's and the cleanup preserve step's actual
// renames, and the names those produce must be exactly what the probe's
// candidates resolve a dead in-flight result to. A rename-convention drift
// now breaks this test instead of live runs.
func TestDependencyBaseReResolvesThroughRealRenames(t *testing.T) {
	const depID = "tf-issue-dash-shutdown"
	ctx := context.Background()

	t.Run("the real-landing finalize rename", func(t *testing.T) {
		fakeHome(t)
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		in := WorktreeInput{
			RepoPath:   repo,
			TaskQueue:  "wings",
			IssueID:    "41",
			BranchName: "feat/issue-41-20261223-1300",
			Authorship: true,
		}
		wt, err := in.worktreePath()
		if err != nil {
			t.Fatalf("worktree path: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(wt), 0o755); err != nil {
			t.Fatal(err)
		}
		fixtureGit(t, repo, "worktree", "add", wt, "-b", in.BranchName)
		if err := os.WriteFile(filepath.Join(wt, "deliverable.txt"), []byte("the work\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		preserved, err := FinalizeWorktreeActivity(ctx, in)
		if err != nil {
			t.Fatalf("FinalizeWorktreeActivity: %v", err)
		}
		if preserved != "wings/issue-41-20261223-1300" {
			t.Fatalf("finalize preserved = %q, want the default-prefix rename — the construction the probe's first candidate mirrors", preserved)
		}
		if branchResolves(ctx, repo, in.BranchName) {
			t.Fatalf("in-flight branch %q still resolves — the fixture never produced a dead name", in.BranchName)
		}
		c := &fakeDepClient{
			resp:   describeWith(enums.WORKFLOW_EXECUTION_STATUS_COMPLETED),
			result: in.BranchName, // the dead in-flight name, as a recorded result
		}
		p, err := NewCheckDependencyActivity(c, "")(ctx, DependencyProbeInput{WorkflowID: depID, RepoPath: repo})
		if err != nil {
			t.Fatalf("probe: %v", err)
		}
		if p.Result != preserved {
			t.Errorf("probe.Result = %q, want exactly the name the real finalize rename produced (%q)", p.Result, preserved)
		}
	})

	t.Run("the clean-tree finalize face and the preserve rename (the incident)", func(t *testing.T) {
		fakeHome(t)
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		in := WorktreeInput{
			RepoPath:   repo,
			TaskQueue:  "wings",
			IssueID:    "surface-preflight",
			BranchName: "feat/issue-surface-preflight-20261223-1300",
			Authorship: true,
		}
		wt, err := in.worktreePath()
		if err != nil {
			t.Fatalf("worktree path: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(wt), 0o755); err != nil {
			t.Fatal(err)
		}
		fixtureGit(t, repo, "worktree", "add", wt, "-b", in.BranchName)
		// The round edited nothing: the clean-tree face publishes the
		// in-flight name unchanged — the name that is about to die.
		published, err := FinalizeWorktreeActivity(ctx, in)
		if err != nil {
			t.Fatalf("FinalizeWorktreeActivity: %v", err)
		}
		if published != in.BranchName {
			t.Fatalf("clean-tree finalize returned %q, want the in-flight name unchanged — the published result this bug is about", published)
		}
		// Cleanup's preserve step renames it away, within the same second.
		if err := preserveAbortedWork(ctx, in, wt); err != nil {
			t.Fatalf("preserveAbortedWork: %v", err)
		}
		aborted := "aborted/issue-surface-preflight"
		if !branchResolves(ctx, repo, aborted) {
			t.Fatalf("preserve step left %q unresolved — the fixture rename never ran", aborted)
		}
		// The dependent's probe reads the recorded result after the sweep.
		c := &fakeDepClient{
			resp:   describeWith(enums.WORKFLOW_EXECUTION_STATUS_COMPLETED),
			result: published,
		}
		p, err := NewCheckDependencyActivity(c, "")(ctx, DependencyProbeInput{WorkflowID: depID, RepoPath: repo})
		if err != nil {
			t.Fatalf("probe: %v", err)
		}
		if p.Result != aborted {
			t.Errorf("probe.Result = %q, want the preserve rename's surviving ref %q — the dash-shutdown shape, resolved", p.Result, aborted)
		}
	})
}
