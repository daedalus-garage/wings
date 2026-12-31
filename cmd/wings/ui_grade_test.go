package main

import (
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/daedalus-garage/wings/internal/activities"
	"github.com/daedalus-garage/wings/internal/metricsrelay"
	"github.com/daedalus-garage/wings/internal/workflows"
)

// seedGradedRun stages one graded run on the harness: the target's
// describe and started history, a derived grade run execution that started
// after the target's own (this session's), and that grade run's history
// carrying the stamp activity's scheduled/completed pair with stamp as its
// echoed result.
func seedGradedRun(t *testing.T, h *uiHarness, id string, runStart time.Time, stamp activities.GradeStamp) {
	t.Helper()
	h.fake.describes[id] = &workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: "run-9"},
			TaskQueue: "listq",
			Status:    enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
			StartTime: timestamppb.New(runStart),
		},
	}
	h.fake.wfHistory["run-9"] = []*historypb.HistoryEvent{
		uiStartedEvent(t, workflows.PipelineInput{IssueID: "9", RepoPath: "/repo/alpha", Flow: "feature-dev"}),
	}
	gradeID := "listq-grade-" + id
	gradeStart := runStart.Add(30 * time.Minute)
	h.fake.rows = append(h.fake.rows, uiRow(t, gradeID, "grade-run-1",
		enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, "", gradeStart, nil))
	stampAt := gradeStart.Add(10 * time.Minute)
	h.fake.wfHistory["grade-run-1"] = []*historypb.HistoryEvent{
		uiStartedEvent(t, workflows.PipelineInput{IssueID: id, RepoPath: "/repo/alpha", Flow: "grade"}),
		uiScheduled(t, 30, stampAt, "StampGradeActivity", stamp),
		completedEvent(t, 30, stampAt.Add(time.Minute), stamp),
	}
}

// TestUIRunDetailGradeCard pins the graded run's dash face: the detail
// page renders the quality-grade card with the dominant sum over 10, the
// two judges' values labeled by lens, the actually-used per-role models
// roster (the ledger fold — never configured models), and the judges'
// reports folded with the grade run link. The card renders
// byte-identically across polls — a stamp is immutable once written.
func TestUIRunDetailGradeCard(t *testing.T) {
	h := newUIHarness(t)
	id := "listq-iss9"
	runStart := time.Now().Add(-time.Hour)
	seedGradedRun(t, h, id, runStart, activities.GradeStamp{
		JudgeOne:       3,
		JudgeTwo:       4.5,
		Sum:            7.5,
		JudgeOneReport: "The diff fits the brief and stays scoped.",
		JudgeTwoReport: "Two review loops, but the suite stayed green throughout.",
	})

	// The run's ledger: two dev models in first-use order, the review
	// chains collapsing into one reviewer row, and a foreign task's entry
	// that must never reach the roster.
	task := ledgerTaskID(id)
	base := runStart.Add(10 * time.Minute)
	led := func(after time.Duration, role, model string) {
		h.led.Append(metricsrelay.Entry{At: base.Add(after), Worker: "w", Wire: metricsrelay.WireAnthropic,
			Task: task, Role: role, Model: model})
	}
	led(0, string(activities.RoleDev), "mA")
	led(time.Minute, string(activities.RoleDev), "mB")
	led(2*time.Minute, string(activities.RoleDevReview), "mR")
	led(3*time.Minute, string(activities.RoleTestReview), "mR")
	led(4*time.Minute, string(activities.RoleFinalReview), "mR2")
	// Another run's round: its entries carry that run's ledger Task, not
	// this run's — the led closure stamps Task: task, which would fold mX
	// into this run's roster as its own model, so the foreign round rides
	// its own Task value and the fold's per-task scope drops it.
	h.led.Append(metricsrelay.Entry{At: base.Add(5 * time.Minute), Worker: "w", Wire: metricsrelay.WireAnthropic,
		Task: ledgerTaskID("listq-other"), Role: string(activities.RoleDev), Model: "mX"})

	out := h.get(t, "/runs/"+id+"/run-9")
	for _, want := range []string{
		"Quality grade",
		// The sum over 10 and the judges' values, labeled by lens (the
		// Q12 trade-off note rides the title attribute).
		"/ 10</span>",
		`judge one <span class="mono">3</span> (what) · judge two <span class="mono">4.5</span> (how)`,
		// The roster: dev deduped in first-use order, the three review
		// chains collapsed into one reviewer row.
		`<span class="lbl">dev</span><span class="mono">mA → mB</span>`,
		`<span class="lbl">reviewer</span><span class="mono">mR → mR2</span>`,
		// The reports fold with the grade run link.
		"Judges' reports",
		`href="/runs/listq-grade-listq-iss9/grade-run-1"`,
		"grade run</a>",
		`<span class="lbl">Judge one (what)</span>`,
		"The diff fits the brief and stays scoped.",
		`<span class="lbl">Judge two (how)</span>`,
		"Two review loops, but the suite stayed green throughout.",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("detail page lacks %q", want)
		}
	}
	// The foreign task's model never reaches the roster; no repair ran,
	// so no verdict-repair row renders.
	if strings.Contains(out, "mX") {
		t.Errorf("detail page renders another run's model mX:\n%s", out)
	}
	if strings.Contains(out, "verdict-repair") {
		t.Errorf("detail page renders a verdict-repair row with no repair on record:\n%s", out)
	}

	// Byte-identical across polls: a stamp is immutable once written, so
	// the card's bytes must not move between renders. The render path (a
	// full page GET) renders fresh every time — two GETs must produce the
	// same card bytes — and renderFrag's unchanged-poll 204 follows from
	// that stability (it is pinned per se in the fragment-cache tests).
	card := func(body string) string {
		i := strings.Index(body, "Quality grade")
		j := strings.Index(body, "Judges' reports")
		if i < 0 || j < i {
			t.Fatalf("page carries no grade card:\n%s", body)
		}
		return body[i : j+len("Judges' reports")]
	}
	first := card(h.get(t, "/runs/"+id+"/run-9"))
	second := card(h.get(t, "/runs/"+id+"/run-9"))
	if first != second {
		t.Errorf("the grade card moved between renders:\nfirst:\n%s\nsecond:\n%s", first, second)
	}
}

// TestUIRunDetailGradeCardAbsent pins the ungraded faces: a run never
// graded renders no card at all; a grade run from before this session's
// own execution is not inherited (a re-run session grades nothing it did
// not commission); and a grade run that died before stamping renders no
// card the same way. Every failure degrades to no card — the card is
// additive to a page that already renders without it.
func TestUIRunDetailGradeCardAbsent(t *testing.T) {
	stamp := activities.GradeStamp{JudgeOne: 3, JudgeTwo: 4, Sum: 7}
	at := time.Date(2026, 10, 14, 12, 0, 0, 0, time.UTC)

	t.Run("a run never graded", func(t *testing.T) {
		h := newUIHarness(t)
		id := "listq-plain"
		runStart := at.Add(-time.Hour)
		seedGradedRun(t, h, id, runStart, stamp)
		// Remove the grade execution: nothing derived exists.
		h.fake.rows = nil
		h.fake.wfHistory["grade-run-1"] = nil
		out := h.get(t, "/runs/"+id+"/run-9")
		if strings.Contains(out, "Quality grade") {
			t.Errorf("an ungraded run renders a grade card:\n%s", out)
		}
	})

	t.Run("a pre-session grade run is not inherited", func(t *testing.T) {
		h := newUIHarness(t)
		id := "listq-rerun"
		runStart := at
		seedGradedRun(t, h, id, runStart, stamp)
		// The grade execution started before the target's own execution —
		// a previous session's grade. The After filter must drop it.
		h.fake.rows = []*workflowpb.WorkflowExecutionInfo{
			uiRow(t, "listq-grade-"+id, "grade-run-1", enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, "", runStart.Add(-time.Minute), nil),
		}
		out := h.get(t, "/runs/"+id+"/run-9")
		if strings.Contains(out, "Quality grade") {
			t.Errorf("a re-run session inherited a previous session's grade:\n%s", out)
		}
	})

	t.Run("a grade run that died before stamping", func(t *testing.T) {
		h := newUIHarness(t)
		id := "listq-deadgrade"
		runStart := at.Add(-time.Hour)
		seedGradedRun(t, h, id, runStart, stamp)
		// The grade run's history carries only its start and the stamp's
		// schedule — it died before stamping.
		h.fake.wfHistory["grade-run-1"] = []*historypb.HistoryEvent{
			uiStartedEvent(t, workflows.PipelineInput{IssueID: id, RepoPath: "/repo/alpha", Flow: "grade"}),
			uiScheduled(t, 30, runStart.Add(40*time.Minute), "StampGradeActivity", stamp),
		}
		out := h.get(t, "/runs/"+id+"/run-9")
		if strings.Contains(out, "Quality grade") {
			t.Errorf("a dead grade run renders a grade card:\n%s", out)
		}
	})
}

// TestGradeFigure pins the grade number's face: whole sums render without
// a trailing ".0", half steps carry their digit — the card's and the
// report's shared rendering.
func TestGradeFigure(t *testing.T) {
	for _, c := range []struct {
		in   float64
		want string
	}{
		{7.5, "7.5"},
		{10, "10"},
		{4, "4"},
		{2, "2"},
		{3.5, "3.5"},
	} {
		if got := gradeFigure(c.in); got != c.want {
			t.Errorf("gradeFigure(%v) = %q, want %q", c.in, got, c.want)
		}
	}
}

// TestGradeRoster pins the card's compact roster fold: models
// deduplicated in first-use order over the At-ascending entries, roles in
// a fixed label order, the review chains collapsed into one reviewer row,
// entries from other runs and model-less entries ignored, a tiny run's
// dev row labeled dev + parse (its parse rounds claim dev attribution),
// and the verdict-repair entry appearing only when a repair actually ran.
func TestGradeRoster(t *testing.T) {
	const task = "listq-iss9"
	at := time.Date(2026, 10, 14, 12, 0, 0, 0, time.UTC)
	entry := func(after time.Duration, taskID, role, model string) metricsrelay.Entry {
		return metricsrelay.Entry{At: at.Add(after), Worker: "w", Wire: metricsrelay.WireAnthropic,
			Task: taskID, Role: role, Model: model}
	}

	t.Run("dedup in first-use order, chains collapsed, fixed role order", func(t *testing.T) {
		// At-ascending, the shape ledgerEntries hands the fold: the fold
		// must land in the fixed label order, never the ledger's order,
		// and duplicates never widen a row.
		entries := []metricsrelay.Entry{
			entry(0, task, string(activities.RoleDev), "mB"),
			entry(time.Minute, task, string(activities.RoleTest), "mT"),
			entry(2*time.Minute, task, string(activities.RoleDev), "mA"),
			entry(3*time.Minute, task, string(activities.RoleDevReview), "mR"),
			entry(4*time.Minute, task, string(activities.RolePlanner), "mP"),
			entry(5*time.Minute, task, string(activities.RoleTriage), "mX"),
			entry(6*time.Minute, task, string(activities.RoleTestReview), "mR2"),
			// Duplicates never widen a row.
			entry(7*time.Minute, task, string(activities.RoleDev), "mA"),
			entry(8*time.Minute, task, string(activities.RoleFinalReview), "mR"),
			// Another run's round and a model-less entry are ignored.
			entry(9*time.Minute, "listq-other", string(activities.RoleDev), "mZ"),
			entry(10*time.Minute, task, string(activities.RoleDev), ""),
		}
		got := gradeRoster(entries, task, "feature-dev", nil)
		want := []uiRosterRow{
			{Label: "dev", Models: "mB → mA"},
			{Label: "reviewer", Models: "mR → mR2"},
			{Label: "planner", Models: "mP"},
			{Label: "test", Models: "mT"},
			{Label: "triage", Models: "mX"},
		}
		if len(got) != len(want) {
			t.Fatalf("gradeRoster = %+v, want %+v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("roster row %d = %+v, want %+v", i, got[i], want[i])
			}
		}
	})

	t.Run("a tiny run's dev row is labeled dev + parse", func(t *testing.T) {
		entries := []metricsrelay.Entry{
			entry(0, task, string(activities.RoleDev), "mTiny"),
		}
		got := gradeRoster(entries, task, "tiny", nil)
		if len(got) != 1 || got[0] != (uiRosterRow{Label: "dev + parse", Models: "mTiny"}) {
			t.Errorf("gradeRoster = %+v, want the dev + parse face", got)
		}
	})

	t.Run("verdict-repair rides only when a repair ran", func(t *testing.T) {
		entries := []metricsrelay.Entry{
			entry(0, task, string(activities.RoleDev), "mDev"),
		}
		if got := gradeRoster(entries, task, "feature-dev", nil); len(got) != 1 {
			t.Errorf("gradeRoster with no repair = %+v, want no verdict-repair row", got)
		}
		got := gradeRoster(entries, task, "feature-dev", []string{"mFix"})
		if len(got) != 2 || got[1] != (uiRosterRow{Label: "verdict-repair", Models: "mFix"}) {
			t.Errorf("gradeRoster with a repair = %+v, want the verdict-repair row last", got)
		}
	})

	t.Run("an empty ledger folds no roster at all", func(t *testing.T) {
		if got := gradeRoster(nil, task, "feature-dev", nil); got != nil {
			t.Errorf("gradeRoster(nil) = %+v, want nil — an empty roster renders no line", got)
		}
	})
}
