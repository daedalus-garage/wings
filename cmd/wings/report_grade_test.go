package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	historypb "go.temporal.io/api/history/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/converter"

	"github.com/daedalus-garage/wings/internal/activities"
	"github.com/daedalus-garage/wings/internal/workflows"
)

// gradeRunHistory stages one grade execution's history: a started event
// carrying the grade run's input mirror, then the stamp activity's
// scheduled/completed pair with stamp as its echoed result — the shape the
// report's stamp walk decodes.
func gradeRunHistory(t *testing.T, repoPath, issueID string, stamp activities.GradeStamp) []*historypb.HistoryEvent {
	t.Helper()
	at := time.Date(2026, 10, 14, 12, 0, 0, 0, time.UTC)
	return []*historypb.HistoryEvent{
		uiStartedEvent(t, workflows.PipelineInput{RepoPath: repoPath, IssueID: issueID}),
		scheduledEvent(20, at, "StampGradeActivity"),
		completedEvent(t, 20, at.Add(time.Minute), stamp),
	}
}

// gradeExecRow builds one visibility row for a grade execution.
func gradeExecRow(t *testing.T, workflowID, runID string, start time.Time) *workflowpb.WorkflowExecutionInfo {
	t.Helper()
	return listRow{workflowID: workflowID, runID: runID, start: start}.info(t)
}

// TestApplyQueueGrades pins the report's grade fold: the queue's grade
// executions (the derived "<queue>-grade-<target-id>" ids) fold into one
// row per graded target — the newest stamp wins across a target's
// executions — carrying the judges' figures, the recovered task id, and
// the target's repo; the averages and the full 2–10 half-step
// distribution ride beside them; and executions the grade prefix does not
// name never reach the section.
func TestApplyQueueGrades(t *testing.T) {
	base := time.Date(2026, 10, 14, 9, 0, 0, 0, time.UTC)
	fake := &fakeHistoryClient{
		runHistories: map[string][]*historypb.HistoryEvent{
			"g1": gradeRunHistory(t, "/repo/alpha", "listq-iss9",
				activities.GradeStamp{JudgeOne: 3, JudgeTwo: 4, Sum: 7, JudgeOneReport: "what: fits", JudgeTwoReport: "how: clean"}),
			// A newer grade run for the same target: its stamp wins.
			"g2": gradeRunHistory(t, "/repo/alpha", "listq-iss9",
				activities.GradeStamp{JudgeOne: 4, JudgeTwo: 4.5, Sum: 8.5}),
		},
	}
	rows := []*workflowpb.WorkflowExecutionInfo{
		gradeExecRow(t, "listq-grade-listq-iss9", "g1", base),
		gradeExecRow(t, "listq-grade-listq-iss9", "g2", base.Add(time.Hour)),
		// The graded target itself rides the same visibility list — it
		// carries no grade prefix and must never reach the section.
		gradeExecRow(t, "listq-iss9", "target-run", base),
	}

	rep := newUsageReport()
	applyQueueGrades(fake, "listq", rows, rep)

	if rep.Grades == nil {
		t.Fatal("applyQueueGrades left the grade section absent, want one row")
	}
	if len(rep.Grades.Rows) != 1 {
		t.Fatalf("rows = %+v, want one row for the graded target", rep.Grades.Rows)
	}
	want := gradeRow{WorkflowID: "listq-iss9", Issue: "iss9", Repo: "/repo/alpha", Grade: 8.5, JudgeOne: 4, JudgeTwo: 4.5}
	if got := rep.Grades.Rows[0]; got != want {
		t.Errorf("row = %+v, want %+v (the newest stamp's figures)", got, want)
	}
	if len(fake.historyReads) == 0 {
		t.Error("the fold read no grade histories")
	}

	if got, want := rep.Grades.ByTask, []gradeAvg{{Key: "iss9", Avg: 8.5, Runs: 1}}; len(got) != 1 || got[0] != want[0] {
		t.Errorf("ByTask = %+v, want %+v", got, want)
	}
	if got, want := rep.Grades.ByRepo, []gradeAvg{{Key: "/repo/alpha", Avg: 8.5, Runs: 1}}; len(got) != 1 || got[0] != want[0] {
		t.Errorf("ByRepo = %+v, want %+v", got, want)
	}
	dist := rep.Grades.Distribution
	if len(dist) != 17 {
		t.Fatalf("distribution = %d buckets, want the whole 2–10 half-step scale (17)", len(dist))
	}
	if dist[0] != (gradeDistRow{Grade: 2, Runs: 0}) || dist[len(dist)-1] != (gradeDistRow{Grade: 10, Runs: 0}) {
		t.Errorf("distribution end buckets = %v … %v, want 2 and 10 with zero runs", dist[0], dist[len(dist)-1])
	}
	if dist[13] != (gradeDistRow{Grade: 8.5, Runs: 1}) {
		t.Errorf("distribution[13] = %+v, want the 8.5 bucket carrying one run", dist[13])
	}
}

// TestApplyQueueGradesAverages pins the multi-target fold: rows sort by
// workflow id, the per-task and per-repo averages mean across a group's
// runs, and the distribution counts every graded run.
func TestApplyQueueGradesAverages(t *testing.T) {
	base := time.Date(2026, 10, 14, 9, 0, 0, 0, time.UTC)
	fake := &fakeHistoryClient{
		runHistories: map[string][]*historypb.HistoryEvent{
			"g3": gradeRunHistory(t, "/repo/alpha", "listq-iss3",
				activities.GradeStamp{JudgeOne: 2.5, JudgeTwo: 2.5, Sum: 5}),
			"g1": gradeRunHistory(t, "/repo/alpha", "listq-iss9",
				activities.GradeStamp{JudgeOne: 4, JudgeTwo: 4.5, Sum: 8.5}),
		},
	}
	rows := []*workflowpb.WorkflowExecutionInfo{
		gradeExecRow(t, "listq-grade-listq-iss9", "g1", base),
		gradeExecRow(t, "listq-grade-listq-iss3", "g3", base.Add(time.Hour)),
	}

	rep := newUsageReport()
	applyQueueGrades(fake, "listq", rows, rep)

	if rep.Grades == nil || len(rep.Grades.Rows) != 2 {
		t.Fatalf("rows = %+v, want two graded targets", rep.Grades.Rows)
	}
	if got := rep.Grades.Rows[0].WorkflowID; got != "listq-iss3" {
		t.Errorf("first row = %q, want listq-iss3 (rows sort by workflow id)", got)
	}
	if got, want := rep.Grades.ByRepo, []gradeAvg{{Key: "/repo/alpha", Avg: 6.75, Runs: 2}}; len(got) != 1 || got[0] != want[0] {
		t.Errorf("ByRepo = %+v, want the two runs' mean %+v", got, want)
	}
	if got, want := rep.Grades.ByTask, []gradeAvg{{Key: "iss3", Avg: 5, Runs: 1}, {Key: "iss9", Avg: 8.5, Runs: 1}}; len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("ByTask = %+v, want %+v", got, want)
	}
	for _, d := range rep.Grades.Distribution {
		if d.Grade == 5 && d.Runs != 1 {
			t.Errorf("the 5 bucket = %+v, want one run", d)
		}
		if d.Grade == 8.5 && d.Runs != 1 {
			t.Errorf("the 8.5 bucket = %+v, want one run", d)
		}
	}
}

// TestApplyQueueGradesAbsent pins the absent faces: no grade executions on
// the list leaves the section nil (absent from the JSON and the table,
// never empty), and grade executions that carry no stamp — none at all, or
// a completed stamp whose zero Sum decodes as not-found (the
// backward-compat face for histories a dead grade run left) — leave it nil
// the same way.
func TestApplyQueueGradesAbsent(t *testing.T) {
	at := time.Date(2026, 10, 14, 12, 0, 0, 0, time.UTC)

	t.Run("no grade executions", func(t *testing.T) {
		rep := newUsageReport()
		applyQueueGrades(&fakeHistoryClient{}, "listq",
			[]*workflowpb.WorkflowExecutionInfo{
				gradeExecRow(t, "listq-iss9", "target-run", at),
				gradeExecRow(t, "listq-iss3", "target-run-3", at),
			}, rep)
		if rep.Grades != nil {
			t.Errorf("Grades = %+v, want nil — plain runs never fabricate a grade section", rep.Grades)
		}
	})

	t.Run("grade executions that never stamped", func(t *testing.T) {
		fake := &fakeHistoryClient{
			// A started event and the stamp's schedule, but no completion —
			// the grade run died or is still running.
			runHistories: map[string][]*historypb.HistoryEvent{
				"g-dead": {
					uiStartedEvent(t, workflows.PipelineInput{RepoPath: "/repo/alpha", IssueID: "listq-iss9"}),
					scheduledEvent(20, at, "StampGradeActivity"),
				},
			},
		}
		rep := newUsageReport()
		applyQueueGrades(fake, "listq",
			[]*workflowpb.WorkflowExecutionInfo{gradeExecRow(t, "listq-grade-listq-iss9", "g-dead", at)}, rep)
		if rep.Grades != nil {
			t.Errorf("Grades = %+v, want nil — an unstamped grade run renders no section", rep.Grades)
		}
	})

	t.Run("a zero stamp decodes as no stamp", func(t *testing.T) {
		fake := &fakeHistoryClient{
			runHistories: map[string][]*historypb.HistoryEvent{
				"g-zero": gradeRunHistory(t, "/repo/alpha", "listq-iss9", activities.GradeStamp{}),
			},
		}
		rep := newUsageReport()
		applyQueueGrades(fake, "listq",
			[]*workflowpb.WorkflowExecutionInfo{gradeExecRow(t, "listq-grade-listq-iss9", "g-zero", at)}, rep)
		if rep.Grades != nil {
			t.Errorf("Grades = %+v, want nil — a zero-sum stamp is the never-graded face", rep.Grades)
		}
	})
}

// TestGradeIssueOf pins the task id's recovery from a graded session's
// workflow id: the queue prefix strips, then a known flow segment strips
// (feature-dev runs carry the legacy unscoped id, so its flow never
// appears to strip); unknown shapes keep the whole remainder.
func TestGradeIssueOf(t *testing.T) {
	cases := []struct{ targetID, want string }{
		{"listq-iss9", "iss9"},
		{"listq-iss42", "iss42"},
		{"listq-feature-dev-iss12", "iss12"},
		{"listq-tiny-iss3", "iss3"},
		{"listq-investigate-abc", "abc"},
		{"listq-bug-fix-77", "77"},
		// A bare flow remainder is not a task id — it keeps whole.
		{"listq-refactor", "refactor"},
		// A foreign queue prefix is not stripped — the label stays honest.
		{"otherq-iss5", "otherq-iss5"},
	}
	for _, c := range cases {
		if got := gradeIssueOf(c.targetID, "listq"); got != c.want {
			t.Errorf("gradeIssueOf(%q, %q) = %q, want %q", c.targetID, "listq", got, c.want)
		}
	}
}

// TestGradeDistributionShape pins the distribution's fixed shape: the
// whole 2–10 half-step scale renders, zeros included, so the scale's face
// is stable across reports.
func TestGradeDistributionShape(t *testing.T) {
	dist := gradeDistribution([]gradeRow{
		{Grade: 7}, {Grade: 7}, {Grade: 8.5}, {Grade: 10},
	})
	if len(dist) != 17 {
		t.Fatalf("distribution = %d buckets, want 17", len(dist))
	}
	if dist[0].Grade != 2 || dist[len(dist)-1].Grade != 10 {
		t.Errorf("bucket bounds = %v … %v, want 2 … 10", dist[0].Grade, dist[len(dist)-1].Grade)
	}
	for _, d := range dist {
		want := 0
		switch d.Grade {
		case 7:
			want = 2
		case 8.5, 10:
			want = 1
		}
		if d.Runs != want {
			t.Errorf("bucket %v carries %d runs, want %d", d.Grade, d.Runs, want)
		}
	}
}

// TestPrintReportTableGradesSection pins the report table's grade faces:
// the GRADES section with the judges' columns and the trade-off note, the
// averages and the distribution beneath it, and no models roster — the
// roster is the dash card's face, never the report's. A report without
// grades renders no section at all.
func TestPrintReportTableGradesSection(t *testing.T) {
	rep := newUsageReport()
	rep.Grades = &gradeSummary{
		Rows: []gradeRow{
			{WorkflowID: "listq-iss9", Issue: "iss9", Repo: "/repo/alpha", Grade: 8.5, JudgeOne: 4, JudgeTwo: 4.5},
		},
		ByTask:       []gradeAvg{{Key: "iss9", Avg: 8.5, Runs: 1}},
		ByRepo:       []gradeAvg{{Key: "/repo/alpha", Avg: 8.5, Runs: 1}},
		Distribution: gradeDistribution([]gradeRow{{Grade: 8.5}}),
	}
	out := captureStdout(t, func() { printReportTable(rep) })
	for _, want := range []string{
		"GRADES",
		"WORKFLOW ID", "TASK", "GRADE", "WHAT", "HOW", "REPO",
		"listq-iss9", "iss9", "8.5", "4", "4.5", "/repo/alpha",
		"AVERAGE PER TASK", "AVERAGE PER REPO", "DISTRIBUTION",
		// The trade-off note (the Q12 ruling): the two halves are not
		// interchangeable.
		"Each judge scored 1–5 in half steps; the grade is the sum (2–10). Judge one leans on what the run delivered, judge two on how it ran.",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("report table lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "MODELS") || strings.Contains(out, "ROSTER") {
		t.Errorf("report table renders a models roster — the roster is the dash card's face:\n%s", out)
	}

	bare := captureStdout(t, func() { printReportTable(newUsageReport()) })
	if strings.Contains(bare, "GRADES") {
		t.Errorf("a report without grades renders a GRADES section:\n%s", bare)
	}
}

// TestReportGradesJSONParity pins the --json face: the same fold the table
// renders marshals under the grades key with the same figures, and a
// report without grades omits the key — and no models roster ever rides
// the JSON either.
func TestReportGradesJSONParity(t *testing.T) {
	rep := newUsageReport()
	rep.Grades = &gradeSummary{
		Rows: []gradeRow{
			{WorkflowID: "listq-iss9", Issue: "iss9", Repo: "/repo/alpha", Grade: 8.5, JudgeOne: 4, JudgeTwo: 4.5},
		},
		ByTask:       []gradeAvg{{Key: "iss9", Avg: 8.5, Runs: 1}},
		ByRepo:       []gradeAvg{{Key: "/repo/alpha", Avg: 8.5, Runs: 1}},
		Distribution: gradeDistribution([]gradeRow{{Grade: 8.5}}),
	}
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		t.Fatalf("marshal report: %v", err)
	}
	out := string(data)
	for _, want := range []string{
		`"grades"`,
		`"workflow_id": "listq-iss9"`,
		`"issue": "iss9"`,
		`"repo": "/repo/alpha"`,
		`"grade": 8.5`,
		`"judge_one": 4`,
		`"judge_two": 4.5`,
		`"by_task"`,
		`"by_repo"`,
		`"distribution"`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("report JSON lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, `"roster"`) || strings.Contains(out, `"models"`) {
		t.Errorf("report JSON renders a models roster:\n%s", out)
	}

	bare, err := json.Marshal(newUsageReport())
	if err != nil {
		t.Fatalf("marshal bare report: %v", err)
	}
	if strings.Contains(string(bare), `"grades"`) {
		t.Errorf("a report without grades marshals a grades key:\n%s", bare)
	}
}

// TestGradeTargetIssueOf pins the target run's own history as the issue-id
// source: the grade-derived id "<queue>-<flow>-<issue>" can't be parsed
// when the issue id itself begins with a flow name, so the label is taken
// from the started event's input instead of guessed from the opaque id.
// ok is false when the history carries no decodable input, and the caller
// falls back to parsing the opaque id (the refusal branch is what the
// existing fold covers; this test pins the primary walk path).
func TestGradeTargetIssueOf(t *testing.T) {
	t.Run("the started input's issue id wins", func(t *testing.T) {
		fake := &fakeHistoryClient{histories: map[string][]*historypb.HistoryEvent{
			"listq-iss9": {uiStartedEvent(t, workflows.PipelineInput{IssueID: "iss9", RepoPath: "/repo/alpha"})},
		}}
		issue, ok := gradeTargetIssueOf(fake, converter.GetDefaultDataConverter(), "listq-iss9")
		if !ok {
			t.Fatalf("gradeTargetIssueOf ok = false, want true")
		}
		if issue != "iss9" {
			t.Errorf("gradeTargetIssueOf issue = %q, want %q", issue, "iss9")
		}
	})
	t.Run("no decodable input refuses", func(t *testing.T) {
		for _, events := range [][]*historypb.HistoryEvent{
			nil,
			{uiStartedEvent(t, workflows.PipelineInput{RepoPath: "/repo/alpha"})},
		} {
			fake := &fakeHistoryClient{histories: map[string][]*historypb.HistoryEvent{
				"listq-iss9": events,
			}}
			if issue, ok := gradeTargetIssueOf(fake, converter.GetDefaultDataConverter(), "listq-iss9"); ok || issue != "" {
				t.Errorf("gradeTargetIssueOf = %q, %v, want %q, false", issue, ok, "")
			}
		}
	})
	t.Run("an issue id that begins with a flow name stays verbatim", func(t *testing.T) {
		// Issue "bugfix-42" on the legacy unscoped feature-dev flow grades
		// to the opaque id "<queue>-bugfix-42", which gradeIssueOf parses
		// as "42"; the target's own input keeps "bugfix-42".
		fake := &fakeHistoryClient{histories: map[string][]*historypb.HistoryEvent{
			"listq-bugfix-42": {uiStartedEvent(t, workflows.PipelineInput{IssueID: "bugfix-42", RepoPath: "/repo/alpha"})},
		}}
		issue, ok := gradeTargetIssueOf(fake, converter.GetDefaultDataConverter(), "listq-bugfix-42")
		if !ok || issue != "bugfix-42" {
			t.Errorf("gradeTargetIssueOf = %q, %v, want %q, true", issue, ok, "bugfix-42")
		}
	})
}
