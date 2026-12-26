package main

import (
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/daedalus-garage/wings/internal/workflows"
)

// TestDecodeRunVisibilityLabyrinthTask pins the TASK column's decode: the
// workflow stamps WingsLabyrinthTask as a keyword string (the attribute's
// value form), and decodeRunVisibility turns it back into the numeric id —
// absent and undecodable values degrade to zero per field, the way every
// visibility attribute decodes, so old runs never fail the table.
func TestDecodeRunVisibilityLabyrinthTask(t *testing.T) {
	dc := converter.GetDefaultDataConverter()

	t.Run("the stamped id decodes into the numeric field", func(t *testing.T) {
		// The payload exactly as the workflow upserts it: the keyword
		// string form of the id.
		payload, err := dc.ToPayload("307")
		if err != nil {
			t.Fatal(err)
		}
		vis := decodeRunVisibility(&commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
			workflows.WingsLabyrinthTaskAttr: payload,
		}}, dc)
		if vis.LabyrinthTaskID != 307 {
			t.Errorf("decodeRunVisibility LabyrinthTaskID = %d, want 307 — the -l run's numeric id must survive the attribute round trip or `wings list` renders `-` for every task run", vis.LabyrinthTaskID)
		}
	})

	t.Run("an absent attribute degrades to zero", func(t *testing.T) {
		// A run from before the field existed: no attribute in its search
		// attributes, the decode degrades, the table renders `-`.
		empty := &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{}}
		for _, sa := range []*commonpb.SearchAttributes{nil, empty} {
			if vis := decodeRunVisibility(sa, dc); vis.LabyrinthTaskID != 0 {
				t.Errorf("decodeRunVisibility(%v) LabyrinthTaskID = %d, want 0", sa, vis.LabyrinthTaskID)
			}
		}
	})

	t.Run("an undecodable id degrades alone", func(t *testing.T) {
		statusPayload, err := dc.ToPayload("failed")
		if err != nil {
			t.Fatal(err)
		}
		// A JSON object under the json/plain encoding: metadata checks
		// out, unmarshalling does not.
		broken := &commonpb.Payload{
			Metadata: map[string][]byte{"encoding": []byte("json/plain")},
			Data:     []byte(`{"not":"an id"}`),
		}
		vis := decodeRunVisibility(&commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
			workflows.WingsLabyrinthTaskAttr: broken,
			workflows.WingsStatusAttr:        statusPayload,
		}}, dc)
		if vis.LabyrinthTaskID != 0 {
			t.Errorf("decodeRunVisibility LabyrinthTaskID = %d, want 0 — an undecodable payload degrades, never fails the table", vis.LabyrinthTaskID)
		}
		if vis.Status != "failed" {
			t.Errorf("decodeRunVisibility Status = %q, want %q — the degradation touches the broken field alone", vis.Status, "failed")
		}
	})
}

// TestListPipelinesTaskColumn pins `wings list`'s TASK column end to end:
// a run carrying the WingsLabyrinthTask attribute — the -l/--labyrinth
// submission's numeric task id — renders that id after DEPENDS_ON, and a
// run without it (a plain submit, or an old run whose history predates the
// attribute) renders `-` without failing the table.
func TestListPipelinesTaskColumn(t *testing.T) {
	dc := converter.GetDefaultDataConverter()
	idPayload, err := dc.ToPayload("307")
	if err != nil {
		t.Fatal(err)
	}
	statusPayload, err := dc.ToPayload("failed")
	if err != nil {
		t.Fatal(err)
	}
	labRow := func(t *testing.T, workflowID, runID string, sa map[string]*commonpb.Payload) *workflowpb.WorkflowExecutionInfo {
		t.Helper()
		return &workflowpb.WorkflowExecutionInfo{
			Execution:        &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
			Status:           enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			StartTime:        timestamppb.New(time.Now().Add(-2 * time.Hour)),
			CloseTime:        timestamppb.New(time.Now().Add(-time.Hour)),
			SearchAttributes: &commonpb.SearchAttributes{IndexedFields: sa},
		}
	}

	fake := &fakeListServer{
		rows: []*workflowpb.WorkflowExecutionInfo{
			// The -l run: its numeric task id rides the visibility
			// attribute the workflow stamped at start.
			labRow(t, "wf-lab", "run-lab", map[string]*commonpb.Payload{
				workflows.WingsStatusAttr:        statusPayload,
				workflows.WingsLabyrinthTaskAttr: idPayload,
			}),
			// A plain submit: no labyrinth attribute at all.
			labRow(t, "wf-plain", "run-plain", map[string]*commonpb.Payload{
				workflows.WingsStatusAttr: statusPayload,
			}),
			// An old run: no search attributes whatsoever — the replay
			// face, predating every attribute.
			&workflowpb.WorkflowExecutionInfo{
				Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-old", RunId: "run-old"},
				Status:    enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				StartTime: timestamppb.New(time.Now().Add(-2 * time.Hour)),
				CloseTime: timestamppb.New(time.Now().Add(-time.Hour)),
			},
		},
		history: map[string]*historypb.HistoryEvent{
			// The old run's close can hide a park, so the render probes its
			// outcome — canned green, classified from the close enum.
			"run-old": greenClose(t, "aborted/issue-42"),
		},
	}
	cfg := startListServer(t, fake)

	var listErr error
	out := captureStdout(t, func() { listErr = listPipelines(cfg, 20) })
	if listErr != nil {
		t.Fatalf("listPipelines: %v", listErr)
	}

	rows := tableRows(t, out)
	if len(rows) != 4 {
		t.Fatalf("the table rendered %d lines, want header + 3 rows:\n%s", len(rows), out)
	}
	if got := strings.Join(rows[0], "|"); got != "SESSION ID|STATUS|DEPENDS_ON|TASK|TIME" {
		t.Fatalf("header = %q, want the TASK column after DEPENDS_ON", got)
	}
	taskByRow := map[string]string{}
	for _, r := range rows[1:] {
		if len(r) != 5 {
			t.Fatalf("row %q carries %d cells, want 5 — the columns stay aligned", r, len(r))
		}
		taskByRow[r[0]] = r[3]
		if r[2] != "-" {
			t.Errorf("row %s renders DEPENDS_ON %q, want `-` — the column added nothing to the fields beside it", r[0], r[2])
		}
	}
	want := map[string]string{
		"wf-lab":   "307",
		"wf-plain": "-",
		"wf-old":   "-",
	}
	for id, wantTask := range want {
		if got := taskByRow[id]; got != wantTask {
			t.Errorf("row %s renders TASK %q, want %q", id, got, wantTask)
		}
	}
}
