package main

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"
	"text/tabwriter"
	"time"
	"unicode/utf8"

	enums "go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/converter"

	"github.com/daedalus-garage/wings/internal/metricsrelay"
	"github.com/daedalus-garage/wings/internal/workflows"
)

// fakeTerminal swaps the width probe for a fake narrow terminal for the
// test's duration — the pin seam instead of a real ioctl (under `go test`
// stdout is a pipe, so the real probe always reports uncapped). Restored by
// cleanup, so sequential tests never inherit a fake.
func fakeTerminal(t *testing.T, cols int) {
	t.Helper()
	prev := terminalColumns
	t.Cleanup(func() { terminalColumns = prev })
	terminalColumns = func() int { return cols }
}

// tableCellGap separates rendered cells: tabwriter pads every cell to its
// column's width plus two, so inter-column gaps are runs of two or more
// spaces while cell text (ids, statuses, paths, bracketed times) never
// carries one.
var tableCellGap = regexp.MustCompile(`\s{2,}`)

// tableRows parses a rendered tabwriter table into rows of cells, dropping
// blank lines (the ones between a report's sections).
func tableRows(t *testing.T, out string) [][]string {
	t.Helper()
	var rows [][]string
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimRight(line, " ")
		if line == "" {
			continue
		}
		rows = append(rows, tableCellGap.Split(line, -1))
	}
	return rows
}

// tableWidths returns each column's natural width in runes — the widest
// cell — as the tabwriter itself sizes them.
func tableWidths(rows [][]string, cols int) []int {
	widths := make([]int, cols)
	for _, r := range rows {
		for i, c := range r {
			if i >= cols {
				break
			}
			if n := utf8.RuneCountInString(c); n > widths[i] {
				widths[i] = n
			}
		}
	}
	return widths
}

// naturalTableWidth is the table's rendered width: the widest cells plus
// the two-space padding between columns (never after the last one).
func naturalTableWidth(widths []int) int {
	total := 0
	for i, w := range widths {
		if i < len(widths)-1 {
			w += tablePadding
		}
		total += w
	}
	return total
}

// expectedFlexCap mirrors the ported model — the entire excess plus one
// character of breathing room cut from the single widest flex column,
// floored at 10 — so the pins assert rendered output against the ruling.
// wide -1: the table already fits, no cap.
func expectedFlexCap(widths []int, flex []int, terminal int) (wide, cap int) {
	total := naturalTableWidth(widths)
	if total <= terminal {
		return -1, -1
	}
	excess := total - terminal + 1
	wide = flex[0]
	for _, i := range flex[1:] {
		if widths[i] > widths[wide] {
			wide = i
		}
	}
	cap = widths[wide] - excess
	if cap < flexMinWidth {
		cap = flexMinWidth
	}
	return wide, cap
}

// assertCappedCell checks one flex cell's cut: exactly the model's cap wide,
// the marker as the last visible rune, byte-cutting refused.
func assertCappedCell(t *testing.T, label, got, natural string, cap int) {
	t.Helper()
	if want := truncateCell(natural, cap); got != want {
		t.Errorf("%s cell = %q, want %q (cut to %d runes)", label, got, want, cap)
	}
	if n := utf8.RuneCountInString(got); got != natural && n != cap {
		t.Errorf("%s cell renders %d runes, want the cap %d", label, n, cap)
	}
	if got != natural && !strings.HasSuffix(got, "…") {
		t.Errorf("%s cell %q, want the truncation marker as the last visible rune", label, got)
	}
}

// assertFitsBudget checks the whole-output face of the cap for renders
// whose output is the table alone: no line crosses the fake terminal minus
// its one character of breathing room.
func assertFitsBudget(t *testing.T, out string, terminal int) {
	t.Helper()
	budget := terminal - 1
	for _, line := range strings.Split(strings.TrimRight(out, "\n"), "\n") {
		if n := utf8.RuneCountInString(line); n > budget {
			t.Errorf("the rendered line %q is %d runes, over the %d-column budget minus breathing room:\n%s", line, n, terminal, out)
		}
	}
}

// TestTruncateCell pins the cut itself: rune-safe — a multi-byte rune
// counts as one — with `…` replacing the last visible rune when (and only
// when) the cut happens.
func TestTruncateCell(t *testing.T) {
	for _, c := range []struct {
		in   string
		max  int
		want string
	}{
		{"", 5, ""},
		{"abc", 5, "abc"},
		{"abcde", 5, "abcde"}, // exact fit: no marker, no cut
		{"abcdef", 5, "abcd…"},
		// Multi-byte runes truncate by rune count, not bytes.
		{strings.Repeat("é", 8), 5, "éééé…"},
		{"日本語テスト", 4, "日本語…"},
		{"abc", 0, "abc"},
		{"abc", -1, "abc"},
	} {
		got := truncateCell(c.in, c.max)
		if got != c.want {
			t.Errorf("truncateCell(%q, %d) = %q, want %q", c.in, c.max, got, c.want)
		}
	}
	// The multi-byte cut's byte length proves the count is runes: four
	// two-byte runes plus the three-byte ellipsis.
	if got, want := len(truncateCell(strings.Repeat("é", 8), 5)), 4*2+len("…"); got != want {
		t.Errorf("truncateCell(8×é, 5) byte length = %d, want %d (rune-counted, not byte-counted)", got, want)
	}
}

// TestFlexTableCap pins the width model at the helper: within budget
// nothing changes; over budget the entire excess plus one character of
// breathing room comes off the single widest flex column, floored at 10;
// fixed columns are byte-intact even when one of them is what overflows;
// and the flush renders through the tabwriter unchanged whenever no cap
// applies.
func TestFlexTableCap(t *testing.T) {
	render := func(t *testing.T, term int, t2 *flexTable) string {
		t.Helper()
		fakeTerminal(t, term)
		var buf bytes.Buffer
		w := tabwriter.NewWriter(&buf, 0, 4, 2, ' ', 0)
		t2.flush(w)
		w.Flush()
		return buf.String()
	}

	t.Run("within budget every cell is untouched", func(t *testing.T) {
		t2 := newFlexTable(3, 1)
		t2.row("aa", "bbbb", "cc")
		t2.row("x", "yy", "zz")
		got := render(t, 100, t2)
		if want := "aa  bbbb  cc\nx   yy    zz\n"; got != want {
			t.Errorf("render = %q, want %q — the cap path must leave a fitting table byte-identical", got, want)
		}
	})

	t.Run("the excess plus breathing room comes off the flex column", func(t *testing.T) {
		t2 := newFlexTable(3, 1)
		t2.row("aaaa", strings.Repeat("b", 20), "cc")
		t2.row("x", "yyyyyyyy", "zz")
		// Natural width 30; a 24-column terminal cuts 7 (the excess 6
		// plus one character of breathing room) from the 20-wide flex
		// column, down to 13. Row 2's cells pad out to the capped
		// column widths — 6 and 15 — so the columns stay aligned.
		got := render(t, 24, t2)
		want := "aaaa  " + strings.Repeat("b", 12) + "…  cc\nx     yyyyyyyy       zz\n"
		if got != want {
			t.Errorf("render = %q, want %q", got, want)
		}
	})

	t.Run("the floor beats the terminal", func(t *testing.T) {
		t2 := newFlexTable(3, 1)
		t2.row("aaaa", strings.Repeat("b", 20), "cc")
		t2.row("x", "yyyyyyyy", "zz")
		// A 12-column terminal would cut 19; the flex column stops at
		// 10 instead. The floored column renders 12 wide and row 2's
		// cells pad out to the column widths — 6 and 12 — so the short
		// cells keep their right padding.
		got := render(t, 12, t2)
		want := "aaaa  " + strings.Repeat("b", 9) + "…  cc\nx     yyyyyyyy    zz\n"
		if got != want {
			t.Errorf("render = %q, want %q — the floor is a hard stop, fixed cells keep their padding", got, want)
		}
	})

	t.Run("a fixed column never truncates even when it overflows", func(t *testing.T) {
		t2 := newFlexTable(2, 0)
		t2.row("aaaa", strings.Repeat("f", 40))
		// The flex column is already at the floor, so nothing can give:
		// the 40-wide fixed column rides through byte-intact and the
		// table overflows the terminal rather than cutting a fixed cell.
		got := render(t, 30, t2)
		if want := "aaaa  " + strings.Repeat("f", 40) + "\n"; got != want {
			t.Errorf("render = %q, want %q", got, want)
		}
	})

	t.Run("among several flex columns the widest absorbs the squeeze", func(t *testing.T) {
		t2 := newFlexTable(3, 0, 1)
		t2.row(strings.Repeat("a", 30), strings.Repeat("b", 12), "c")
		// Natural width 47; a 40-column terminal cuts 8 (the excess 7
		// plus one character of breathing room) from the 30-wide flex
		// column, down to 22, and the other flex column rides through.
		// The table lands at 39 — one character of breathing room under
		// the terminal.
		got := render(t, 40, t2)
		want := strings.Repeat("a", 21) + "…  " + strings.Repeat("b", 12) + "  c\n"
		if got != want {
			t.Errorf("render = %q, want %q", got, want)
		}
	})
}

// TestListPipelinesDynamicWidth pins the width face of `wings list`: a fake
// narrow terminal cuts the entire excess plus one character of breathing
// room from SESSION ID alone — the table's flex column — leaving STATUS,
// DEPENDS_ON, TASK, and TIME byte-intact and every rendered line inside the
// budget; a multi-byte session id cuts by runes; at the floor the column
// stops at 10 whatever the terminal; and a pipe renders the natural table,
// lossless.
func TestListPipelinesDynamicWidth(t *testing.T) {
	// One labyrinth run with a long, multi-byte session id beside a plain
	// run. Both rows are closed with a terminal stamp, so the render never
	// probes a history, and the seeded offsets make TIME "[1.0h | ended
	// 1.0h ago]" for both — a fixed-width cell, stable across renders.
	sessionID := "wings-issue-動的幅-printing-20261223"
	listFake := func(t *testing.T) *fakeListServer {
		stamped := closedRow(t, sessionID, "run-lab", enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, workflows.StatusFailed)
		idPayload, err := converter.GetDefaultDataConverter().ToPayload("307")
		if err != nil {
			t.Fatalf("encode task id: %v", err)
		}
		stamped.SearchAttributes.IndexedFields[workflows.WingsLabyrinthTaskAttr] = idPayload
		return &fakeListServer{
			rows: []*workflowpb.WorkflowExecutionInfo{
				stamped,
				closedRow(t, "wf-plain", "run-plain", enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, workflows.StatusFailed),
			},
		}
	}
	render := func(t *testing.T, cols int) string {
		t.Helper()
		cfg := startListServer(t, listFake(t))
		fakeTerminal(t, cols)
		var err error
		out := captureStdout(t, func() { err = listPipelines(cfg, 20) })
		if err != nil {
			t.Fatalf("listPipelines: %v", err)
		}
		return out
	}

	// The real probe, checked before any fake is installed: under `go
	// test` this process's stdout is a pipe, so a writer that is no
	// terminal — a pipe, /dev/null — probes uncapped.
	captureStdout(t, func() {
		if got := terminalColumns(); got != 0 {
			t.Errorf("terminalColumns() on a pipe = %d, want 0 — the probe must cap real terminals only", got)
		}
	})

	// The natural table, straight from the pipe face: the widths every
	// capped render below is measured against.
	natural := tableRows(t, render(t, 0))
	if len(natural) != 3 {
		t.Fatalf("the table rendered %d lines, want header + 2 rows: %q", len(natural), natural)
	}
	if got := strings.Join(natural[0], "|"); got != "SESSION ID|STATUS|DEPENDS_ON|TASK|TIME" {
		t.Fatalf("header = %q, want the five columns with TASK after DEPENDS_ON", got)
	}
	naturalWidths := tableWidths(natural, 5)

	t.Run("a narrow terminal cuts SESSION ID alone", func(t *testing.T) {
		// The natural table is 84 wide; 70 columns leave the cap at 18 —
		// a mid-range cut, clear of the floor.
		const terminal = 70
		wide, cap := expectedFlexCap(naturalWidths, []int{0}, terminal)
		if wide != 0 || cap <= flexMinWidth {
			t.Fatalf("the model = (flex %d, cap %d), want SESSION ID capped above the floor", wide, cap)
		}
		rows := tableRows(t, render(t, terminal))
		if len(rows) != 3 {
			t.Fatalf("the table rendered %d lines, want header + 2 rows: %q", len(rows), rows)
		}
		assertCappedCell(t, "session", rows[1][0], natural[1][0], cap)
		if got, want := rows[1][1:], natural[1][1:]; strings.Join(got, "|") != strings.Join(want, "|") {
			t.Errorf("fixed cells = %q, want byte-intact %q — only the flex column shrinks", got, want)
		}
		if plain := rows[2][0]; plain != "wf-plain" {
			t.Errorf("short session cell = %q, want it under the cap and untouched", plain)
		}
		assertFitsBudget(t, render(t, terminal), terminal)
	})

	t.Run("the flex column stops at the floor", func(t *testing.T) {
		const terminal = 40
		_, cap := expectedFlexCap(naturalWidths, []int{0}, terminal)
		if cap != flexMinWidth {
			t.Fatalf("the model caps SESSION ID at %d for a %d-column terminal, want the floor %d", cap, terminal, flexMinWidth)
		}
		rows := tableRows(t, render(t, terminal))
		assertCappedCell(t, "session", rows[1][0], natural[1][0], cap)
		if got, want := rows[1][1:], natural[1][1:]; strings.Join(got, "|") != strings.Join(want, "|") {
			t.Errorf("fixed cells = %q, want byte-intact even when the floor leaves the table over the terminal", got)
		}
		if header := rows[0][0]; header != "SESSION ID" {
			t.Errorf("header cell = %q, want byte-intact — it is exactly the floor's width", header)
		}
	})

	t.Run("a pipe renders the natural table uncapped", func(t *testing.T) {
		out := render(t, 0)
		if strings.Contains(out, "…") {
			t.Errorf("piped output carries a truncation marker:\n%s", out)
		}
		if got := tableRows(t, out)[1][0]; got != sessionID {
			t.Errorf("session cell = %q, want the full multi-byte id — pipes stay lossless", got)
		}
	})
}

// TestWorkerStatusAllDynamicWidth pins the width face of `wings worker
// status`: CODE PATH and LOG are the roster's flex columns, so a long log
// path absorbs a narrow terminal's squeeze while WORKER — fixed, however
// wide — and every other column ride through byte-intact, the floor holds,
// and a pipe stays lossless. The roster is seeded once: the LOG cell is a
// daemon-dir path, and a re-seeded temp dir would change its width between
// renders.
func TestWorkerStatusAllDynamicWidth(t *testing.T) {
	name := "sweep-daemon-on-a-deliberately-long-queue-name"
	useDaemonDir(t)
	writeLivePidFile(t, name) // running: a live pid with no published status
	render := func(t *testing.T, cols int) string {
		t.Helper()
		fakeTerminal(t, cols)
		var err error
		out := captureStdout(t, func() { err = workerStatusAll() })
		if err != nil {
			t.Fatalf("workerStatusAll: %v", err)
		}
		return out
	}

	// The natural roster from the pipe face: the row's cells are fully
	// determined here — running pid, unknown version and start, no config
	// record, and the daemon-dir log path as LOG.
	natural := tableRows(t, render(t, 0))
	if len(natural) != 2 {
		t.Fatalf("the roster rendered %d lines, want header + 1 row: %q", len(natural), natural)
	}
	if got := strings.Join(natural[0], "|"); got != "WORKER|STATE|VERSION|STARTED|API|CONFIG|CODE PATH|LOG" {
		t.Fatalf("header = %q, want the roster's eight columns", got)
	}
	if got := natural[1][6]; got != "n/a (no config record)" {
		t.Fatalf("CODE PATH cell = %q, want the no-record face the pin squeezes beside", got)
	}
	naturalWidths := tableWidths(natural, 8)

	t.Run("a narrow terminal cuts LOG alone", func(t *testing.T) {
		// A terminal 25 columns under the natural width: the whole excess
		// plus breathing room lands on LOG — the widest flex column — and
		// still leaves it well above the floor.
		terminal := naturalTableWidth(naturalWidths) - 25
		wide, cap := expectedFlexCap(naturalWidths, []int{6, 7}, terminal)
		if wide != 7 {
			t.Fatalf("the model's widest flex column is %d, want LOG (7)", wide)
		}
		if cap <= flexMinWidth {
			t.Fatalf("model cap %d for a %d-column terminal, want a mid-range cut above the floor", cap, terminal)
		}
		rows := tableRows(t, render(t, terminal))
		assertCappedCell(t, "LOG", rows[1][7], natural[1][7], cap)
		if got, want := rows[1][:7], natural[1][:7]; strings.Join(got, "|") != strings.Join(want, "|") {
			t.Errorf("fixed cells = %q, want byte-intact %q — WORKER stays whole however wide the squeeze", got, want)
		}
		assertFitsBudget(t, render(t, terminal), terminal)
	})

	t.Run("the flex column stops at the floor", func(t *testing.T) {
		terminal := flexMinWidth + 30 // far under any natural roster
		_, cap := expectedFlexCap(naturalWidths, []int{6, 7}, terminal)
		if cap != flexMinWidth {
			t.Fatalf("model cap %d for a %d-column terminal, want the floor %d", cap, terminal, flexMinWidth)
		}
		rows := tableRows(t, render(t, terminal))
		assertCappedCell(t, "LOG", rows[1][7], natural[1][7], cap)
		if got := rows[1][6]; got != natural[1][6] {
			t.Errorf("CODE PATH cell = %q, want byte-intact at the floor", got)
		}
	})

	t.Run("a pipe renders the natural roster uncapped", func(t *testing.T) {
		out := render(t, 0)
		if strings.Contains(out, "…") {
			t.Errorf("piped output carries a truncation marker:\n%s", out)
		}
		if got := tableRows(t, out)[1][7]; got != natural[1][7] {
			t.Errorf("LOG cell = %q, want the full path — pipes stay lossless", got)
		}
	})
}

// TestRunMetricsListDynamicWidth pins the width face of `wings metrics
// list`: WORKER and MODEL are the ledger's flex columns, so a long worker
// name absorbs the squeeze and every numeric, duration, and status column
// rides through byte-intact; a pipe stays lossless.
func TestRunMetricsListDynamicWidth(t *testing.T) {
	worker := "metrics-relay-worker-on-a-deliberately-long-hostname"
	// Source carries text so the SRC cell renders non-empty: the gap
	// parser reads runs of 2+ spaces as column breaks, so an empty cell
	// would swallow its column and shift every parsed width (and with it
	// the derived terminal and cap).
	entry := metricsrelay.Entry{
		At: time.Now(), Worker: worker, Task: "task-17", Role: "dev", Round: "12",
		Model: "glm-5.3-flash", InputTokens: 1234, OutputTokens: 567,
		CacheReadTokens: 89, CacheWriteTokens: 12, DurationMS: 4200, Status: 200,
		Source: "cli",
	}
	render := func(t *testing.T, cols int) string {
		t.Helper()
		doc, err := json.Marshal(map[string]any{
			"total": 1, "page": 1, "page_size": 50, "entries": []metricsrelay.Entry{entry},
		})
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Write(doc)
		}))
		t.Cleanup(srv.Close)
		useMetricsDaemonDir(t, metricsStatusDoc{
			PID: os.Getpid(), Updated: time.Now().UTC(),
			RelayPort: srv.Listener.Addr().(*net.TCPAddr).Port,
		})
		fakeTerminal(t, cols)
		var listErr error
		out := captureStdout(t, func() { listErr = runMetricsList(nil) })
		if listErr != nil {
			t.Fatalf("runMetricsList: %v", listErr)
		}
		return out
	}

	// The ledger table sits under a title line: rows[0] is the title,
	// rows[1] the header, rows[2] the one entry. Widths derive from the
	// table rows alone; the title never participates in a cap.
	natural := tableRows(t, render(t, 0))
	if len(natural) != 3 || len(natural[1]) != 12 || natural[1][0] != "TIME" || natural[1][1] != "WORKER" || natural[1][5] != "MODEL" {
		t.Fatalf("unexpected ledger render: %q", natural)
	}
	naturalWidths := tableWidths(natural[1:], 12)

	t.Run("a narrow terminal cuts WORKER alone", func(t *testing.T) {
		terminal := naturalTableWidth(naturalWidths) - 15
		wide, cap := expectedFlexCap(naturalWidths, []int{1, 5}, terminal)
		if wide != 1 {
			t.Fatalf("the model's widest flex column is %d, want WORKER (1)", wide)
		}
		rows := tableRows(t, render(t, terminal))
		assertCappedCell(t, "WORKER", rows[2][1], natural[2][1], cap)
		if got, want := rows[2][5], natural[2][5]; got != want {
			t.Errorf("MODEL cell = %q, want byte-intact %q — the other flex column only shrinks when it is the widest", got, want)
		}
		// TIME renders from the entry's wall clock and may tick between
		// renders, so it is pinned by shape; every other non-flex cell is
		// pinned byte-intact.
		for _, i := range []int{2, 3, 4, 6, 7, 8, 9, 10, 11} {
			if rows[2][i] != natural[2][i] {
				t.Errorf("column %d cell = %q, want byte-intact %q", i, rows[2][i], natural[2][i])
			}
		}
		if n := utf8.RuneCountInString(rows[2][0]); n != 8 {
			t.Errorf("TIME cell = %q (%d runes), want the fixed 8-rune clock face", rows[2][0], n)
		}
		assertFitsBudget(t, render(t, terminal), terminal)
	})

	t.Run("a pipe renders the ledger uncapped", func(t *testing.T) {
		out := render(t, 0)
		if strings.Contains(out, "…") {
			t.Errorf("piped output carries a truncation marker:\n%s", out)
		}
		if got := tableRows(t, out)[2][1]; got != worker {
			t.Errorf("WORKER cell = %q, want the full name — pipes stay lossless", got)
		}
	})
}

// TestPrintReportTableDynamicWidth pins the width face of `wings worker
// report`: every section is its own flex table, so each section's widest
// free-text column absorbs the squeeze independently — the workers
// section's WORKER, the runs section's WORKFLOW ID — and the verdict and
// timestamp columns stay byte-intact.
func TestPrintReportTableDynamicWidth(t *testing.T) {
	workerName := "provider-starved-worker-with-a-very-long-name"
	workflowID := "wings-issue-dynamic-width-printing-20261223-aborted-attempt"
	rep := &usageReport{
		Generated: time.Date(2026, 9, 19, 12, 0, 0, 0, time.UTC),
		Queues:    []string{"wings"},
		Workers: []workerRow{{
			Name: workerName, TaskQueue: "wings", SlotsBusy: 0, SlotsTotal: 2,
			RoundsWaiting: 0, StatusAge: "3m",
		}},
		Runs: []runRow{{
			WorkflowID: workflowID, State: "running", LastRound: "2026-10-14T08:00:00Z",
		}},
	}
	render := func(t *testing.T, cols int) string {
		t.Helper()
		fakeTerminal(t, cols)
		return captureStdout(t, func() { printReportTable(rep) })
	}

	// locateSection finds a section's header-and-row slice in a parsed
	// render.
	locateSection := func(t *testing.T, rows [][]string, header string, cols int) [][]string {
		t.Helper()
		for i, r := range rows {
			if len(r) == cols && r[0] == header {
				return rows[i : i+2]
			}
		}
		t.Fatalf("no %s section in the render: %q", header, rows)
		return nil
	}

	// The natural render: each section's widths measured from its own
	// header-and-row slice.
	natural := tableRows(t, render(t, 0))
	workersRows := locateSection(t, natural, "WORKER", 6)
	workersWidths := tableWidths(workersRows, 6)
	runsRows := locateSection(t, natural, "WORKFLOW ID", 3)
	runsWidths := tableWidths(runsRows, 3)

	t.Run("each section cuts its own widest free-text column", func(t *testing.T) {
		// A terminal 20 columns under the workers section's natural width:
		// that section cuts WORKER; the runs section — wider still — cuts
		// its own WORKFLOW ID by its own excess.
		terminal := naturalTableWidth(workersWidths) - 20
		workersWide, workersCap := expectedFlexCap(workersWidths, []int{0, 4}, terminal)
		if workersWide != 0 || workersCap <= flexMinWidth {
			t.Fatalf("workers model = (flex %d, cap %d), want WORKER capped above the floor", workersWide, workersCap)
		}
		runsWide, runsCap := expectedFlexCap(runsWidths, []int{0, 2}, terminal)
		if runsWide != 0 || runsCap <= flexMinWidth {
			t.Fatalf("runs model = (flex %d, cap %d), want WORKFLOW ID capped above the floor", runsWide, runsCap)
		}

		rows := tableRows(t, render(t, terminal))
		cappedWorkers := locateSection(t, rows, "WORKER", 6)
		cappedRuns := locateSection(t, rows, "WORKFLOW ID", 3)

		assertCappedCell(t, "workers WORKER", cappedWorkers[1][0], workersRows[1][0], workersCap)
		for i := 1; i < 6; i++ {
			if cappedWorkers[1][i] != workersRows[1][i] {
				t.Errorf("workers fixed cell %d = %q, want byte-intact %q", i, cappedWorkers[1][i], workersRows[1][i])
			}
		}
		assertCappedCell(t, "runs WORKFLOW ID", cappedRuns[1][0], runsRows[1][0], runsCap)
		if got, want := cappedRuns[1][1:], runsRows[1][1:]; strings.Join(got, "|") != strings.Join(want, "|") {
			t.Errorf("runs fixed cells = %q, want the verdict and timestamp byte-intact %q", got, want)
		}

		// Per-section independence: each section's capped width lands
		// exactly at the budget minus breathing room — its own excess, not
		// a whole-report accounting.
		if got, want := naturalTableWidth(tableWidths(cappedWorkers, 6)), terminal-1; got != want {
			t.Errorf("capped workers section renders %d wide, want %d", got, want)
		}
		if got, want := naturalTableWidth(tableWidths(cappedRuns, 3)), terminal-1; got != want {
			t.Errorf("capped runs section renders %d wide, want %d", got, want)
		}
	})

	t.Run("a pipe renders every section uncapped", func(t *testing.T) {
		out := render(t, 0)
		if strings.Contains(out, "…") {
			t.Errorf("piped output carries a truncation marker:\n%s", out)
		}
		rows := tableRows(t, out)
		workers := locateSection(t, rows, "WORKER", 6)
		if workers[1][0] != workerName || workers[1][1] != "not running" {
			t.Errorf("workers row = %q, want the name whole and the state intact", workers[1])
		}
		runs := locateSection(t, rows, "WORKFLOW ID", 3)
		if runs[1][0] != workflowID || runs[1][1] != "running" {
			t.Errorf("runs row = %q, want the id whole and the state intact", runs[1])
		}
	})
}

// TestTaskLogFaceCarriesNoWidthLogic pins the streaming ruling: `wings log`
// prints captured bytes, never a table, so its face carries none of the
// width machinery — no tabwriter, no probe, no flex table, no truncation.
// The scan anchors on the log face's own source, the way the search
// attribute lockstep pins its registration: if the face moves files, teach
// this pin the new home rather than losing the ruling.
func TestTaskLogFaceCarriesNoWidthLogic(t *testing.T) {
	src, err := os.ReadFile("tasklog.go")
	if err != nil {
		t.Fatalf("read the log face's source: %v", err)
	}
	for _, symbol := range []string{"tabwriter", "terminalColumns", "flexTable", "truncateCell", "flexMinWidth"} {
		if strings.Contains(string(src), symbol) {
			t.Errorf("the wings log face carries %s — streaming output is never wrapped, capped, or truncated", symbol)
		}
	}
}
