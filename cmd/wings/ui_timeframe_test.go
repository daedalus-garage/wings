package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daedalus-garage/wings/internal/activities"
	"github.com/daedalus-garage/wings/internal/metricsrelay"
)

// getJSON issues a GET to path with Accept: application/json and returns
// the status code, response header, and body.
func getJSON(t *testing.T, baseURL, path string) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, baseURL+path, nil)
	if err != nil {
		t.Fatalf("NewRequest %s: %v", path, err)
	}
	req.Header.Set("Accept", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read GET %s: %v", path, err)
	}
	return resp.StatusCode, resp.Header, string(body)
}

// postFormNoFollow posts form values without following redirects, returning
// status, header, and body.
func postFormNoFollow(t *testing.T, baseURL, path string, form url.Values) (int, http.Header, string) {
	t.Helper()
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	resp, err := client.PostForm(baseURL+path, form)
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read POST %s: %v", path, err)
	}
	return resp.StatusCode, resp.Header, string(body)
}

// --- pure timeframe functions ----------------------------------------------

func TestTimeframeSince(t *testing.T) {
	now := time.Date(2026, 6, 15, 14, 30, 0, 0, time.UTC)

	t.Run("default means whole ledger, zero since", func(t *testing.T) {
		since, ok := timeframeSince("", now)
		if !ok || !since.IsZero() {
			t.Errorf("timeframeSince(\"\") = (%v, %v), want zero-time, true", since, ok)
		}
	})

	for _, tf := range []string{"24h", "1w", "1mo", "1y"} {
		t.Run("rolling window "+tf, func(t *testing.T) {
			since, ok := timeframeSince(tf, now)
			if !ok {
				t.Errorf("timeframeSince(%q) ok = false, want true", tf)
				return
			}
			if since.IsZero() {
				t.Errorf("timeframeSince(%q) = zero time, want a rolling since-bound", tf)
			}
			if since.After(now) {
				t.Errorf("timeframeSince(%q) = %v, want a time at-or-before now", tf, since)
			}
		})
	}

	t.Run("custom since-date is midnight of that day", func(t *testing.T) {
		since, ok := timeframeSince("custom:2026-01-02", now)
		want := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
		if !ok || !since.Equal(want) {
			t.Errorf("timeframeSince(\"custom:2026-01-02\") = (%v, %v), want %v, true", since, ok, want)
		}
	})

	t.Run("custom future date is refused", func(t *testing.T) {
		since, ok := timeframeSince("custom:2099-01-01", now)
		if ok || !since.IsZero() {
			t.Errorf("timeframeSince(future) = (%v, %v), want zero-time, false", since, ok)
		}
	})

	t.Run("custom malformed date is refused", func(t *testing.T) {
		since, ok := timeframeSince("custom:not-a-date", now)
		if ok || !since.IsZero() {
			t.Errorf("timeframeSince(malformed) = (%v, %v), want zero-time, false", since, ok)
		}
	})

	t.Run("unknown timeframe is refused", func(t *testing.T) {
		since, ok := timeframeSince("bogus", now)
		if ok || !since.IsZero() {
			t.Errorf("timeframeSince(\"bogus\") = (%v, %v), want zero-time, false", since, ok)
		}
	})
}

func TestEntriesInWindow(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	entries := []metricsrelay.Entry{
		{At: base.Add(-2 * time.Hour)},
		{At: base.Add(-1 * time.Hour)},
		{At: base},
		{At: base.Add(time.Hour)},
	}

	t.Run("zero since returns everything unchanged", func(t *testing.T) {
		got := entriesInWindow(entries, time.Time{})
		if len(got) != len(entries) {
			t.Errorf("entriesInWindow(zero) = %d entries, want %d", len(got), len(entries))
		}
		for i := range entries {
			if got[i].At != entries[i].At {
				t.Errorf("entriesInWindow(zero)[%d] = %v, want %v", i, got[i].At, entries[i].At)
			}
		}
	})

	t.Run("since-bound keeps at-or-after entries", func(t *testing.T) {
		got := entriesInWindow(entries, base.Add(-30*time.Minute))
		if len(got) != 2 {
			t.Errorf("entriesInWindow = %d entries, want 2 (base, base+1h)", len(got))
			return
		}
		want := []time.Time{base, base.Add(time.Hour)}
		for i := range want {
			if got[i].At != want[i] {
				t.Errorf("entriesInWindow[%d] = %v, want %v", i, got[i].At, want[i])
			}
		}
	})

	t.Run("since-bound equal to an entry keeps it", func(t *testing.T) {
		got := entriesInWindow(entries, base)
		if len(got) != 2 {
			t.Errorf("entriesInWindow(base) = %d entries, want 2 (base, base+1h)", len(got))
		}
	})
}

func TestWindowLabel(t *testing.T) {
	now := time.Date(2026, 6, 15, 14, 30, 0, 0, time.UTC)
	entries := []metricsrelay.Entry{
		{At: now.Add(-48 * time.Hour)},
	}
	defaultLabel := ledgerWindow(entries, now)

	t.Run("default renders ledger span", func(t *testing.T) {
		got := windowLabel("", entries, now)
		if got != defaultLabel {
			t.Errorf("windowLabel(\"\") = %q, want %q", got, defaultLabel)
		}
	})

	for _, tf := range []string{"24h", "1w", "1mo", "1y"} {
		t.Run("named window "+tf, func(t *testing.T) {
			got := windowLabel(tf, entries, now)
			if !strings.Contains(got, "window") {
				t.Errorf("windowLabel(%q) = %q, want a window label", tf, got)
			}
		})
	}

	t.Run("custom renders since-date", func(t *testing.T) {
		got := windowLabel("custom:2026-01-02", entries, now)
		if got != "custom window (since 2026-01-02)" {
			t.Errorf("windowLabel(custom) = %q, want custom window (since 2026-01-02)", got)
		}
	})

	t.Run("invalid custom falls back to default", func(t *testing.T) {
		got := windowLabel("custom:2099-01-01", entries, now)
		if got != defaultLabel {
			t.Errorf("windowLabel(future custom) = %q, want default %q", got, defaultLabel)
		}
		got = windowLabel("custom:not-a-date", entries, now)
		if got != defaultLabel {
			t.Errorf("windowLabel(malformed custom) = %q, want default %q", got, defaultLabel)
		}
	})
}

// --- JSON endpoints: the seven polled regions ------------------------------

func TestJSONWorkersAndRunsEmpty(t *testing.T) {
	h := newUIHarness(t)

	// Workers roster: no workers on record.
	code, _, body := getJSON(t, h.srv.URL, "/workers/rows")
	if code != http.StatusOK {
		t.Fatalf("/workers/rows = %d, want 200", code)
	}
	var w struct {
		Workers []interface{} `json:"workers"`
	}
	if err := json.Unmarshal([]byte(body), &w); err != nil {
		t.Fatalf("/workers/rows not valid JSON: %v: %s", err, body)
	}
	if len(w.Workers) != 0 {
		t.Errorf("/workers/rows workers = %d, want empty", len(w.Workers))
	}

	// Runs feed: no runs listed.
	code, _, body = getJSON(t, h.srv.URL, "/runs/rows")
	if code != http.StatusOK {
		t.Fatalf("/runs/rows = %d, want 200", code)
	}
	var r struct {
		Rows    []interface{} `json:"rows"`
		WalkErr string        `json:"walkErr"`
	}
	if err := json.Unmarshal([]byte(body), &r); err != nil {
		t.Fatalf("/runs/rows not valid JSON: %v: %s", err, body)
	}
	if len(r.Rows) != 0 {
		t.Errorf("/runs/rows rows = %d, want empty", len(r.Rows))
	}
}

func TestJSONRunDetail(t *testing.T) {
	h := newUIHarness(t)
	id := "listq-iss9"
	setDetailRun(t, h, id)

	code, _, body := getJSON(t, h.srv.URL, "/runs/"+id+"/run-"+id+"/body")
	if code != http.StatusOK {
		t.Fatalf("/runs/.../body = %d, want 200", code)
	}
	var d runBodyJSON
	if err := json.Unmarshal([]byte(body), &d); err != nil {
		t.Fatalf("run body not valid JSON: %v: %s", err, body)
	}
	if d.WorkflowID != id {
		t.Errorf("WorkflowID = %q, want %q", d.WorkflowID, id)
	}
	if d.RunID != "run-"+id {
		t.Errorf("RunID = %q, want %q", d.RunID, "run-"+id)
	}
	// No prices saved: the ledger total is the dash.
	if d.LedgerTotal != "—" {
		t.Errorf("LedgerTotal = %q, want the dash (no prices)", d.LedgerTotal)
	}
	// No grade stamp: no grade card.
	if d.GradeCard != nil {
		t.Errorf("GradeCard = %+v, want nil (no grade stamp)", d.GradeCard)
	}
}

func TestJSONCotDegraded(t *testing.T) {
	h := newUIHarness(t)

	// No Temporal setup: the CoT body is empty on a temporal error.
	code, _, body := getJSON(t, h.srv.URL, "/runs/listq-iss9/run-9/cot")
	if code != http.StatusOK {
		t.Fatalf("/cot = %d, want 200", code)
	}
	var cot struct {
		Body string `json:"body"`
	}
	if err := json.Unmarshal([]byte(body), &cot); err != nil {
		t.Fatalf("/cot not valid JSON: %v: %s", err, body)
	}
	if cot.Body != "" {
		t.Errorf("/cot body = %q, want empty (degraded)", cot.Body)
	}
}

func TestJSONModelsTimeframe(t *testing.T) {
	h := newUIHarness(t)
	now := time.Now()
	old := metricsrelay.Entry{At: now.Add(-48 * time.Hour), Worker: "w", Model: "mA", InputTokens: 100, OutputTokens: 100, Status: 200}
	recent := metricsrelay.Entry{At: now.Add(-10 * time.Minute), Worker: "w", Model: "mA", InputTokens: 100, OutputTokens: 100, Status: 200}
	seedLedger(h, []metricsrelay.Entry{old, recent})

	// No timeframe: whole ledger, both entries fold into the model row.
	code, _, body := getJSON(t, h.srv.URL, "/models/body")
	if code != http.StatusOK {
		t.Fatalf("/models/body = %d, want 200", code)
	}
	var m modelsBodyJSON
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		t.Fatalf("/models/body not valid JSON: %v: %s", err, body)
	}
	if m.Window == "" {
		t.Errorf("window empty, want the ledger span")
	}
	if len(m.ModelTable.Rows) != 1 || m.ModelTable.Rows[0].Key != "mA" {
		t.Errorf("modelTable = %+v, want one mA row", m.ModelTable.Rows)
	}

	// 24h: only the recent entry survives the window.
	code, _, body = getJSON(t, h.srv.URL, "/models/body?timeframe=24h")
	if code != http.StatusOK {
		t.Fatalf("/models/body?timeframe=24h = %d, want 200", code)
	}
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		t.Fatalf("/models/body?timeframe=24h not valid JSON: %v: %s", err, body)
	}
	if m.Window != "24h window" {
		t.Errorf("Window = %q, want 24h window", m.Window)
	}
	if len(m.ModelTable.Rows) != 1 || m.ModelTable.Rows[0].Calls != 1 {
		t.Errorf("modelTable = %+v, want one mA row with 1 call", m.ModelTable.Rows)
	}

	// Custom since-date: old entry (48h ago) is before any recent date, so
	// a custom date far in the past keeps both; one after both drops all.
	code, _, body = getJSON(t, h.srv.URL, "/models/body?timeframe=custom:2020-01-01")
	if code != http.StatusOK {
		t.Fatalf("/models/body?timeframe=custom:2020-01-01 = %d, want 200", code)
	}
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		t.Fatalf("/models/body custom not valid JSON: %v: %s", err, body)
	}
	if m.Window != "custom window (since 2020-01-01)" {
		t.Errorf("Window = %q, want custom window (since 2020-01-01)", m.Window)
	}

	// Future custom date: refused, falls back to the default face.
	code, _, body = getJSON(t, h.srv.URL, "/models/body?timeframe=custom:2099-01-01")
	if code != http.StatusOK {
		t.Fatalf("/models/body?timeframe=custom:2099-01-01 = %d, want 200", code)
	}
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		t.Fatalf("/models/body future custom not valid JSON: %v: %s", err, body)
	}
	if m.Window == "custom window (since 2099-01-01)" {
		t.Errorf("Window = %q, want the default face (future date refused)", m.Window)
	}

	// Malformed custom date: refused, falls back to the default face.
	code, _, body = getJSON(t, h.srv.URL, "/models/body?timeframe=custom:not-a-date")
	if code != http.StatusOK {
		t.Fatalf("/models/body?timeframe=custom:not-a-date = %d, want 200", code)
	}
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		t.Fatalf("/models/body malformed custom not valid JSON: %v: %s", err, body)
	}
	if m.Window == "custom window (since not-a-date)" {
		t.Errorf("Window = %q, want the default face (malformed date refused)", m.Window)
	}
}

func TestJSONMetricsTimeframe(t *testing.T) {
	h := newUIHarness(t)
	now := time.Now()
	old := metricsrelay.Entry{At: now.Add(-48 * time.Hour), Worker: "w", Source: "", Status: 200, InputTokens: 100, OutputTokens: 100}
	recent := metricsrelay.Entry{At: now.Add(-10 * time.Minute), Worker: "w", Source: "", Status: 200, InputTokens: 100, OutputTokens: 100}
	// A non-relay (otel) entry: Source != "", excluded from relay totals.
	otel := metricsrelay.Entry{At: now.Add(-5 * time.Minute), Worker: "w", Source: "otel", Status: 200, InputTokens: 50, OutputTokens: 50}
	seedLedger(h, []metricsrelay.Entry{old, recent, otel})

	// Default: whole ledger, both relay entries counted, otel excluded.
	code, _, body := getJSON(t, h.srv.URL, "/metrics/body")
	if code != http.StatusOK {
		t.Fatalf("/metrics/body = %d, want 200", code)
	}
	var m metricsBodyJSON
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		t.Fatalf("/metrics/body not valid JSON: %v: %s", err, body)
	}
	if m.Relay.Calls != 2 {
		t.Errorf("Relay.Calls = %d, want 2 (two relay entries, otel excluded)", m.Relay.Calls)
	}

	// 24h: only the recent relay entry survives.
	code, _, body = getJSON(t, h.srv.URL, "/metrics/body?timeframe=24h")
	if code != http.StatusOK {
		t.Fatalf("/metrics/body?timeframe=24h = %d, want 200", code)
	}
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		t.Fatalf("/metrics/body?timeframe=24h not valid JSON: %v: %s", err, body)
	}
	if m.Relay.Window != "24h window" {
		t.Errorf("Relay.Window = %q, want 24h window", m.Relay.Window)
	}
	if m.Relay.Calls != 1 {
		t.Errorf("Relay.Calls = %d, want 1 (only the recent relay entry)", m.Relay.Calls)
	}
}

func TestJSONKeysNotWired(t *testing.T) {
	h := newUIHarness(t)

	// The harness has no key store: the keys view is not wired.
	code, _, body := getJSON(t, h.srv.URL, "/keys/body")
	if code != http.StatusOK {
		t.Fatalf("/keys/body = %d, want 200", code)
	}
	var k keysBodyJSON
	if err := json.Unmarshal([]byte(body), &k); err != nil {
		t.Fatalf("/keys/body not valid JSON: %v: %s", err, body)
	}
	if !k.NotWired {
		t.Errorf("NotWired = false, want true (no key store wired)")
	}
	if k.StoreErr != "" || k.Locked || k.NoPassword {
		t.Errorf("keys JSON = %+v, want a clean not-wired face", k)
	}
}

// --- JSON determinism ------------------------------------------------------

func TestJSONDeterminism(t *testing.T) {
	h := newUIHarness(t)
	base := time.Date(2026, 1, 14, 12, 0, 0, 0, time.UTC)
	seedLedger(h, []metricsrelay.Entry{
		{At: base.Add(-time.Minute), Worker: "w", Model: "mA", InputTokens: 100, OutputTokens: 100, Status: 200},
		{At: base, Worker: "w", Model: "mB", InputTokens: 200, OutputTokens: 50, Status: 200},
	})

	first := func(path string) string {
		_, _, body := getJSON(t, h.srv.URL, path)
		return body
	}

	for _, path := range []string{
		"/models/body",
		"/metrics/body",
		"/keys/body",
		"/workers/rows",
		"/runs/rows",
	} {
		a := first(path)
		b := first(path)
		if a != b {
			t.Errorf("%s JSON not byte-identical across polls:\nfirst:  %s\nsecond: %s", path, a, b)
		}
	}

	// The run detail's polled regions ride the same contract: the body
	// fold's absolute faces read the describe/history endpoints (never
	// the wall), the ages fold the feed's own stamps, and the CoT box's
	// one text field carries no clock — two identical asks render two
	// identical payloads.
	setDetailRun(t, h, "listq-det")
	for _, path := range []string{
		"/runs/listq-det/run-listq-det/body",
		"/runs/listq-det/run-listq-det/cot",
	} {
		a := first(path)
		b := first(path)
		if a != b {
			t.Errorf("%s JSON not byte-identical across polls:\nfirst:  %s\nsecond: %s", path, a, b)
		}
	}
}

// --- timeframe control: the rendered seat and the wider windows ------------

// TestTimeframeControlSeat pins the control pair's rendered face per data
// tab: each table's header row carries the select and the hidden
// custom-date input stamped with the tab key — the pair whose choice
// persists under the dd-tf-<tab> localStorage keys the foot script reads
// at sync and writes through on every change — the models tab's seat
// rides its by-model table alone, and the runs feed, whose cost figures
// answer the run's whole span by contract, carries none.
func TestTimeframeControlSeat(t *testing.T) {
	h := newUIHarness(t)
	kh := newKeysHarness(t)
	enrollKey(t, kh, "k1", nil)

	selectFor := func(tab string) string {
		return `data-dd-tab="` + tab + `" aria-label="timeframe">`
	}
	dateFor := func(tab string) string {
		return `data-dd-tab="` + tab + `" aria-label="custom since date">`
	}

	models := h.get(t, "/models")
	for _, want := range []string{
		selectFor("models"), dateFor("models"),
		`<option value="1w">1w</option>`,
		`<option value="1mo">1mo</option>`,
		`<option value="1y">1y</option>`,
	} {
		if !strings.Contains(models, want) {
			t.Errorf("the models page lost the timeframe seat's %q:\n%s", want, models)
		}
	}

	if metrics := h.get(t, "/metrics"); !strings.Contains(metrics, selectFor("metrics")) || !strings.Contains(metrics, dateFor("metrics")) {
		t.Errorf("the metrics page lost its timeframe seat:\n%s", metrics)
	}
	if keys := kh.get(t, "/keys"); !strings.Contains(keys, selectFor("keys")) || !strings.Contains(keys, dateFor("keys")) {
		t.Errorf("the keys page lost its timeframe seat:\n%s", keys)
	}
	if runs := h.get(t, "/runs"); strings.Contains(runs, `aria-label="timeframe"`) {
		t.Errorf("the runs feed carries a timeframe seat its whole-span figures cannot honor:\n%s", runs)
	}

	// The persistence contract rides the foot script: the tab's choice and
	// its custom-date half live under the dd-tf-<tab> keys; an emptied
	// date field drops its key, so the tab falls back to the default face,
	// never to a stale date.
	for _, want := range []string{
		`localStorage.getItem('dd-tf-'+tab)`,
		`localStorage.getItem('dd-tf-custom-'+tab)`,
		`localStorage.setItem('dd-tf-'+tab,v)`,
		`localStorage.removeItem('dd-tf-custom-'+tab)`,
	} {
		if !strings.Contains(models, want) {
			t.Errorf("the foot script lost the timeframe selection's persistence %q", want)
		}
	}
}

// TestJSONWeekMonthYearTimeframes pins the wider window bounds on the
// JSON faces: 1w drops an 8-day-old call while 1mo (30 days) and 1y (365)
// keep it, every label names its own window, and the keys fold answers
// the same bounds per enrolled alias — the tab's selection rides the
// query the same way on every polled body.
func TestJSONWeekMonthYearTimeframes(t *testing.T) {
	h := newUIHarness(t)
	now := time.Now()
	old := metricsrelay.Entry{At: now.Add(-8 * 24 * time.Hour), Worker: "w", Model: "mA", InputTokens: 100, OutputTokens: 100, Status: 200}
	recent := metricsrelay.Entry{At: now.Add(-10 * time.Minute), Worker: "w", Model: "mA", InputTokens: 100, OutputTokens: 100, Status: 200}
	seedLedger(h, []metricsrelay.Entry{old, recent})

	modelCalls := func(path string) (string, int64) {
		t.Helper()
		code, _, body := getJSON(t, h.srv.URL, path)
		if code != http.StatusOK {
			t.Fatalf("%s = %d, want 200: %s", path, code, body)
		}
		var m modelsBodyJSON
		if err := json.Unmarshal([]byte(body), &m); err != nil {
			t.Fatalf("%s not valid JSON: %v: %s", path, err, body)
		}
		if len(m.ModelTable.Rows) != 1 || m.ModelTable.Rows[0].Key != "mA" {
			t.Fatalf("%s modelTable = %+v, want one mA row", path, m.ModelTable.Rows)
		}
		return m.Window, m.ModelTable.Rows[0].Calls
	}
	if w, c := modelCalls("/models/body"); c != 2 || w == "" {
		t.Errorf("default face: window %q, calls %d, want the whole ledger's 2", w, c)
	}
	if w, c := modelCalls("/models/body?timeframe=1w"); c != 1 || w != "1 week window" {
		t.Errorf("1w: window %q, calls %d, want the week's 1", w, c)
	}
	if w, c := modelCalls("/models/body?timeframe=1mo"); c != 2 || w != "1 month window" {
		t.Errorf("1mo: window %q, calls %d, want both (the 30-day bound keeps the 8-day-old call)", w, c)
	}
	if w, c := modelCalls("/models/body?timeframe=1y"); c != 2 || w != "1 year window" {
		t.Errorf("1y: window %q, calls %d, want both", w, c)
	}

	// The metrics totals answer the same bounds.
	relayCalls := func(path string) (string, int64) {
		t.Helper()
		code, _, body := getJSON(t, h.srv.URL, path)
		if code != http.StatusOK {
			t.Fatalf("%s = %d, want 200: %s", path, code, body)
		}
		var m metricsBodyJSON
		if err := json.Unmarshal([]byte(body), &m); err != nil {
			t.Fatalf("%s not valid JSON: %v: %s", path, err, body)
		}
		return m.Relay.Window, m.Relay.Calls
	}
	if w, c := relayCalls("/metrics/body?timeframe=1w"); c != 1 || w != "1 week window" {
		t.Errorf("metrics 1w: window %q, calls %d, want the week's 1", w, c)
	}
	if w, c := relayCalls("/metrics/body?timeframe=1y"); c != 2 || w != "1 year window" {
		t.Errorf("metrics 1y: window %q, calls %d, want both", w, c)
	}

	// The keys fold answers its tab's selection per enrolled alias: no
	// prices are saved here, so the row's cost stays the dash and the
	// counts alone tell the window's story.
	kh := newKeysHarness(t)
	enrollKey(t, kh, "k1", nil)
	kh.led.Append(metricsrelay.Entry{At: now.Add(-8 * 24 * time.Hour), Worker: "w", Alias: "k1", Model: "mA", InputTokens: 100, Status: 200})

	keyCalls := func(path string) int64 {
		t.Helper()
		code, _, body := getJSON(t, kh.srv.URL, path)
		if code != http.StatusOK {
			t.Fatalf("%s = %d, want 200: %s", path, code, body)
		}
		var kb keysBodyJSON
		if err := json.Unmarshal([]byte(body), &kb); err != nil {
			t.Fatalf("%s not valid JSON: %v: %s", path, err, body)
		}
		if len(kb.Rows) != 1 {
			t.Fatalf("%s rows = %+v, want the enrolled k1", path, kb.Rows)
		}
		return kb.Rows[0].Calls
	}
	if c := keyCalls("/keys/body"); c != 1 {
		t.Errorf("keys default face: k1 calls = %d, want the whole ledger's 1", c)
	}
	if c := keyCalls("/keys/body?timeframe=1w"); c != 0 {
		t.Errorf("keys 1w: k1 calls = %d, want the 8-day-old call windowed out", c)
	}
	if c := keyCalls("/keys/body?timeframe=1mo"); c != 1 {
		t.Errorf("keys 1mo: k1 calls = %d, want the month bound keeping the call", c)
	}
}

// --- run cost line: override wins over derived -----------------------------
func TestRunLedgerCostOverride(t *testing.T) {
	led := &metricsrelay.Ledger{}
	base := time.Now().Add(-time.Hour)
	wid := "listq-iss9"
	task := ledgerTaskID(wid)

	led.Append(metricsrelay.Entry{At: base, Worker: "w", Task: task, Model: "mA", InputTokens: 1_000_000, Status: 200})

	newServer := func(oc *costOverrideStore) *uiServer {
		return &uiServer{
			ledger:        led,
			prices:        map[string]modelPrice{"mA": {In: 3, Out: 2, Cached: 1}},
			overrideStore: oc,
		}
	}

	// No override store: the derived figure.
	rows, total := newServer(nil).runLedgerCost(wid)
	if len(rows) != 1 || rows[0].Model != "mA" || rows[0].Cost != "$3.0000" || total != "$3.0000" {
		t.Errorf("derived: rows = %+v, total = %q, want mA $3.0000 / $3.0000", rows, total)
	}

	// With an override: the override wins.
	ocstore, err := openCostOverrideStore(filepath.Join(t.TempDir(), "overrides.db"))
	if err != nil {
		t.Fatalf("open cost override store: %v", err)
	}
	defer ocstore.Close()
	if err := ocstore.set(wid, "mA", "$7.5000"); err != nil {
		t.Fatalf("set override: %v", err)
	}
	rows, _ = newServer(ocstore).runLedgerCost(wid)
	if len(rows) != 1 || rows[0].Cost != "$7.5000" {
		t.Errorf("override: rows = %+v, want mA $7.5000", rows)
	}

	// Restore (delete): back to the derived figure.
	if err := ocstore.delete(wid, "mA"); err != nil {
		t.Fatalf("delete override: %v", err)
	}
	rows, _ = newServer(ocstore).runLedgerCost(wid)
	if len(rows) != 1 || rows[0].Cost != "$3.0000" {
		t.Errorf("restored: rows = %+v, want mA $3.0000 (derived)", rows)
	}
}

// --- cost override store: set / load / delete ------------------------------

func TestCostOverrideStore(t *testing.T) {
	store, err := openCostOverrideStore(filepath.Join(t.TempDir(), "overrides.db"))
	if err != nil {
		t.Fatalf("open cost override store: %v", err)
	}
	defer store.Close()

	wid := "listq-iss9"

	// Empty run has no overrides.
	ovs, err := store.loadForRun(wid)
	if err != nil {
		t.Fatalf("loadForRun(empty): %v", err)
	}
	if len(ovs) != 0 {
		t.Errorf("loadForRun(empty) = %+v, want empty", ovs)
	}

	// Set two models for the same run.
	if err := store.set(wid, "mA", "$7.5000"); err != nil {
		t.Fatalf("set mA: %v", err)
	}
	if err := store.set(wid, "mB", "$1.2500"); err != nil {
		t.Fatalf("set mB: %v", err)
	}
	ovs, err = store.loadForRun(wid)
	if err != nil {
		t.Fatalf("loadForRun(two): %v", err)
	}
	if len(ovs) != 2 {
		t.Errorf("loadForRun(two) = %d entries, want 2", len(ovs))
	}
	if got := ovs["mA"].Override; got != "$7.5000" {
		t.Errorf("ovs[mA].Override = %q, want $7.5000", got)
	}
	if got := ovs["mB"].Override; got != "$1.2500" {
		t.Errorf("ovs[mB].Override = %q, want $1.2500", got)
	}

	// Upsert overwrites the existing value.
	if err := store.set(wid, "mA", "$9.9900"); err != nil {
		t.Fatalf("upsert mA: %v", err)
	}
	ovs, _ = store.loadForRun(wid)
	if got := ovs["mA"].Override; got != "$9.9900" {
		t.Errorf("ovs[mA].Override after upsert = %q, want $9.9900", got)
	}

	// Delete restores: mA is gone, mB remains.
	if err := store.delete(wid, "mA"); err != nil {
		t.Fatalf("delete mA: %v", err)
	}
	ovs, _ = store.loadForRun(wid)
	if len(ovs) != 1 || ovs["mB"].Override != "$1.2500" {
		t.Errorf("loadForRun(after delete) = %+v, want only mB at $1.2500", ovs)
	}

	// Deleting an unknown model is a no-op.
	if err := store.delete(wid, "nonexistent"); err != nil {
		t.Errorf("delete(nonexistent) = %v, want nil", err)
	}

	// Nil store is a safe no-op.
	var nilStore *costOverrideStore
	if _, err := nilStore.loadForRun(wid); err != nil {
		t.Errorf("nilStore.loadForRun = %v, want nil error", err)
	}
	if err := nilStore.set(wid, "mA", "$1"); err != nil {
		t.Errorf("nilStore.set = %v, want nil error", err)
	}
	if err := nilStore.delete(wid, "mA"); err != nil {
		t.Errorf("nilStore.delete = %v, want nil error", err)
	}
}

// --- saveRunOverride via HTTP ----------------------------------------------

func TestSaveRunOverrideHTTP(t *testing.T) {
	ocstore, err := openCostOverrideStore(filepath.Join(t.TempDir(), "overrides.db"))
	if err != nil {
		t.Fatalf("open cost override store: %v", err)
	}
	defer ocstore.Close()

	led := &metricsrelay.Ledger{}
	s := &uiServer{
		ledger:        led,
		prices:        map[string]modelPrice{"mA": {In: 3, Out: 2, Cached: 1}},
		overrideStore: ocstore,
	}
	// Seed a priced ledger entry so runLedgerCost has something to fold.
	led.Append(metricsrelay.Entry{
		At:          time.Now().Add(-time.Hour),
		Worker:      "w",
		Wire:        metricsrelay.WireAnthropic,
		Task:        "listq-iss9",
		Round:       "1",
		Model:       "mA",
		InputTokens: 1_000_000,
		Status:      200,
	})
	mux := s.routes()
	srv := httptest.NewServer(mux)
	defer srv.Close()

	wid := "listq-iss9"
	run := "run-1"
	path := "/runs/" + wid + "/" + run + "/override"

	// Save an override.
	code, _, body := postFormNoFollow(t, srv.URL, path, url.Values{"model": {"mA"}, "override": {"$7.5000"}})
	if code != http.StatusNoContent {
		t.Errorf("save override = %d, want 204: %s", code, body)
	}
	// The override now wins over the derived figure.
	rows, _ := s.runLedgerCost(wid)
	if len(rows) != 1 || rows[0].Cost != "$7.5000" {
		t.Errorf("after save: rows = %+v, want mA $7.5000", rows)
	}

	// Restore (empty override): back to the derived figure.
	code, _, body = postFormNoFollow(t, srv.URL, path, url.Values{"model": {"mA"}, "override": {""}})
	if code != http.StatusNoContent {
		t.Errorf("restore override = %d, want 204: %s", code, body)
	}
	rows, _ = s.runLedgerCost(wid)
	if len(rows) != 1 || rows[0].Cost != "$3.0000" {
		t.Errorf("after restore: rows = %+v, want mA $3.0000 (derived)", rows)
	}

	// Missing model is a 400; an empty override is a restore (204), not an
	// error — that branch is covered by the restore test above.
	code, _, _ = postFormNoFollow(t, srv.URL, path, url.Values{"override": {"$1"}})
	if code != http.StatusBadRequest {
		t.Errorf("save missing model = %d, want 400", code)
	}
}

// --- grade card JSON conversion --------------------------------------------

func TestGradeCardToJSON(t *testing.T) {
	g := &uiGradeCard{
		Sum:            "7.5",
		JudgeOne:       "3",
		JudgeTwo:       "4.5",
		JudgeOneReport: "The diff fits the brief.",
		JudgeTwoReport: "Two review loops, suite stayed green.",
		GradeRunID:     "listq-grade-listq-iss9",
		GradeRunRunID:  "grade-run-1",
		Roster: []uiRosterRow{
			{Label: "dev", Models: "mA → mB"},
			{Label: "reviewer", Models: "mR"},
		},
	}
	got := gradeCardToJSON(g)
	if got == nil {
		t.Fatal("gradeCardToJSON = nil, want a card")
	}
	if got.Sum != "7.5" || got.JudgeOne != "3" || got.JudgeTwo != "4.5" {
		t.Errorf("gradeCardToJSON scores = %q/%q/%q, want 7.5/3/4.5", got.Sum, got.JudgeOne, got.JudgeTwo)
	}
	if got.JudgeOneReport != "The diff fits the brief." || got.JudgeTwoReport != "Two review loops, suite stayed green." {
		t.Errorf("gradeCardToJSON reports = %q/%q, want the judge reports", got.JudgeOneReport, got.JudgeTwoReport)
	}
	if got.GradeRunID != "listq-grade-listq-iss9" || got.GradeRunRunID != "grade-run-1" {
		t.Errorf("gradeCardToJSON ids = %q/%q, want listq-grade-listq-iss9/grade-run-1", got.GradeRunID, got.GradeRunRunID)
	}
	if len(got.Roster) != 2 || got.Roster[0].Label != "dev" || got.Roster[0].Models != "mA → mB" || got.Roster[1].Label != "reviewer" || got.Roster[1].Models != "mR" {
		t.Errorf("gradeCardToJSON roster = %+v, want dev/mA→mB and reviewer/mR", got.Roster)
	}

	// nil grade card → nil JSON.
	if got := gradeCardToJSON(nil); got != nil {
		t.Errorf("gradeCardToJSON(nil) = %+v, want nil", got)
	}
}

// --- the grade row's layout flip -------------------------------------------

// TestRunDetailGradeRowLayout pins the grade row's two faces: a graded run
// lays the grade card and the metrics card out as one grid row (the
// dd-run-grade hook inside the grid wrapper), an ungraded run drops the
// grid wrapper entirely and the metrics card keeps its own bottom margin —
// the same card never renders a phantom gutter.
func TestRunDetailGradeRowLayout(t *testing.T) {
	const grid = `<div class="grid lg:grid-cols-2 gap-3 mb-4">`
	const metricsCardInGrid = `<div class="card p-4 grid gap-2 text-sm sm:grid-cols-3">`
	const metricsCardAlone = `<div class="card p-4 mb-4 grid gap-2 text-sm sm:grid-cols-3">`

	t.Run("graded, the cards share the row", func(t *testing.T) {
		h := newUIHarness(t)
		id := "listq-iss9"
		seedGradedRun(t, h, id, time.Now().Add(-time.Hour), activities.GradeStamp{
			JudgeOne: 3, JudgeTwo: 4.5, Sum: 7.5,
		})
		out := h.get(t, "/runs/"+id+"/run-9")
		if !strings.Contains(out, grid) {
			t.Errorf("the graded detail page lost the two-card grid row:\n%s", out)
		}
		if !strings.Contains(out, `<div class="card p-4 dd-run-grade">`) {
			t.Errorf("the grade card lost its JSON hook:\n%s", out)
		}
		if !strings.Contains(out, metricsCardInGrid) || strings.Contains(out, metricsCardAlone) {
			t.Errorf("the metrics card must ride the grid (no own margin) on a graded run:\n%s", out)
		}
	})

	t.Run("ungraded, the metrics card stands alone", func(t *testing.T) {
		h := newUIHarness(t)
		id := "listq-iss9"
		setDetailRun(t, h, id)
		// The absence reads on the rendered run region, not the whole page:
		// the page shell ships the foot script's own copy of the grade hook
		// (ddUpdateRun's escalation check must keep referencing it so a
		// grade arriving mid-session still flips the face), and the
		// ungraded wrapper renders inert with an empty class — the region
		// fragment is the face under test.
		region := h.get(t, "/runs/"+id+"/run-"+id+"/body")
		if strings.Contains(region, grid) || strings.Contains(region, `<div class="card p-4 dd-run-grade">`) {
			t.Errorf("the ungraded run region rendered the grade row:\n%s", region)
		}
		if !strings.Contains(region, metricsCardAlone) {
			t.Errorf("the ungraded run region lost the metrics card's own margin:\n%s", region)
		}
	})
}

// --- the override's faces on the rendered page -----------------------------

// TestRunDetailOverrideFaces pins the override's page faces: the ledger
// row renders the derived figure alone until an override is stored, the
// stored face keeps the derived figure as its visible reference line, the
// header's Cost cell answers the same effective figure the row does, a
// restore returns the derived face, and an override survives the store's
// close and reopen on the same path — the daemon's restart.
func TestRunDetailOverrideFaces(t *testing.T) {
	h := newUIHarness(t)
	id := "listq-iss9"
	setDetailRun(t, h, id)
	h.s.swapPrices(map[string]modelPrice{"mA": {In: 3, Out: 2}})
	h.led.Append(metricsrelay.Entry{
		At: time.Now().Add(-time.Hour), Worker: "w", Wire: metricsrelay.WireAnthropic,
		Task: ledgerTaskID(id), Round: "1", Model: "mA", InputTokens: 1_000_000, Status: 200,
	})
	storePath := filepath.Join(t.TempDir(), "overrides.db")
	store, err := openCostOverrideStore(storePath)
	if err != nil {
		t.Fatalf("open cost override store: %v", err)
	}
	h.s.overrideStore = store

	derivedRow := `<td class="mcell mono" data-th="Cost USD">$3.0000</td>`
	derivedCostCell := `no priced call renders —">$3.0000</span></div>`
	out := h.get(t, "/runs/"+id+"/run-"+id)
	if !strings.Contains(out, derivedRow) {
		t.Errorf("unoverridden, the ledger row must render the derived figure alone:\n%s", out)
	}
	if !strings.Contains(out, derivedCostCell) {
		t.Errorf("the header's Cost cell must answer the derived total until an override wins:\n%s", out)
	}
	if strings.Contains(out, `>derived $3.0000</span>`) {
		t.Errorf("no override on record, yet the row renders a derived reference line:\n%s", out)
	}

	// Save $7.5 through the form post: the stored face wins the cell and
	// the header, and the derived figure drops to the reference line.
	if code, _, body := postFormNoFollow(t, h.srv.URL, "/runs/"+id+"/run-"+id+"/override",
		url.Values{"model": {"mA"}, "override": {"7.5"}}); code != http.StatusNoContent {
		t.Fatalf("save override = %d, want 204: %s", code, body)
	}
	out = h.get(t, "/runs/"+id+"/run-"+id)
	if !strings.Contains(out, `<td class="mcell mono" data-th="Cost USD">$7.5 <span class="text-slate-400 text-xs">derived $3.0000</span></td>`) {
		t.Errorf("the stored override's row lost the derived reference line:\n%s", out)
	}
	if !strings.Contains(out, `no priced call renders —">$7.5000</span></div>`) {
		t.Errorf("the header's Cost cell must answer the stored figure once it wins:\n%s", out)
	}

	// The restart: the store closes and reopens on the same path, the way
	// the daemon rewires it at boot — the stored face must outlive the
	// handle.
	store.Close()
	reopened, err := openCostOverrideStore(storePath)
	if err != nil {
		t.Fatalf("reopen cost override store: %v", err)
	}
	defer reopened.Close()
	h.s.overrideStore = reopened
	out = h.get(t, "/runs/"+id+"/run-"+id)
	if !strings.Contains(out, `>$7.5 <span class="text-slate-400 text-xs">derived $3.0000</span>`) {
		t.Errorf("the override did not survive the store's close and reopen:\n%s", out)
	}

	// Restore (an empty override posts): back to the derived face, the
	// reference line gone with it.
	if code, _, body := postFormNoFollow(t, h.srv.URL, "/runs/"+id+"/run-"+id+"/override",
		url.Values{"model": {"mA"}, "override": {""}}); code != http.StatusNoContent {
		t.Fatalf("restore override = %d, want 204: %s", code, body)
	}
	out = h.get(t, "/runs/"+id+"/run-"+id)
	if !strings.Contains(out, derivedRow) || !strings.Contains(out, derivedCostCell) {
		t.Errorf("the restore did not return the derived faces:\n%s", out)
	}
	if strings.Contains(out, `>derived $3.0000</span>`) {
		t.Errorf("a restored run still renders the derived reference line:\n%s", out)
	}
}
