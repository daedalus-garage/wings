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
