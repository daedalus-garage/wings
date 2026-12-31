package metricsrelay

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// The Decision API entry's operational faces (the verdict key dash parity
// task): the `verdict` quota format's one-shot classify check pinned
// against a stub systemone server (the classifyServer pattern from
// internal/activities — the request decoded into locally-tagged shapes so
// a wire-tag drift fails these pins), the verdict-usage report endpoint the
// repair path files its fire-and-forget telemetry through, and the
// verdict-call rows' store/ledger round-trips with their nullable faces.

// verdictStub is the stub systemone endpoint: every request is recorded
// and answered with the configured status and body. The requests slice and
// a mutex keep the handlers race-safe under the -race-defaulted suite.
type verdictStub struct {
	srv      *httptest.Server
	mu       sync.Mutex
	requests []verdictStubRequest
	status   int
	body     string
}

type verdictStubRequest struct {
	method string
	path   string
	model  string
	auth   string
	// state is the request's state field and questions its named question
	// map, decoded with the wire tags the endpoint contract fixes.
	state     string
	questions map[string]struct {
		Type         string            `json:"type"`
		Instructions string            `json:"instructions"`
		Criteria     map[string]string `json:"criteria"`
	}
}

func newVerdictStub(t *testing.T, status int, body string) *verdictStub {
	t.Helper()
	vs := &verdictStub{status: status, body: body}
	vs.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model     string `json:"model"`
			State     string `json:"state"`
			Questions map[string]struct {
				Type         string            `json:"type"`
				Instructions string            `json:"instructions"`
				Criteria     map[string]string `json:"criteria"`
			} `json:"questions"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		vs.mu.Lock()
		vs.requests = append(vs.requests, verdictStubRequest{
			method:    r.Method,
			path:      r.URL.Path,
			model:     req.Model,
			auth:      r.Header.Get("Authorization"),
			state:     req.State,
			questions: req.Questions,
		})
		vs.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		w.Write([]byte(body))
	}))
	t.Cleanup(vs.srv.Close)
	return vs
}

func (vs *verdictStub) count() int {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	return len(vs.requests)
}

func (vs *verdictStub) last() verdictStubRequest {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	return vs.requests[len(vs.requests)-1]
}

// legacyVerdictAnswer is the legacy top-level answers face for the named
// marker and confidence; envelopeVerdictAnswer wraps the same answer in
// the Cloudflare result envelope with sibling fields — both faces the
// decode must accept.
func legacyVerdictAnswer(marker string, conf float64) string {
	b, _ := json.Marshal(map[string]any{
		"answers": map[string]any{
			"verdict": map[string]any{"type": "choice", "choice": marker, "confidence": conf},
		},
	})
	return string(b)
}

func envelopeVerdictAnswer(marker string, conf float64) string {
	b, _ := json.Marshal(map[string]any{
		"result": map[string]any{
			"model":   "clef-flash",
			"answers": map[string]any{"verdict": map[string]any{"type": "choice", "choice": marker, "confidence": conf}},
			"usage":   map[string]any{"input_tokens": 222, "output_tokens": 0},
		},
		"success": true, "errors": []any{}, "messages": []any{},
	})
	return string(b)
}

// putDecisionKey seeds the reserved decision row pointing at the stub —
// the shape every verdict check below starts from (the quota triple's
// unknown face seeded, the dash save's own create shape).
func putDecisionKey(t *testing.T, s *Store, rawURL string) ManagedKey {
	t.Helper()
	k := ManagedKey{
		Alias: DecisionAlias, Wire: WireDecision,
		URL: rawURL, Models: []string{"tev1:latest"}, Key: "sk-decision-material",
		Tier: 1, Enabled: true, QuotaFormat: QuotaFormatVerdict,
		QuotaUsedPercentage: -1,
	}
	mustPutKey(t, s, k)
	return k
}

// TestVerdictQuotaCheckBinary pins the `verdict` format's check (design
// decision 1, the maintainer's Q1 ruling): one smallest classify call in
// the exact ProbeDecisionEndpoint request shape against the stored entry —
// a 200 decision-capable answer in either wire face persists valid,
// everything else persists invalid — and no quota percentage ever written
// (the format has none: the triple's unknown face stands, UQ7). The check
// is observational: it never errors on a dead or refusing endpoint (the
// binary ruling), never dries or disables the entry.
func TestVerdictQuotaCheckBinary(t *testing.T) {
	now := testBase

	t.Run("a live endpoint persists valid after one classify call", func(t *testing.T) {
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.now = func() time.Time { return now }
		vs := newVerdictStub(t, http.StatusOK, legacyVerdictAnswer("APPROVED", 0.9))
		k := putDecisionKey(t, s, vs.srv.URL)

		if err := p.QuotaCheck(&k); err != nil {
			t.Fatalf("QuotaCheck(verdict): %v", err)
		}
		if got := vs.count(); got != 1 {
			t.Fatalf("the stub saw %d requests, want exactly one classify call", got)
		}
		req := vs.last()
		if req.method != http.MethodPost {
			t.Errorf("request method = %q, want POST", req.method)
		}
		if req.path != "/systemone" {
			t.Errorf("request path = %q, want /systemone (the stored url is the /v1 base)", req.path)
		}
		if req.model != "tev1:latest" {
			t.Errorf("request model = %q, want the entry's one decision model", req.model)
		}
		if req.auth != "Bearer sk-decision-material" {
			t.Errorf("Authorization = %q, want the stored key as the Bearer", req.auth)
		}
		if req.state == "" {
			t.Error("request state is empty, want the fixed probe state carried as data")
		}
		q, ok := req.questions["verdict"]
		if !ok {
			t.Fatalf("questions = %v, want a named \"verdict\" question", req.questions)
		}
		if q.Type != "choice" || q.Instructions == "" {
			t.Errorf("verdict question = (%q, instructed %v), want an instructed choice question", q.Type, q.Instructions != "")
		}
		for _, marker := range []string{"APPROVED", "CHANGES_REQUESTED", "NEEDS_MAINTAINER", "REBUILD"} {
			if q.Criteria[marker] == "" {
				t.Errorf("criteria = %v, want a non-empty entry for the marker %q", q.Criteria, marker)
			}
		}
		if len(q.Criteria) != 4 {
			t.Errorf("criteria = %v, want exactly the four review markers", q.Criteria)
		}

		if k.Validity != "valid" {
			t.Errorf("checked entry validity = %q, want valid", k.Validity)
		}
		if !k.ValidatedAt.Equal(now) {
			t.Errorf("validated at = %v, want the pool's clock %v", k.ValidatedAt, now)
		}
		// The persisted answer: a fresh read of the store carries it —
		// SetKeyValidity, not just the caller's struct.
		stored, found, err := s.Key(DecisionAlias)
		if err != nil || !found {
			t.Fatalf("Key(decision) = (%+v, %v, %v), want the row", stored, found, err)
		}
		if stored.Validity != "valid" || !stored.ValidatedAt.Equal(now) {
			t.Errorf("stored verdict = (%q, %v), want (valid, %v)", stored.Validity, stored.ValidatedAt, now)
		}
		// No usage-percentage source: the triple's unknown face stands.
		if stored.QuotaUsedPercentage != -1 {
			t.Errorf("stored percentage = %g, want -1 (the verdict format never writes a percentage)", stored.QuotaUsedPercentage)
		}
		if stored.QuotaWindowType != "" || !stored.QuotaResetTimestamp.IsZero() {
			t.Errorf("stored triple = (%q, %v), want the unknown face untouched", stored.QuotaWindowType, stored.QuotaResetTimestamp)
		}
		// Observational only: the check never dries or disables.
		if !stored.Enabled || stored.DryKind != "" {
			t.Errorf("stored row = (enabled %v, dry %q), want the check to leave the entry serving", stored.Enabled, stored.DryKind)
		}
	})

	t.Run("the Cloudflare result envelope face is decision-capable", func(t *testing.T) {
		s := openTempStore(t, 0)
		p := NewPool(s)
		vs := newVerdictStub(t, http.StatusOK, envelopeVerdictAnswer("CHANGES_REQUESTED", 0.3))
		putDecisionKey(t, s, vs.srv.URL)

		stored, _, _ := s.Key(DecisionAlias)
		if err := p.QuotaCheck(&stored); err != nil {
			t.Fatalf("QuotaCheck(verdict): %v", err)
		}
		if stored.Validity != "valid" {
			t.Errorf("validity = %q, want the envelope answer persisting valid", stored.Validity)
		}
	})

	t.Run("a refusal persists invalid and answers no error", func(t *testing.T) {
		s := openTempStore(t, 0)
		p := NewPool(s)
		vs := newVerdictStub(t, http.StatusInternalServerError, "boom")
		putDecisionKey(t, s, vs.srv.URL)

		stored, _, _ := s.Key(DecisionAlias)
		if err := p.QuotaCheck(&stored); err != nil {
			t.Fatalf("QuotaCheck(verdict, refusing endpoint) = %v, want nil (a dead endpoint reads invalid, not an error)", err)
		}
		if vs.count() != 1 {
			t.Errorf("the stub saw %d requests, want the one refused call (no retry)", vs.count())
		}
		if stored.Validity != "invalid" || stored.ValidatedAt.IsZero() {
			t.Errorf("checked entry = (validity %q, at %v), want invalid at a stamped moment", stored.Validity, stored.ValidatedAt)
		}
		if fresh, _, _ := s.Key(DecisionAlias); fresh.Validity != "invalid" {
			t.Errorf("stored validity = %q, want the refusal persisted invalid", fresh.Validity)
		}
	})

	t.Run("a 200 without a decision-capable answer persists invalid", func(t *testing.T) {
		cases := []struct {
			label string
			body  string
		}{
			{"an unknown choice", legacyVerdictAnswer("MAYBE", 1)},
			{"a body with neither wire face", `{"success":true,"errors":[],"messages":[]}`},
			{"prose instead of JSON", "the endpoint answered in prose"},
		}
		for _, tc := range cases {
			t.Run(tc.label, func(t *testing.T) {
				s := openTempStore(t, 0)
				p := NewPool(s)
				vs := newVerdictStub(t, http.StatusOK, tc.body)
				putDecisionKey(t, s, vs.srv.URL)

				stored, _, _ := s.Key(DecisionAlias)
				if err := p.QuotaCheck(&stored); err != nil {
					t.Fatalf("QuotaCheck(verdict, %s) = %v, want nil (the binary ruling)", tc.label, err)
				}
				if stored.Validity != "invalid" {
					t.Errorf("validity = %q, want invalid", stored.Validity)
				}
				if fresh, _, _ := s.Key(DecisionAlias); fresh.Validity != "invalid" {
					t.Errorf("stored validity = %q, want invalid", fresh.Validity)
				}
			})
		}
	})

	t.Run("a dead endpoint persists invalid", func(t *testing.T) {
		s := openTempStore(t, 0)
		p := NewPool(s)
		dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		dead.Close() // the port is closed; the url still names it
		putDecisionKey(t, s, dead.URL)

		stored, _, _ := s.Key(DecisionAlias)
		if err := p.QuotaCheck(&stored); err != nil {
			t.Fatalf("QuotaCheck(verdict, dead endpoint) = %v, want nil", err)
		}
		if stored.Validity != "invalid" {
			t.Errorf("validity = %q, want the unreachable endpoint persisting invalid", stored.Validity)
		}
	})

	t.Run("an entry with no model errors and persists nothing", func(t *testing.T) {
		s := openTempStore(t, 0)
		p := NewPool(s)
		vs := newVerdictStub(t, http.StatusOK, legacyVerdictAnswer("APPROVED", 1))
		k := putDecisionKey(t, s, vs.srv.URL)
		k.Models = nil // the malformed row: no decision model named

		if err := p.QuotaCheck(&k); err == nil || !strings.Contains(err.Error(), "no model") {
			t.Errorf("QuotaCheck(model-less verdict entry) = %v, want the loud no-model error", err)
		}
		if got := vs.count(); got != 0 {
			t.Errorf("the stub saw %d requests, want the malformed entry to dial nothing", got)
		}
		if fresh, _, _ := s.Key(DecisionAlias); fresh.Validity != "" {
			t.Errorf("stored validity = %q, want the failed check to persist no verdict", fresh.Validity)
		}
	})
}

// TestSetKeyValidity pins the verdict's persistence seam: the targeted
// two-column write (the verdict lands without reverting the row's other
// columns), the empty validity clearing the moment with it, and the loud
// refusal of anything but the three words.
func TestSetKeyValidity(t *testing.T) {
	s := openTempStore(t, 0)
	k := ManagedKey{
		Alias: DecisionAlias, Wire: WireDecision,
		URL: "http://127.0.0.1:11434/v1", Models: []string{"tev1:latest"},
		Tier: 1, Enabled: true, QuotaFormat: QuotaFormatVerdict,
	}
	mustPutKey(t, s, k)
	stamp := time.Now().Add(-time.Minute)

	if err := s.SetKeyValidity(DecisionAlias, "valid", stamp); err != nil {
		t.Fatalf("SetKeyValidity(valid): %v", err)
	}
	got, _, _ := s.Key(DecisionAlias)
	if got.Validity != "valid" || !got.ValidatedAt.Equal(stamp) {
		t.Errorf("stored verdict = (%q, %v), want (valid, %v)", got.Validity, got.ValidatedAt, stamp)
	}
	// The targeted write: the row's other columns ride untouched.
	if got.URL != k.URL || got.Key != k.Key || !got.Enabled || got.QuotaFormat != QuotaFormatVerdict {
		t.Errorf("stored row = %+v, want everything but the verdict columns untouched", got)
	}

	// Empty clears the moment with it (PutKey's derived coherence).
	if err := s.SetKeyValidity(DecisionAlias, "", time.Time{}); err != nil {
		t.Fatalf("SetKeyValidity(empty): %v", err)
	}
	if got, _, _ = s.Key(DecisionAlias); got.Validity != "" || !got.ValidatedAt.IsZero() {
		t.Errorf("stored verdict = (%q, %v), want both cleared", got.Validity, got.ValidatedAt)
	}

	if err := s.SetKeyValidity(DecisionAlias, "sort-of", stamp); err == nil {
		t.Error("SetKeyValidity(sort-of) = nil, want the loud word refusal")
	}
}

// TestVerdictCallStoreRoundTrip pins the verdict_calls table's faithfulness:
// every outcome stores and reads back whole, the not-dialed faces stay
// nullable (status 0 and a negative duration store NULL, never guessed
// zeros), rows read oldest-first, and the retention prune sweeps the table
// with the ledger's own horizon.
func TestVerdictCallStoreRoundTrip(t *testing.T) {
	t.Run("rows round-trip with their nullable faces", func(t *testing.T) {
		s := openTempStore(t, 0)
		if calls, err := s.VerdictCalls(); calls != nil || err != nil {
			t.Errorf("VerdictCalls(empty) = (%v, %v), want nil, nil", calls, err)
		}
		base := time.Unix(1800000000, 0)
		s.AppendVerdictCall(VerdictCall{At: base, Outcome: VerdictOutcomePromoted, Status: 200, DurationMS: 120})
		s.AppendVerdictCall(VerdictCall{At: base.Add(time.Second), Outcome: VerdictOutcomeFailOpen, Status: 502, DurationMS: 300})
		s.AppendVerdictCall(VerdictCall{At: base.Add(2 * time.Second), Outcome: VerdictOutcomeOff, DurationMS: -1}) // never dialed
		s.AppendVerdictCall(VerdictCall{At: base.Add(3 * time.Second), Outcome: VerdictOutcomeFailOpen, Status: 0, DurationMS: 5})

		calls, err := s.VerdictCalls()
		if err != nil || len(calls) != 4 {
			t.Fatalf("VerdictCalls() = (%v, %v), want the four rows", calls, err)
		}
		// Oldest first, every field faithful.
		want := []VerdictCall{
			{At: base, Outcome: VerdictOutcomePromoted, Status: 200, DurationMS: 120},
			{At: base.Add(time.Second), Outcome: VerdictOutcomeFailOpen, Status: 502, DurationMS: 300},
			{At: base.Add(2 * time.Second), Outcome: VerdictOutcomeOff, Status: 0, DurationMS: -1},
			{At: base.Add(3 * time.Second), Outcome: VerdictOutcomeFailOpen, Status: 0, DurationMS: 5},
		}
		for i, w := range want {
			got := calls[i]
			if !got.At.Equal(w.At) || got.Outcome != w.Outcome || got.Status != w.Status || got.DurationMS != w.DurationMS {
				t.Errorf("row %d = %+v, want %+v", i, got, w)
			}
		}
	})

	t.Run("a sub-millisecond call stores its zero duration as dialed", func(t *testing.T) {
		s := openTempStore(t, 0)
		s.AppendVerdictCall(VerdictCall{At: time.Now(), Outcome: VerdictOutcomePromoted, Status: 200, DurationMS: 0})
		got, _ := s.VerdictCalls()
		if len(got) != 1 || got[0].DurationMS != 0 {
			t.Errorf("row = %+v, want the 0ms duration stored as a dialed zero, never the not-dialed face", got)
		}
	})

	t.Run("the boot prune takes the aged reports", func(t *testing.T) {
		path := t.TempDir() + "/metrics.db"
		seed := openStoreAt(t, path, 0) // no retention: both rows persist
		now := time.Now()
		seed.AppendVerdictCall(VerdictCall{At: now.Add(-3 * time.Hour), Outcome: VerdictOutcomeOff})
		seed.AppendVerdictCall(VerdictCall{At: now, Outcome: VerdictOutcomePromoted, Status: 200, DurationMS: 10})
		seed.Close()

		s := openStoreAt(t, path, time.Hour)
		calls, err := s.VerdictCalls()
		if err != nil || len(calls) != 1 || calls[0].Outcome != VerdictOutcomePromoted {
			t.Errorf("VerdictCalls(after boot prune) = (%v, %v), want only the fresh report", calls, err)
		}
	})

	t.Run("the hourly ride-along prunes the reports too", func(t *testing.T) {
		s := openTempStore(t, time.Hour) // the boot prune stores this hour's bucket
		// The aged report lands mid-hour: the append's prune pass is
		// throttled to one per hour, so it survives.
		s.AppendVerdictCall(VerdictCall{At: time.Now().Add(-3 * time.Hour), Outcome: VerdictOutcomeOff})
		if calls, _ := s.VerdictCalls(); len(calls) != 1 {
			t.Fatalf("VerdictCalls = %v, want the aged report to survive the throttled hour", calls)
		}
		s.lastPrune.Store(0) // force the next hour's first append
		s.AppendVerdictCall(VerdictCall{At: time.Now(), Outcome: VerdictOutcomeOff})
		if calls, _ := s.VerdictCalls(); len(calls) != 1 || !calls[0].At.After(time.Now().Add(-time.Minute)) {
			t.Errorf("VerdictCalls = %v, want only the triggering report (the aged one pruned)", calls)
		}
	})
}

// TestLedgerVerdictCalls pins the ledger's verdict-call faces over both
// modes: memory mode appends the slice (a fresh copy out), sqlite mode
// routes through the store's table — the daemon reads the same rows back
// after a restart through a fresh ledger.
func TestLedgerVerdictCalls(t *testing.T) {
	t.Run("memory mode appends and copies", func(t *testing.T) {
		l := &Ledger{}
		if got := l.VerdictCalls(); len(got) != 0 {
			t.Errorf("VerdictCalls(empty) = %v, want the empty face", got)
		}
		l.AppendVerdictCall(VerdictCall{Outcome: VerdictOutcomePromoted, Status: 200, DurationMS: 42})
		l.AppendVerdictCall(VerdictCall{Outcome: VerdictOutcomeOff})
		got := l.VerdictCalls()
		if len(got) != 2 || got[0].Outcome != VerdictOutcomePromoted || got[1].Outcome != VerdictOutcomeOff {
			t.Fatalf("VerdictCalls() = %v, want both reports oldest-first", got)
		}
		// The result is a fresh slice: mutating it cannot corrupt the ledger.
		got[0].Outcome = "mutated"
		if again := l.VerdictCalls(); again[0].Outcome != VerdictOutcomePromoted {
			t.Errorf("VerdictCalls() after caller mutation = %v, want the ledger untouched", again)
		}
	})

	t.Run("sqlite mode routes through the store", func(t *testing.T) {
		s := openTempStore(t, 0)
		l := NewLedger(s)
		l.AppendVerdictCall(VerdictCall{Outcome: VerdictOutcomeFailOpen, Status: 0, DurationMS: 88})
		if got := l.VerdictCalls(); len(got) != 1 || got[0].Outcome != VerdictOutcomeFailOpen || got[0].DurationMS != 88 {
			t.Errorf("VerdictCalls() = %v, want the store-backed row", got)
		}
		// The restart face: a fresh ledger over the same store reads it.
		if got := NewLedger(s).VerdictCalls(); len(got) != 1 || got[0].DurationMS != 88 {
			t.Errorf("fresh ledger's VerdictCalls() = %v, want the persisted row", got)
		}
	})
}

// postReport POSTs one verdict-usage report payload to the relay's report
// endpoint and returns the status with the body.
func postReport(t *testing.T, root, payload string) (int, string) {
	t.Helper()
	resp, err := http.Post(root+PathVerdictReport, "application/json", strings.NewReader(payload))
	if err != nil {
		t.Fatalf("POST %s: %v", PathVerdictReport, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp.StatusCode, string(b)
}

// TestServeVerdictReport pins the relay's verdict-usage report endpoint
// (design decision 5): one nullable payload per repair consult lands in the
// ledger — the outcome named and validated, the status and duration riding
// only when a classify call was dialed (absent or negative fields store as
// the row's not-dialed faces) — and a malformed report is refused without
// recording.
func TestServeVerdictReport(t *testing.T) {
	t.Run("a dialed report lands with its call facts", func(t *testing.T) {
		_, _, _, ledger, root := startPooledRelay(t, openTempStore(t, 0))
		if code, _ := postReport(t, root, `{"outcome":"promoted","status":200,"duration_ms":42}`); code != http.StatusOK {
			t.Fatalf("report status = %d, want 200", code)
		}
		calls := ledger.VerdictCalls()
		if len(calls) != 1 {
			t.Fatalf("ledger holds %d reports, want the one", len(calls))
		}
		if calls[0].Outcome != VerdictOutcomePromoted || calls[0].Status != 200 || calls[0].DurationMS != 42 {
			t.Errorf("report = %+v, want promoted/200/42", calls[0])
		}
	})

	t.Run("an undialed report stores the not-dialed faces", func(t *testing.T) {
		_, _, _, ledger, root := startPooledRelay(t, openTempStore(t, 0))
		if code, _ := postReport(t, root, `{"outcome":"off"}`); code != http.StatusOK {
			t.Fatalf("report status = %d, want 200", code)
		}
		calls := ledger.VerdictCalls()
		if len(calls) != 1 || calls[0].Status != 0 || calls[0].DurationMS != -1 {
			t.Errorf("report = %+v, want the off outcome stored as not dialed (status 0, duration -1)", calls)
		}
		// A negative duration is garbage the same way: no fabricated dialed
		// face — the row stays not-dialed.
		if code, _ := postReport(t, root, `{"outcome":"fail-open","duration_ms":-5}`); code != http.StatusOK {
			t.Fatalf("report status = %d, want 200", code)
		}
		calls = ledger.VerdictCalls()
		if len(calls) != 2 || calls[1].DurationMS != -1 {
			t.Errorf("second report = %+v, want the negative duration folded to the not-dialed face", calls)
		}
	})

	t.Run("a bogus outcome is refused without recording", func(t *testing.T) {
		_, _, _, ledger, root := startPooledRelay(t, openTempStore(t, 0))
		code, body := postReport(t, root, `{"outcome":"recycled"}`)
		if code != http.StatusBadRequest || !strings.Contains(body, "promoted, fail-open, or off") {
			t.Errorf("report = (%d, %q), want the 400 naming the outcome enum", code, body)
		}
		if got := ledger.VerdictCalls(); len(got) != 0 {
			t.Errorf("ledger holds %v, want the refused report recorded as nothing", got)
		}
	})

	t.Run("malformed JSON is refused without recording", func(t *testing.T) {
		_, _, _, ledger, root := startPooledRelay(t, openTempStore(t, 0))
		code, _ := postReport(t, root, `{"outcome":`)
		if code != http.StatusBadRequest {
			t.Errorf("report status = %d, want 400", code)
		}
		if got := ledger.VerdictCalls(); len(got) != 0 {
			t.Errorf("ledger holds %v, want the malformed report recorded as nothing", got)
		}
	})

	t.Run("sqlite mode lands the report in the store's table", func(t *testing.T) {
		s := openTempStore(t, 0)
		r, err := Start(0, NewLedger(s), NewRegistry(time.Minute))
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { r.Close() })
		root := "http://" + r.listener.Addr().String()
		if code, _ := postReport(t, root, `{"outcome":"fail-open","status":503,"duration_ms":7}`); code != http.StatusOK {
			t.Fatalf("report status = %d, want 200", code)
		}
		calls, err := s.VerdictCalls()
		if err != nil || len(calls) != 1 || calls[0].Outcome != VerdictOutcomeFailOpen || calls[0].Status != 503 || calls[0].DurationMS != 7 {
			t.Errorf("store's verdict calls = (%v, %v), want the reported row", calls, err)
		}
	})
}
