package metricsrelay

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

// The staging-discovery surface's pins (Q1, 2026-12-22): GET
// /pool/entry-info authed by the worker's registration token answers the
// wire's serving model — the first eligible entry carrying a models list,
// that list's first model. Entries that commit to nothing (empty models)
// and entries that cannot serve right now (dry, disabled, expired) pass;
// nothing listing a model answers the empty string, which stages nothing
// and leaves the round's provider staging refusal as the loud face.

// TestEntryInfoSurface pins the relay half of the surface end to end over
// a real pooled relay.
func TestEntryInfoSurface(t *testing.T) {
	newFixture := func(t *testing.T) (*Store, string) {
		t.Helper()
		s := openTempStore(t, 0)
		_, _, _, _, root := startPooledRelay(t, s)
		registerManagedWorker(t, root, "w-info", WireOpenAI, "http://127.0.0.1:9201", ModePool, 0)
		return s, root
	}
	get := func(t *testing.T, root, worker, wire, token string) (int, string) {
		t.Helper()
		h := http.Header{}
		if token != "" {
			h.Set(EntryInfoTokenHeader, token)
		}
		return doReq(t, http.MethodGet, root+entryInfoPath+"?worker="+worker+"&wire="+wire, h, nil)
	}

	t.Run("the serving entry's first model answers", func(t *testing.T) {
		s, root := newFixture(t)
		first := poolKey("k-first", WireOpenAI, "http://127.0.0.1:9202")
		first.Models = []string{"m-one", "m-two"}
		mustPutKey(t, s, first)
		second := poolKey("k-second", WireOpenAI, "http://127.0.0.1:9203")
		second.Models = []string{"m-zero"}
		mustPutKey(t, s, second)

		status, body := get(t, root, "w-info", WireOpenAI, testToken)
		if status != http.StatusOK || !strings.Contains(body, `"model":"m-one"`) {
			t.Errorf("entry-info = (%d) %s, want the first entry's first model", status, body)
		}
	})

	t.Run("entries that cannot serve right now pass", func(t *testing.T) {
		s, root := newFixture(t)
		dry := poolKey("a-dry", WireOpenAI, "http://127.0.0.1:9202")
		dry.Models = []string{"m-dry"}
		dry.DryKind = DryTransient
		dry.DryUntil = testBase.Add(time.Hour)
		mustPutKey(t, s, dry)
		off := poolKey("b-off", WireOpenAI, "http://127.0.0.1:9203")
		off.Models = []string{"m-off"}
		off.Enabled = false
		mustPutKey(t, s, off)
		exp := poolKey("c-exp", WireOpenAI, "http://127.0.0.1:9204")
		exp.Models = []string{"m-exp"}
		past := time.Now().Add(-time.Hour) // the surface reads the real clock
		exp.ExpiresAt = &past
		mustPutKey(t, s, exp)
		live := poolKey("z-live", WireOpenAI, "http://127.0.0.1:9205")
		live.Models = []string{"m-live"}
		mustPutKey(t, s, live)

		status, body := get(t, root, "w-info", WireOpenAI, testToken)
		if status != http.StatusOK || !strings.Contains(body, `"model":"m-live"`) {
			t.Errorf("entry-info = (%d) %s, want the one eligible entry's model", status, body)
		}
	})

	t.Run("entries that commit to nothing pass", func(t *testing.T) {
		s, root := newFixture(t)
		mustPutKey(t, s, poolKey("a-open", WireOpenAI, "http://127.0.0.1:9202"))
		pinned := poolKey("z-pinned", WireOpenAI, "http://127.0.0.1:9203")
		pinned.Models = []string{"m-pin"}
		mustPutKey(t, s, pinned)

		status, body := get(t, root, "w-info", WireOpenAI, testToken)
		if status != http.StatusOK || !strings.Contains(body, `"model":"m-pin"`) {
			t.Errorf("entry-info = (%d) %s, want the empty-models entry passed for the pinned one", status, body)
		}

		// Nothing lists a model: the empty answer — the round stages no
		// model and its provider staging answers loud.
		if err := s.DeleteKey("z-pinned"); err != nil {
			t.Fatalf("DeleteKey: %v", err)
		}
		status, body = get(t, root, "w-info", WireOpenAI, testToken)
		if status != http.StatusOK || !strings.Contains(body, `"model":""`) {
			t.Errorf("entry-info = (%d) %s, want the empty model answer", status, body)
		}
	})

	t.Run("a reviewer ask with nothing of its class falls to the dev entries", func(t *testing.T) {
		s, root := newFixture(t)
		// Only the dev class lists a model, and its one entry cannot
		// serve right now: the reviewer scan pins nothing — the
		// cannot-serve shape behind acquire's widened trigger — so the
		// dev class's scan answers, and it answers with the listing
		// model even though its entry is ineligible (the class owns the
		// model; acquire's D18 waiting face takes the round from here).
		dry := poolKey("k-dev-dry", WireOpenAI, "http://127.0.0.1:9202")
		dry.Models = []string{"m-dev-dry"}
		dry.DryKind = DryTransient
		dry.DryUntil = testBase.Add(time.Hour)
		mustPutKey(t, s, dry)

		h := http.Header{}
		h.Set(EntryInfoTokenHeader, testToken)
		status, body := doReq(t, http.MethodGet, root+entryInfoPath+"?worker=w-info&wire="+WireOpenAI+"&class="+ClassReviewer, h, nil)
		if status != http.StatusOK || !strings.Contains(body, `"model":"m-dev-dry"`) {
			t.Errorf("entry-info with a reviewer ask = (%d) %s, want the dev class's listing model", status, body)
		}
	})

	t.Run("the token gates the answer", func(t *testing.T) {
		_, root := newFixture(t)
		if status, _ := get(t, root, "w-info", WireOpenAI, "wrong-token"); status != http.StatusUnauthorized {
			t.Errorf("wrong token = %d, want 401", status)
		}
		if status, _ := get(t, root, "w-info", WireOpenAI, ""); status != http.StatusUnauthorized {
			t.Errorf("no token = %d, want 401", status)
		}
		if status, _ := get(t, root, "w-ghost", WireOpenAI, testToken); status != http.StatusUnauthorized {
			t.Errorf("unknown worker = %d, want 401 (nothing to check the token against)", status)
		}
	})

	t.Run("malformed asks are refused loud", func(t *testing.T) {
		_, root := newFixture(t)
		if status, b := doReq(t, http.MethodGet, root+entryInfoPath+"?worker=w-info", http.Header{}, nil); status != http.StatusBadRequest {
			t.Errorf("missing wire = (%d) %s, want 400", status, b)
		}
		if status, b := doReq(t, http.MethodGet, root+entryInfoPath+"?wire="+WireOpenAI, http.Header{}, nil); status != http.StatusBadRequest {
			t.Errorf("missing worker = (%d) %s, want 400", status, b)
		}
		if status, b := get(t, root, "w-info", "websocket", testToken); status != http.StatusBadRequest {
			t.Errorf("unknown wire = (%d) %s, want 400", status, b)
		}
	})

	t.Run("no pool wired answers unavailable", func(t *testing.T) {
		_, root := startRelay(t, &Ledger{}, NewRegistry(time.Minute))
		status, _ := get(t, root, "w-info", WireOpenAI, testToken)
		if status != http.StatusServiceUnavailable {
			t.Errorf("entry-info without a pool = %d, want 503", status)
		}
	})
}

// TestFetchEntryModel pins the worker staging's client half through the
// real relay: the happy path pins the dev class's ask and returns the
// serving model, and the failure faces (a refused token, a bad root)
// surface as errors — best-effort by contract, the caller logs and
// stages nothing.
func TestFetchEntryModel(t *testing.T) {
	s := openTempStore(t, 0)
	_, _, _, _, root := startPooledRelay(t, s)
	registerManagedWorker(t, root, "w-info", WireOpenAI, "http://127.0.0.1:9201", ModePool, 0)
	first := poolKey("k-first", WireOpenAI, "http://127.0.0.1:9202")
	first.Models = []string{"m-one", "m-two"}
	mustPutKey(t, s, first)

	model, err := FetchEntryModel(context.Background(), root, "w-info", testToken, WireOpenAI, ClassDev)
	if err != nil || model != "m-one" {
		t.Errorf("FetchEntryModel = (%q, %v), want the serving entry's first model", model, err)
	}
	if _, err := FetchEntryModel(context.Background(), root, "w-info", "wrong-token", WireOpenAI, ClassDev); err == nil {
		t.Error("FetchEntryModel with a wrong token = nil error, want the 401 surfaced")
	}
	if _, err := FetchEntryModel(context.Background(), "not-a-url", "w-info", testToken, WireOpenAI, ClassDev); err == nil {
		t.Error("FetchEntryModel with a bad root = nil error, want it refused")
	}
}
