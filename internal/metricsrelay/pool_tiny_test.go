package metricsrelay

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

// The tiny dimension's pool pins (R1–R6): the acquire filter — a tiny
// round's candidates are its role's tiny-capable entries alone, mode-tiny
// by their role, mode-both by the class→role mapping, never a full-size
// key — the fail-fast refusals (absence, model miss, saturation), the
// assignment hint's redirect through the tiny scan, and the relay's
// tiny-run marker riding the managed path end to end.

// TestPoolAcquireTinySelection pins the filtered acquire. The enrollment
// every scenario starts from: the three tiny seats, one both-face entry
// per class, one full-size entry per class — the only variable is which
// face a round asks for. All entries are healthy tier-2 with no model
// constraint.
func TestPoolAcquireTinySelection(t *testing.T) {
	newScenario := func(t *testing.T) (*Store, *Pool) {
		t.Helper()
		s := openTempStore(t, 0)
		enroll := func(alias string, mutate func(*ManagedKey)) {
			t.Helper()
			k := poolKey(alias, WireOpenAI, "http://127.0.0.1:9001")
			if mutate != nil {
				mutate(&k)
			}
			mustPutKey(t, s, k)
		}
		enroll("t-planner", func(k *ManagedKey) { k.TinyMode, k.TinyRole = TinyModeTiny, TinyRolePlanner })
		enroll("t-dev", func(k *ManagedKey) { k.TinyMode, k.TinyRole = TinyModeTiny, TinyRoleDev })
		enroll("t-review", func(k *ManagedKey) { k.TinyMode, k.TinyRole = TinyModeTiny, TinyRoleReview })
		// The both and full-size entries sit at tier 3 so every face's
		// winner below is decided by tier, never by the alias tie-break.
		enroll("b-dev", func(k *ManagedKey) { k.TinyMode = TinyModeBoth; k.Tier = 3 })
		enroll("b-rev", func(k *ManagedKey) { k.TinyMode = TinyModeBoth; k.RoleClass = ClassReviewer; k.Tier = 3 })
		enroll("f-dev", nil)
		enroll("f-rev", func(k *ManagedKey) { k.RoleClass = ClassReviewer })
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		return s, p
	}

	t.Run("a tiny round draws its role's mode-tiny entries", func(t *testing.T) {
		_, p := newScenario(t)
		for _, c := range []struct{ role, want string }{
			{"planner", "t-planner"},
			{"dev", "t-dev"},
			{"dev-review", "t-review"},
			{"final-review", "t-review"},
		} {
			got, release, ref := p.acquireFor("c", WireOpenAI, "", "", ClassDev, tinyForRole(c.role), 2)
			if ref != nil || got.Alias != c.want {
				t.Fatalf("tiny round (role %s) = (%v, %v), want the tiny %s entry serving by its role", c.role, got, ref, c.want)
			}
			release()
		}
	})

	t.Run("a mode-tiny entry's role is its whole routing face", func(t *testing.T) {
		s, p := newScenario(t)
		// The class never scopes a mode-tiny entry: even parked on the
		// reviewer class, the tiny dev entry answers the tiny dev round.
		stored, found, err := s.Key("t-dev")
		if err != nil || !found {
			t.Fatalf("Key(t-dev): (%v, %v)", found, err)
		}
		stored.RoleClass = ClassReviewer
		mustPutKey(t, s, stored)
		got, release, ref := p.acquireFor("c", WireOpenAI, "", "", ClassDev, TinyRoleDev, 2)
		if ref != nil || got.Alias != "t-dev" {
			t.Fatalf("tiny dev round over a reviewer-class tiny dev entry = (%v, %v), want the entry serving by its role alone", got, ref)
		}
		release()
	})

	t.Run("a both entry serves tiny dev and review rounds by its class", func(t *testing.T) {
		s, p := newScenario(t)
		// The tiny seats stand down: the both entries answer alone.
		for _, alias := range []string{"t-planner", "t-dev", "t-review"} {
			if err := s.DeleteKey(alias); err != nil {
				t.Fatal(err)
			}
		}
		got, release, ref := p.acquireFor("c", WireOpenAI, "", "", ClassDev, TinyRoleDev, 2)
		if ref != nil || got.Alias != "b-dev" {
			t.Fatalf("tiny dev round over the both entries = (%v, %v), want the dev-class both entry", got, ref)
		}
		release()
		got, release, ref = p.acquireFor("c", WireOpenAI, "", "", ClassReviewer, TinyRoleReview, 2)
		if ref != nil || got.Alias != "b-rev" {
			t.Fatalf("tiny review round over the both entries = (%v, %v), want the reviewer-class both entry", got, ref)
		}
		release()
		// The role drives the both face, not the round's class: a
		// gate-closed final-review round rides the dev class and asks the
		// review role — the reviewer-face both entry answers.
		got, release, ref = p.acquireFor("c", WireOpenAI, "", "", ClassDev, TinyRoleReview, 2)
		if ref != nil || got.Alias != "b-rev" {
			t.Fatalf("closed-gate tiny final-review round = (%v, %v), want the reviewer-face both entry", got, ref)
		}
		release()
	})

	t.Run("a tiny planner round never drafts a both entry or a mismatched seat", func(t *testing.T) {
		s, p := newScenario(t)
		// The planner seat stands down: the dev and review seats plus both
		// dev/reviewer entries stand ready — none of them is planner
		// capacity (R1: a both entry carries no planner face), and the
		// round fail-fasts instead of drafting any.
		if err := s.DeleteKey("t-planner"); err != nil {
			t.Fatal(err)
		}
		_, _, ref := p.acquireFor("c", WireOpenAI, "", "", ClassDev, TinyRolePlanner, 2)
		if ref == nil || ref.code != poolCodeDry || !strings.Contains(ref.message, "no enabled tiny-capable managed key serves the tiny planner role") {
			t.Errorf("tiny planner round over mismatched seats = %v, want the fail-fast refusal naming the planner role", ref)
		}
		for _, alias := range []string{"t-dev", "b-dev"} {
			if stored, _, _ := s.Key(alias); !stored.LastUsed.IsZero() {
				t.Errorf("%s was drafted into the refused planner round (last_used %v)", alias, stored.LastUsed)
			}
		}
	})

	t.Run("a tiny round never drafts a full-size key", func(t *testing.T) {
		s, p := newScenario(t)
		// Only the full-size entries serve the dev role standing: the
		// round refuses rather than spend their quota.
		for _, alias := range []string{"t-dev", "b-dev"} {
			if err := s.DeleteKey(alias); err != nil {
				t.Fatal(err)
			}
		}
		_, _, ref := p.acquireFor("c", WireOpenAI, "", "", ClassDev, TinyRoleDev, 2)
		if ref == nil || ref.code != poolCodeDry || !strings.Contains(ref.message, "no enabled tiny-capable managed key serves the tiny dev role") {
			t.Errorf("tiny dev round over full-size entries only = %v, want the fail-fast refusal", ref)
		}
		if stored, _, _ := s.Key("f-dev"); !stored.LastUsed.IsZero() {
			t.Errorf("the full-size entry was drafted into the refused tiny round (last_used %v)", stored.LastUsed)
		}
	})

	t.Run("a dry tiny entry fail-fasts, never drafting the ready full-size keys", func(t *testing.T) {
		s, p := newScenario(t)
		stored, found, err := s.Key("t-dev")
		if err != nil || !found {
			t.Fatalf("Key(t-dev): (%v, %v)", found, err)
		}
		stored.DryKind = DryTransient
		stored.DryUntil = testBase.Add(time.Hour)
		stored.DrySince = testBase
		mustPutKey(t, s, stored)
		if err := s.DeleteKey("b-dev"); err != nil {
			t.Fatal(err)
		}
		_, _, ref := p.acquireFor("c", WireOpenAI, "", "", ClassDev, TinyRoleDev, 2)
		if ref == nil || ref.code != poolCodeDry || !strings.Contains(ref.message, "no enabled tiny-capable managed key serves the tiny dev role") {
			t.Errorf("tiny dev round over a dry tiny entry = %v, want the fail-fast, never the ready full-size keys", ref)
		}
		if stored, _, _ := s.Key("f-dev"); !stored.LastUsed.IsZero() {
			t.Errorf("the ready full-size entry was drafted into the refused tiny round (last_used %v)", stored.LastUsed)
		}
	})

	t.Run("a full-size round never draws a tiny-only entry", func(t *testing.T) {
		s, p := newScenario(t)
		// f-dev is tier 2, b-dev tier 3: the full-size entry leads its
		// class ladder.
		got, release, ref := p.acquire("c", WireOpenAI, "", "", ClassDev, 2)
		if ref != nil || got.Alias != "f-dev" {
			t.Fatalf("full-size dev round = (%v, %v), want the full-size dev entry (the tiny entries are not its capacity)", got, ref)
		}
		release()
		// With the full-size and both faces gone, the dev class refuses —
		// it never drafts the tiny-only dev entry.
		for _, alias := range []string{"f-dev", "b-dev"} {
			if err := s.DeleteKey(alias); err != nil {
				t.Fatal(err)
			}
		}
		_, _, ref = p.acquire("c", WireOpenAI, "", "", ClassDev, 2)
		if ref == nil || ref.code != poolCodeDry || !strings.Contains(ref.message, "every dev-class managed key") {
			t.Errorf("full-size dev round over a tiny-only dev entry = %v, want the waiting face, never the tiny entry", ref)
		}
		if stored, _, _ := s.Key("t-dev"); !stored.LastUsed.IsZero() {
			t.Errorf("the tiny-only entry was drafted into a full-size round (last_used %v)", stored.LastUsed)
		}
	})

	t.Run("a both entry keeps its full-size class face", func(t *testing.T) {
		s, p := newScenario(t)
		// Tier 1 leads the ladder: the both entry answers the full-size
		// dev round before the full-size one (R1: both keeps the classes).
		stored, found, err := s.Key("b-dev")
		if err != nil || !found {
			t.Fatalf("Key(b-dev): (%v, %v)", found, err)
		}
		stored.Tier = 1
		mustPutKey(t, s, stored)
		got, release, ref := p.acquire("c", WireOpenAI, "", "", ClassDev, 2)
		if ref != nil || got.Alias != "b-dev" {
			t.Fatalf("full-size dev round over a tier-1 both entry = (%v, %v), want the both entry serving its class face", got, ref)
		}
		release()
	})

	t.Run("a tiny round honors the model constraint and its miss face", func(t *testing.T) {
		s, p := newScenario(t)
		// The both dev entry also serves the dev role: stood down so the
		// model-miss face reads off the tiny entry alone.
		if err := s.DeleteKey("b-dev"); err != nil {
			t.Fatal(err)
		}
		stored, found, err := s.Key("t-dev")
		if err != nil || !found {
			t.Fatalf("Key(t-dev): (%v, %v)", found, err)
		}
		stored.Models = []string{"m-a"}
		mustPutKey(t, s, stored)
		got, release, ref := p.acquireFor("c", WireOpenAI, "m-a", "", ClassDev, TinyRoleDev, 2)
		if ref != nil || got.Alias != "t-dev" {
			t.Fatalf("tiny dev round for m-a = (%v, %v), want the listing entry serving", got, ref)
		}
		release()
		_, _, ref = p.acquireFor("c", WireOpenAI, "m-b", "", ClassDev, TinyRoleDev, 2)
		if ref == nil || ref.code != poolCodeDry || !strings.Contains(ref.message, `lists model "m-b"`) {
			t.Errorf("tiny dev round for m-b = %v, want the model-miss refusal naming the model", ref)
		}
	})

	t.Run("the tiny candidates follow the ladder's tier order", func(t *testing.T) {
		s, p := newScenario(t)
		k2 := poolKey("t-dev-2", WireOpenAI, "http://127.0.0.1:9002")
		k2.TinyMode, k2.TinyRole, k2.Tier = TinyModeTiny, TinyRoleDev, 1
		mustPutKey(t, s, k2)
		got, release, ref := p.acquireFor("c", WireOpenAI, "", "", ClassDev, TinyRoleDev, 2)
		if ref != nil || got.Alias != "t-dev-2" {
			t.Fatalf("tiny dev round over two tiny entries = (%v, %v), want the tier-1 entry leading", got, ref)
		}
		release()
	})

	t.Run("the assignment hint leads only a tiny-capable alias", func(t *testing.T) {
		s, p := newScenario(t)
		if err := s.SetAssignment("w", WireOpenAI, ClassDev, "t-dev"); err != nil {
			t.Fatal(err)
		}
		got, release, ref := p.acquireFor("w", WireOpenAI, "", "", ClassDev, TinyRoleDev, 2)
		if ref != nil || got.Alias != "t-dev" {
			t.Fatalf("hinted tiny dev round = (%v, %v), want the hinted entry leading", got, ref)
		}
		release()
		// The hint points at a full-size entry: the hint-miss redirect
		// falls through to the tiny-filtered scan (R6) — the tiny dev
		// entry serves, the hinted one never does.
		if err := s.SetAssignment("w2", WireOpenAI, ClassDev, "f-dev"); err != nil {
			t.Fatal(err)
		}
		got, release, ref = p.acquireFor("w2", WireOpenAI, "", "", ClassDev, TinyRoleDev, 2)
		if ref != nil || got.Alias != "t-dev" {
			t.Fatalf("tiny dev round hinted at a full-size entry = (%v, %v), want the tiny scan serving", got, ref)
		}
		release()
		if stored, _, _ := s.Key("f-dev"); !stored.LastUsed.IsZero() {
			t.Errorf("the hinted full-size entry was drafted into a tiny round (last_used %v)", stored.LastUsed)
		}
	})

	t.Run("a tiny round whose every candidate is at its cap answers the saturated face", func(t *testing.T) {
		s, p := newScenario(t)
		// The both dev entry also serves the dev role: stood down so the
		// tiny dev entry is the role's only candidate.
		if err := s.DeleteKey("b-dev"); err != nil {
			t.Fatal(err)
		}
		stored, found, err := s.Key("t-dev")
		if err != nil || !found {
			t.Fatalf("Key(t-dev): (%v, %v)", found, err)
		}
		stored.MaxRuns = 1
		mustPutKey(t, s, stored)
		if !p.admit("occupant", "t-dev", 2, EffectiveMaxRuns(stored), testBase.Add(throttleHoldWait)) {
			t.Fatal("the occupant failed to admit on a free gate")
		}
		spendHoldBudget(p)
		_, _, ref := p.acquireFor("c", WireOpenAI, "", "", ClassDev, TinyRoleDev, 2)
		if ref == nil || ref.code != poolCodeDry || !ref.saturated || !strings.Contains(ref.message, "is at its concurrency cap") {
			t.Errorf("saturated tiny round = %+v, want the saturated pool_dry face", ref)
		}
		p.releaseEntry("t-dev")
	})
}

// TestManagedProxyTinyRun pins the tiny dimension through the relay's
// managed path (R2/R4/R6): a worker whose registration arms the tiny
// marker has its rounds acquire from the pool's tiny-capable entries under
// their tiny role — the full-size entries stand untouched — a legacy
// (marker-less) worker's rounds never draw a tiny entry, and a tiny round
// with nothing tiny-capable gets the loud pool_dry refusal (the stopped
// FIFO's all-dry stop), never a drafted full-size key.
func TestManagedProxyTinyRun(t *testing.T) {
	rec := &recorder{}
	up := scriptedUpstream(rec, http.StatusOK, "", managedReply())
	defer up.Close()

	s := openTempStore(t, 0)
	tinyDev := poolKey("t-dev", WireOpenAI, up.URL)
	tinyDev.TinyMode, tinyDev.TinyRole = TinyModeTiny, TinyRoleDev
	mustPutKey(t, s, tinyDev)
	fullDev := poolKey("f-dev", WireOpenAI, up.URL)
	mustPutKey(t, s, fullDev)

	_, p, registry, ledger, root := startPooledRelay(t, s)
	register := func(t *testing.T, worker string, tiny bool) {
		t.Helper()
		body, err := json.Marshal(registerRequest{
			Worker:    worker,
			Queue:     "q7",
			Upstreams: map[string]string{WireOpenAI: up.URL + "/v1"},
			Managed:   map[string]string{WireOpenAI: ModePool},
			Tiny:      tiny,
			Token:     testToken,
		})
		if err != nil {
			t.Fatal(err)
		}
		if status, b := doReq(t, http.MethodPost, root+"/register", http.Header{}, []byte(body)); status != http.StatusNoContent {
			t.Fatalf("register %s = (%d) %s, want 204", worker, status, b)
		}
	}
	register(t, "w-tiny", true)
	register(t, "w-full", false)
	if !registry.TinyRun("w-tiny") {
		t.Fatal("the tiny-armed worker's registration reads back marker-less")
	}
	if registry.TinyRun("w-full") {
		t.Fatal("a legacy registration reads tiny-armed")
	}

	round := func(t *testing.T, worker string) {
		t.Helper()
		h := http.Header{}
		h.Set("Authorization", "Bearer task-w1-role-dev-round-1-rk-"+testToken)
		stagedURL := staged(root, worker, WireOpenAI, up.URL+"/v1")
		if status, b := postRelay(t, stagedURL+"/chat/completions", h, []byte(`{"model":"m"}`)); status != http.StatusOK {
			t.Fatalf("%s round = (%d) %s, want the forward through", worker, status, b)
		}
	}

	round(t, "w-tiny")
	entries, total, _ := ledger.Query("", 1, 10)
	if total != 1 || len(entries) != 1 || entries[0].Alias != "t-dev" {
		t.Fatalf("the tiny run's ledger = (%d, %+v), want the tiny dev entry serving", total, entries)
	}
	if got := rec.all()[0].Header.Get("Authorization"); got != "Bearer sk-pool-t-dev" {
		t.Errorf("forwarded credential = %q, want the tiny entry's key", got)
	}
	if stored, _, _ := s.Key("f-dev"); !stored.LastUsed.IsZero() {
		t.Errorf("the full-size entry was touched by the tiny run (last_used %v)", stored.LastUsed)
	}

	round(t, "w-full")
	entries, total, _ = ledger.Query("", 1, 10)
	if total != 2 || len(entries) != 2 || entries[0].Alias != "f-dev" {
		t.Fatalf("the legacy run's ledger = (%d, %+v), want the full-size dev entry serving", total, entries)
	}
	forwards := rec.all()
	if len(forwards) != 2 {
		t.Fatalf("the upstream saw %d forwards, want one per round", len(forwards))
	}
	if got := forwards[1].Header.Get("Authorization"); got != "Bearer sk-pool-f-dev" {
		t.Errorf("the legacy round's credential = %q, want the full-size entry's key (never a tiny one)", got)
	}

	// The tiny entry stands down: the tiny run's next round fail-fasts on
	// the pool_dry face naming its role, the refusal feeds the stopped
	// FIFO (R4's standard pool refusal face), and the full-size entry is
	// never drafted.
	if err := s.DeleteKey("t-dev"); err != nil {
		t.Fatal(err)
	}
	h := http.Header{}
	h.Set("Authorization", "Bearer task-w1-role-dev-round-2-rk-"+testToken)
	stagedURL := staged(root, "w-tiny", WireOpenAI, up.URL+"/v1")
	status, body := postRelay(t, stagedURL+"/chat/completions", h, []byte(`{"model":"m"}`))
	if status != http.StatusTooManyRequests || !strings.Contains(string(body), "no enabled tiny-capable managed key serves the tiny dev role") {
		t.Fatalf("the refused tiny round = (%d) %s, want the pool_dry refusal naming the role", status, body)
	}
	stops := p.Stops()
	if len(stops) != 1 || stops[0].Reason != StopReasonAllDry || stops[0].Worker != "w-tiny" {
		t.Errorf("the pool's stops = %+v, want the tiny round's all-dry stop", stops)
	}
	if len(rec.all()) != 2 {
		t.Errorf("the upstream saw %d forwards, want the refusal to dial nothing", len(rec.all()))
	}
}
