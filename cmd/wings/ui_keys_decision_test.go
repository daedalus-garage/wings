package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daedalus-garage/wings/internal/config"
	"github.com/daedalus-garage/wings/internal/metricsrelay"
)

// The Decision API section's dash faces (D5-D12): the entry form's create
// and edit faces with the write-only key, the save through POST /keys on
// the kind field, the D7 precedence (managed entry over the config's
// verdict_repair section), the D9 lock gating, the D12 pool-operability
// refusals, and the D10 Probe button's route.

// decisionForm is the Decision API form's field set — what a create and an
// edit post carry; the kind field routes it to the decision save (D11).
func decisionForm(rawURL, model, key string) url.Values {
	return url.Values{"kind": {"decision"}, "url": {rawURL}, "model": {model}, "key": {key}}
}

// putDecision stores the Decision API entry directly — the seed every
// edit/precedence face starts from.
func putDecision(t *testing.T, store *metricsrelay.Store, rawURL, model, key string) {
	t.Helper()
	k := metricsrelay.ManagedKey{
		Alias: metricsrelay.DecisionAlias, Wire: metricsrelay.WireDecision,
		URL: rawURL, Models: []string{model}, Key: key, Tier: 1, Enabled: true,
	}
	if err := store.PutKey(k); err != nil {
		t.Fatalf("PutKey(decision): %v", err)
	}
}

// newDecisionAuthHarness is the auth harness seeding the Decision API entry
// before the seal: both boot faces hold a stored row — empty boots locked
// (the read-only face), authPassphrase boots unlocked.
func newDecisionAuthHarness(t *testing.T, bootPassword string) *keysHarness {
	t.Helper()
	dir := useDaemonDir(t)
	path := filepath.Join(dir, "metrics.db")
	seed, err := metricsrelay.OpenStore(path, 0)
	if err != nil {
		t.Fatalf("open the seeding store: %v", err)
	}
	putDecision(t, seed, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-decision-material")
	if err := seed.SetPassword(authPassphrase, false); err != nil {
		t.Fatalf("SetPassword: %v", err)
	}
	if err := seed.Close(); err != nil {
		t.Fatalf("close the seeding store: %v", err)
	}
	store, err := metricsrelay.OpenStore(path, 0, bootPassword)
	if err != nil {
		t.Fatalf("open the harness store (boot password %q): %v", bootPassword, err)
	}
	t.Cleanup(func() { store.Close() })
	h := &keysHarness{
		store:  store,
		pool:   metricsrelay.NewPool(store),
		reg:    metricsrelay.NewRegistry(time.Minute),
		led:    &metricsrelay.Ledger{},
		dbPath: path,
	}
	h.s = newUIServer(config.Config{}, h.led, nil, nil)
	h.s.pool, h.s.registry, h.s.mstore = h.pool, h.reg, store
	h.srv = httptest.NewServer(h.s.routes())
	t.Cleanup(h.srv.Close)
	return h
}

func TestKeysDecisionFormFaces(t *testing.T) {
	t.Run("an unlocked wired store renders the create form", func(t *testing.T) {
		h := newKeysHarness(t)
		page := h.get(t, "/keys")
		if !strings.Contains(page, "Decision API") {
			t.Fatalf("the keys page carries no Decision API section:\n%s", page)
		}
		for _, want := range []string{
			"Configure the Decision API",
			`hx-post="/keys"`,
			`name="kind" value="decision"`,
			`id="df-url"`,
			`id="df-model"`,
			`id="df-key"`,
			// The probe button (D10) rides the dedicated probe route.
			`hx-post="/keys/decision/probe"`,
		} {
			if !strings.Contains(page, want) {
				t.Errorf("the create form lost %q:\n%s", want, page)
			}
		}
		if strings.Contains(page, "Edit the Decision API entry") {
			t.Errorf("the entry-less store rendered the edit face:\n%s", page)
		}
		// The not-configured face names the form, not the config, when the
		// store is editable.
		if !strings.Contains(page, "Save the entry below") {
			t.Errorf("the not-configured face lost its editable remedy:\n%s", page)
		}
	})

	t.Run("an entry renders the edit form with the key masked", func(t *testing.T) {
		h := newKeysHarness(t)
		putDecision(t, h.store, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-decision-material")
		page := h.get(t, "/keys")
		for _, want := range []string{
			"Edit the Decision API entry",
			`value="http://127.0.0.1:11434/v1"`,
			`value="tev1:latest"`,
			// The key surfaces as the masked placeholder only — write-only.
			"saved (" + metricsrelay.MaskKey("sk-decision-material") + ") — retype to change",
		} {
			if !strings.Contains(page, want) {
				t.Errorf("the edit form lost %q:\n%s", want, page)
			}
		}
		if strings.Contains(page, "sk-decision-material") {
			t.Errorf("the edit form rendered key material:\n%s", page)
		}
	})

	t.Run("a locked store renders the read-only face alone", func(t *testing.T) {
		h := newDecisionAuthHarness(t, "")
		page := h.get(t, "/keys")
		if strings.Contains(page, "Configure the Decision API") || strings.Contains(page, `id="df-url"`) {
			t.Errorf("the locked keys screen rendered the Decision API form:\n%s", page)
		}
		// The not-configured face (the locked store folds the config alone)
		// names the unlock remedy.
		if !strings.Contains(page, "unlock the store above to edit the entry here") {
			t.Errorf("the locked not-configured face lost its unlock remedy:\n%s", page)
		}
	})

	t.Run("an unlocked store serves the entry again", func(t *testing.T) {
		h := newDecisionAuthHarness(t, authPassphrase)
		page := h.get(t, "/keys")
		if !strings.Contains(page, "Edit the Decision API entry") {
			t.Errorf("the unlocked keys screen lost the edit face:\n%s", page)
		}
	})

	t.Run("memory mode renders no form", func(t *testing.T) {
		h := bareKeysHarness(t)
		page := h.get(t, "/keys")
		if strings.Contains(page, "Configure the Decision API") || strings.Contains(page, `id="df-url"`) {
			t.Errorf("the not-wired keys screen rendered the Decision API form:\n%s", page)
		}
	})
}

func TestKeysDecisionSave(t *testing.T) {
	t.Run("a create persists the entry and flashes", func(t *testing.T) {
		h := newKeysHarness(t)
		code, hdr, _ := h.postForm(t, "/keys", decisionForm("http://127.0.0.1:11434/v1/", "tev1:latest", "sk-decision-material"))
		if code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}
		if loc := hdr.Get("Location"); loc != "/keys?decisionSaved=1" {
			t.Errorf("Location = %q, want /keys?decisionSaved=1", loc)
		}
		stored, found, err := h.store.Key(metricsrelay.DecisionAlias)
		if err != nil || !found {
			t.Fatalf("Key(verdict_repair) = (%+v, %v, %v), want the saved entry", stored, found, err)
		}
		if stored.Wire != metricsrelay.WireDecision || stored.URL != "http://127.0.0.1:11434/v1" ||
			stored.Key != "sk-decision-material" || len(stored.Models) != 1 || stored.Models[0] != "tev1:latest" {
			t.Errorf("stored entry = %+v, want the verdict_repair row (wire decision) carrying url/model/key", stored)
		}
		page := h.get(t, hdr.Get("Location"))
		if !strings.Contains(page, "saved the Decision API entry") {
			t.Errorf("the keys page lost the decision flash:\n%s", page)
		}
		if !strings.Contains(page, metricsrelay.MaskKey("sk-decision-material")) || strings.Contains(page, "sk-decision-material") {
			t.Errorf("the saved row leaked or lost its masked key:\n%s", page)
		}
	})

	t.Run("an edit keeps the stored key when blank", func(t *testing.T) {
		h := newKeysHarness(t)
		putDecision(t, h.store, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-kept-material")
		code, _, _ := h.postForm(t, "/keys", decisionForm("http://127.0.0.1:9200/v1", "qwen3-decision", ""))
		if code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}
		stored, found, err := h.store.Key(metricsrelay.DecisionAlias)
		if err != nil || !found {
			t.Fatalf("Key(verdict_repair) = (%+v, %v, %v), want the edited entry", stored, found, err)
		}
		if stored.URL != "http://127.0.0.1:9200/v1" || stored.Models[0] != "qwen3-decision" {
			t.Errorf("edited entry = %+v, want url/model updated", stored)
		}
		if stored.Key != "sk-kept-material" {
			t.Errorf("edited key = %q, want the blank re-submit keeping the stored material (write-only key)", stored.Key)
		}
	})

	t.Run("an edit replaces the key when retyped", func(t *testing.T) {
		h := newKeysHarness(t)
		putDecision(t, h.store, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-old-material")
		if code, _, _ := h.postForm(t, "/keys", decisionForm("http://127.0.0.1:11434/v1", "tev1:latest", "sk-new-material")); code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}
		if stored, found, _ := h.store.Key(metricsrelay.DecisionAlias); !found || stored.Key != "sk-new-material" {
			t.Errorf("stored key = %q (found %v), want the retyped material", stored.Key, found)
		}
	})

	t.Run("a missing url or model re-renders with the field errors", func(t *testing.T) {
		h := newKeysHarness(t)
		for _, tc := range []struct {
			label string
			form  url.Values
			want  string
		}{
			{"no url", decisionForm("", "m", ""), "a url is required"},
			{"no model", decisionForm("http://127.0.0.1:11434/v1", "", ""), "a model is required"},
			{"a url without scheme/host", decisionForm("127.0.0.1:11434/v1", "m", ""), "the url needs a scheme and a host"},
		} {
			t.Run(tc.label, func(t *testing.T) {
				code, _, body := h.postForm(t, "/keys", tc.form)
				if code != http.StatusOK {
					t.Fatalf("save = %d, want the re-render", code)
				}
				if !strings.Contains(body, tc.want) {
					t.Errorf("the re-render lost %q:\n%s", tc.want, body)
				}
				if _, found, _ := h.store.Key(metricsrelay.DecisionAlias); found {
					t.Errorf("the refused %s stored anyway", tc.label)
				}
			})
		}
	})

	t.Run("the HX submit swaps the form fragment", func(t *testing.T) {
		h := newKeysHarness(t)
		code, _, frag := h.postHX(t, "/keys", decisionForm("", "", ""))
		if code != http.StatusOK {
			t.Fatalf("HX submit = %d, want the 200 fragment", code)
		}
		if !strings.Contains(frag, `id="decision-form"`) || !strings.Contains(frag, "a url is required") {
			t.Errorf("the HX fragment lost the form or the error:\n%s", frag)
		}
	})

	t.Run("a locked store refuses the save", func(t *testing.T) {
		h := newDecisionAuthHarness(t, "")
		code, _, frag := h.postHX(t, "/keys", decisionForm("http://127.0.0.1:11434/v1", "m", ""))
		if code != http.StatusOK {
			t.Fatalf("save(locked) = %d, want the 200 refusal", code)
		}
		if !strings.Contains(frag, "the key store is locked") {
			t.Errorf("the refusal lost its reason:\n%s", frag)
		}
	})

	t.Run("an unwired store refuses the save", func(t *testing.T) {
		h := bareKeysHarness(t)
		code, _, frag := h.postHX(t, "/keys", decisionForm("http://127.0.0.1:11434/v1", "m", ""))
		if code != http.StatusOK {
			t.Fatalf("save(unwired) = %d, want the 200 refusal", code)
		}
		if !strings.Contains(frag, "the managed pool is not wired") {
			t.Errorf("the refusal lost its reason:\n%s", frag)
		}
	})
}

// TestKeysDecisionPrecedence pins D7's dash face: the row folds the
// managed entry when present (naming it the source), the config's
// verdict_repair section otherwise — the same values the worker boot
// exports.
func TestKeysDecisionPrecedence(t *testing.T) {
	vr := config.VerdictRepairConfig{URL: "http://config.example/v1", Model: "config-model", Key: "CONFIGKEY123456"}

	t.Run("without an entry the config section is the row", func(t *testing.T) {
		h := newKeysHarness(t)
		h.s.cfg.VerdictRepair = vr
		page := h.get(t, "/keys")
		if !strings.Contains(page, `the config's <span class="mono">verdict_repair</span> section's values`) {
			t.Errorf("the config-sourced row lost its source note:\n%s", page)
		}
		if strings.Contains(page, "dash-managed entry's values") {
			t.Errorf("the entry-less row claimed the managed source:\n%s", page)
		}
		for _, want := range []string{vr.URL, vr.Model, metricsrelay.MaskKey(vr.Key)} {
			if !strings.Contains(page, want) {
				t.Errorf("the config row lost %q:\n%s", want, page)
			}
		}
	})

	t.Run("a saved entry overrides the config section", func(t *testing.T) {
		h := newKeysHarness(t)
		h.s.cfg.VerdictRepair = vr
		putDecision(t, h.store, "http://managed.example/v1", "managed-model", "MANAGEDKEY789")
		page := h.get(t, "/keys")
		if !strings.Contains(page, "dash-managed entry's values") || !strings.Contains(page, "overrides the config's") {
			t.Errorf("the managed row lost its source note:\n%s", page)
		}
		for _, want := range []string{"http://managed.example/v1", "managed-model", metricsrelay.MaskKey("MANAGEDKEY789")} {
			if !strings.Contains(page, want) {
				t.Errorf("the managed row lost %q:\n%s", want, page)
			}
		}
		for _, gone := range []string{vr.URL, vr.Model, metricsrelay.MaskKey(vr.Key)} {
			if strings.Contains(page, gone) {
				t.Errorf("the managed row leaked the config value %q:\n%s", gone, page)
			}
		}
	})

	t.Run("the entry's export list mirrors its own fields", func(t *testing.T) {
		h := newKeysHarness(t)
		// No key: the row names only the url and model exports — the boot's
		// only-explicitly-set rule against the entry's values.
		putDecision(t, h.store, "http://managed.example/v1", "managed-model", "")
		page := h.get(t, "/keys")
		for _, want := range []string{config.VerdictRepairURLEnv, config.VerdictRepairModelEnv} {
			if !strings.Contains(page, want) {
				t.Errorf("the keyless entry's row lost the export name %q:\n%s", want, page)
			}
		}
		if strings.Contains(page, config.VerdictRepairKeyEnv) {
			t.Errorf("the keyless entry's row claimed the key export:\n%s", page)
		}
	})
}

// TestKeysDecisionRowNotPoolOperable pins D12's refusals: the verdict_repair
// row is the Decision API section's alone — the pool's controls (delete,
// probe, re-enable, quota check, and a pool save on the reserved alias)
// refuse it.
func TestKeysDecisionRowNotPoolOperable(t *testing.T) {
	t.Run("the pool save refuses the reserved alias", func(t *testing.T) {
		h := newKeysHarness(t)
		form := keyUpsertForm(metricsrelay.DecisionAlias, "anthropic", "http://127.0.0.1:9101", "sk-alias-material", "", "2", "", "", "", true)
		code, _, body := h.postForm(t, "/keys", form)
		if code != http.StatusOK {
			t.Fatalf("pool save(verdict_repair) = %d, want the 200 re-render", code)
		}
		if !strings.Contains(body, "reserved alias") {
			t.Errorf("the re-render lost the reservation refusal:\n%s", body)
		}
		if k, found, _ := h.store.Key(metricsrelay.DecisionAlias); found && k.Wire != metricsrelay.WireDecision {
			t.Errorf("the refused pool save stored a %q row", k.Wire)
		}
	})

	h := newKeysHarness(t)
	putDecision(t, h.store, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-decision-material")

	t.Run("delete refuses", func(t *testing.T) {
		_, _, body := h.postForm(t, "/keys/"+metricsrelay.DecisionAlias+"/delete", url.Values{})
		if !strings.Contains(body, "not a pool key") {
			t.Errorf("delete flash = %q, want the D12 refusal", body)
		}
		if _, found, _ := h.store.Key(metricsrelay.DecisionAlias); !found {
			t.Error("the refused delete removed the entry")
		}
	})

	t.Run("probe refuses", func(t *testing.T) {
		_, _, body := h.postForm(t, "/keys/"+metricsrelay.DecisionAlias+"/test", url.Values{})
		if !strings.Contains(body, "not a pool key") || !strings.Contains(body, "Probe button") {
			t.Errorf("test fragment = %q, want the D12 refusal naming the section's Probe", body)
		}
	})

	t.Run("re-enable refuses", func(t *testing.T) {
		_, _, body := h.postForm(t, "/keys/"+metricsrelay.DecisionAlias+"/reenable", url.Values{})
		if !strings.Contains(body, "not a pool key") {
			t.Errorf("reenable flash = %q, want the D12 refusal", body)
		}
	})

	t.Run("quota check refuses", func(t *testing.T) {
		_, _, body := h.postForm(t, "/keys/"+metricsrelay.DecisionAlias+"/check", url.Values{})
		if !strings.Contains(body, "not a pool key") {
			t.Errorf("check flash = %q, want the D12 refusal", body)
		}
	})
}

// TestKeysDecisionProbe pins the probe route (POST /keys/decision/probe,
// D10): one live classify call against the entered values, the verdict
// fragment beside the save button, nothing persisted. The request/response
// contract itself is pinned in internal/activities (TestProbeDecisionEndpoint);
// these faces are the route's own.
func TestKeysDecisionProbe(t *testing.T) {
	// decisionProbeStub harnesses the dash beside a stub systemone endpoint
	// (returned as the url the probe form posts), counting every hit.
	decisionProbeStub := func(t *testing.T, hits *atomic.Int32, status int, body string) (*keysHarness, string) {
		t.Helper()
		h := newKeysHarness(t)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			if r.URL.Path != "/systemone" {
				t.Errorf("probe path = %q, want /systemone", r.URL.Path)
			}
			if status != http.StatusOK {
				http.Error(w, "boom", status)
				return
			}
			w.Write([]byte(body))
		}))
		t.Cleanup(srv.Close)
		return h, srv.URL
	}
	probePost := func(t *testing.T, h *keysHarness, stubURL string) string {
		t.Helper()
		_, _, body := h.postForm(t, "/keys/decision/probe",
			url.Values{"url": {stubURL}, "model": {"m"}, "key": {"sk-probe-material"}})
		return body
	}

	t.Run("a live endpoint renders the live face", func(t *testing.T) {
		var hits atomic.Int32
		h, stubURL := decisionProbeStub(t, &hits, http.StatusOK,
			`{"answers": {"verdict": {"type": "choice", "choice": "APPROVED", "confidence": 1}}}`)
		body := probePost(t, h, stubURL)
		if !strings.Contains(body, "endpoint live") {
			t.Errorf("the verdict fragment lost the live face:\n%s", body)
		}
		if got := hits.Load(); got != 1 {
			t.Errorf("the stub saw %d requests, want exactly one probe call", got)
		}
	})

	t.Run("a refusal renders the failed face with the status", func(t *testing.T) {
		var hits atomic.Int32
		h, stubURL := decisionProbeStub(t, &hits, http.StatusInternalServerError, "")
		if body := probePost(t, h, stubURL); !strings.Contains(body, "probe failed") || !strings.Contains(body, "500") {
			t.Errorf("the verdict fragment lost the refusal face:\n%s", body)
		}
	})

	t.Run("a non-verdict answer is not decision-capable", func(t *testing.T) {
		var hits atomic.Int32
		h, stubURL := decisionProbeStub(t, &hits, http.StatusOK,
			`{"answers": {"verdict": {"type": "choice", "choice": "MAYBE", "confidence": 1}}}`)
		if body := probePost(t, h, stubURL); !strings.Contains(body, "probe failed") || !strings.Contains(body, "not a decision-capable") {
			t.Errorf("the verdict fragment lost the malformed-answer face:\n%s", body)
		}
	})

	t.Run("the on-rule refusal renders without a dial", func(t *testing.T) {
		var hits atomic.Int32
		h, _ := decisionProbeStub(t, &hits, http.StatusOK, "{}")
		_, _, body := h.postForm(t, "/keys/decision/probe", url.Values{"url": {""}, "model": {"m"}})
		if !strings.Contains(body, "probe failed") || !strings.Contains(body, "url and model are required") {
			t.Errorf("the verdict fragment lost the on-rule face:\n%s", body)
		}
		if got := hits.Load(); got != 0 {
			t.Errorf("the stub saw %d requests, want the on-rule refusal to dial nothing", got)
		}
	})

	t.Run("a probe persists nothing", func(t *testing.T) {
		var hits atomic.Int32
		h, stubURL := decisionProbeStub(t, &hits, http.StatusOK,
			`{"answers": {"verdict": {"type": "choice", "choice": "APPROVED", "confidence": 1}}}`)
		probePost(t, h, stubURL)
		if _, found, _ := h.store.Key(metricsrelay.DecisionAlias); found {
			t.Error("the probe stored a decision entry")
		}
	})
}

// The parity faces (the verdict key dash parity task): the Decision row's
// Actions dropdown (Edit, Validate, Check Now, Delete — no Replicate, no
// Re-enable), the quota select naming the verdict format alone, the
// persisted validate verdict surviving a restart, the quota check's
// persistence, the delete's removal back to the config section, and the
// verdict-call metrics fold — the pool keys' operational faces carried
// onto the decision entry.

// decisionCheckStub harnesses the dash beside a stub systemone endpoint for
// the row's Validate/Check Now actions (returned as the url to store),
// counting every hit.
func decisionCheckStub(t *testing.T, hits *atomic.Int32, status int, body string) (*keysHarness, string) {
	t.Helper()
	h := newKeysHarness(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return h, srv.URL
}

// decisionSaveForm posts the Decision form's field set with the named
// quota format through the /keys decision save and returns the response
// unread-redirected — the shape every entry seeding below rides.
func decisionSaveForm(t *testing.T, h *keysHarness, rawURL, model, key, quotaFormat string) (int, http.Header, string) {
	t.Helper()
	f := decisionForm(rawURL, model, key)
	f.Set("quota_format", quotaFormat)
	return h.postForm(t, "/keys", f)
}

// decisionSection returns the rendered keys page's Decision API section —
// the slice from the section div's opening tag on, so the pins below never
// trip over the pool table's lookalike markup (its own key-actions
// dropdowns, its Re-enable buttons, its quota selects) nor the dropdown
// script's getElementById mention of the section's id.
func decisionSection(page string) string {
	start := strings.Index(page, `<div id="decision-api"`)
	if start < 0 {
		return ""
	}
	return page[start:]
}

// reopenKeysHarness builds a fresh harness over an existing harness's
// store file — the restarted daemon's shape, the face every persistence
// pin below reads through.
func reopenKeysHarness(t *testing.T, dbPath string) *keysHarness {
	t.Helper()
	store, err := metricsrelay.OpenStore(dbPath, 0)
	if err != nil {
		t.Fatalf("reopen the harness store: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	h := &keysHarness{
		store:  store,
		pool:   metricsrelay.NewPool(store),
		reg:    metricsrelay.NewRegistry(time.Minute),
		led:    &metricsrelay.Ledger{},
		dbPath: dbPath,
	}
	h.s = newUIServer(config.Config{}, h.led, nil, nil)
	h.s.pool, h.s.registry, h.s.mstore = h.pool, h.reg, store
	h.srv = httptest.NewServer(h.s.routes())
	t.Cleanup(h.srv.Close)
	return h
}

// seedVerdictCalls files five crafted reports into the harness's ledger —
// two promoted 200s, a 500 fail-open, a no-answer fail-open, and one off
// consult (never dialed, its duration the -1 face) — the mix every metrics
// fold below reads back. The base stands six minutes before now at the
// newest report, an age relTime renders in minutes.
func seedVerdictCalls(t *testing.T, h *keysHarness) {
	t.Helper()
	base := time.Now().Add(-10 * time.Minute)
	for _, vc := range []metricsrelay.VerdictCall{
		{At: base, Outcome: metricsrelay.VerdictOutcomePromoted, Status: 200, DurationMS: 100},
		{At: base.Add(time.Minute), Outcome: metricsrelay.VerdictOutcomePromoted, Status: 200, DurationMS: 300},
		{At: base.Add(2 * time.Minute), Outcome: metricsrelay.VerdictOutcomeFailOpen, Status: 500, DurationMS: 200},
		{At: base.Add(3 * time.Minute), Outcome: metricsrelay.VerdictOutcomeFailOpen, Status: 0, DurationMS: 50},
		{At: base.Add(4 * time.Minute), Outcome: metricsrelay.VerdictOutcomeOff, DurationMS: -1},
	} {
		h.led.AppendVerdictCall(vc)
	}
}

func TestKeysDecisionQuotaSelect(t *testing.T) {
	t.Run("the form renders the verdict select alone", func(t *testing.T) {
		h := newKeysHarness(t)
		page := h.get(t, "/keys")
		for _, want := range []string{
			`id="df-quota"`,
			`name="quota_format"`,
			`value="verdict"`,
			// The format's own note: the check, the binary ruling, the
			// unknown quota face.
			"one small classify check",
		} {
			if !strings.Contains(page, want) {
				t.Errorf("the decision form lost %q:\n%s", want, page)
			}
		}
		// The pool form's four provider members never ride the decision
		// select — pinned on the form fragment, the decision form alone.
		_, _, frag := h.postHX(t, "/keys", decisionForm("", "", ""))
		for _, member := range []string{`value="plan-quota"`, `value="openrouter-key"`, `value="claude"`, `value="openai"`} {
			if strings.Contains(frag, member) {
				t.Errorf("the decision form's select carries the pool member %s:\n%s", member, frag)
			}
		}
		// The pool's capacity machinery has no fields on this form (design
		// decision 7): no tier, max_workers, or max_runs input.
		for _, field := range []string{`name="tier"`, `name="max_workers"`, `name="max_runs"`} {
			if strings.Contains(frag, field) {
				t.Errorf("the decision form carries the pool capacity field %s:\n%s", field, frag)
			}
		}
	})

	t.Run("the verdict format saves onto the row", func(t *testing.T) {
		h := newKeysHarness(t)
		if code, _, _ := decisionSaveForm(t, h, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-decision-material", "verdict"); code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}
		stored, found, err := h.store.Key(metricsrelay.DecisionAlias)
		if err != nil || !found {
			t.Fatalf("Key(verdict_repair) = (%+v, %v, %v), want the saved entry", stored, found, err)
		}
		if stored.QuotaFormat != metricsrelay.QuotaFormatVerdict {
			t.Errorf("stored quota format = %q, want verdict", stored.QuotaFormat)
		}
		// The capacity fields the form never exposes store zero (design
		// decision 7): the row is not pool-eligible and carries no cap.
		if stored.MaxWorkers != 0 || stored.MaxRuns != 0 || stored.DryKind != "" {
			t.Errorf("stored capacity = (workers %d, runs %d, dry %q), want the observational zero face",
				stored.MaxWorkers, stored.MaxRuns, stored.DryKind)
		}
		// A create seeds the triple's unknown face: never a fabricated 0%.
		if stored.QuotaUsedPercentage != -1 {
			t.Errorf("stored percentage = %g, want the seeded unknown face -1", stored.QuotaUsedPercentage)
		}
		if !strings.Contains(decisionSection(h.get(t, "/keys")), ">verdict</td>") {
			t.Errorf("the row's quota cell lost the declared format:\n%s", h.get(t, "/keys"))
		}
	})

	t.Run("an empty format saves off", func(t *testing.T) {
		h := newKeysHarness(t)
		if code, _, _ := decisionSaveForm(t, h, "http://127.0.0.1:11434/v1", "tev1:latest", "", ""); code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}
		if stored, _, _ := h.store.Key(metricsrelay.DecisionAlias); stored.QuotaFormat != "" {
			t.Errorf("stored quota format = %q, want empty (quota management off)", stored.QuotaFormat)
		}
	})

	t.Run("a bogus format re-renders naming the enum", func(t *testing.T) {
		h := newKeysHarness(t)
		code, _, body := decisionSaveForm(t, h, "http://127.0.0.1:11434/v1", "tev1:latest", "", "bogus-quota")
		if code != http.StatusOK {
			t.Fatalf("save = %d, want the re-render", code)
		}
		if !strings.Contains(body, "the quota format is verdict") {
			t.Errorf("the re-render lost the enum error:\n%s", body)
		}
		if _, found, _ := h.store.Key(metricsrelay.DecisionAlias); found {
			t.Error("the refused save stored anyway")
		}
	})

	t.Run("an edit preserves the stored verdict and quota faces", func(t *testing.T) {
		h := newKeysHarness(t)
		if code, _, _ := decisionSaveForm(t, h, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-decision-material", "verdict"); code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}
		stamp := time.Now().Add(-time.Minute)
		if err := h.store.SetKeyValidity(metricsrelay.DecisionAlias, "valid", stamp); err != nil {
			t.Fatalf("SetKeyValidity: %v", err)
		}

		if code, _, _ := decisionSaveForm(t, h, "http://127.0.0.1:9200/v1", "qwen3-decision", "", "verdict"); code != http.StatusSeeOther {
			t.Fatalf("edit = %d, want the 303", code)
		}
		stored, found, err := h.store.Key(metricsrelay.DecisionAlias)
		if err != nil || !found {
			t.Fatalf("Key(verdict_repair) = (%+v, %v, %v), want the edited entry", stored, found, err)
		}
		if stored.URL != "http://127.0.0.1:9200/v1" || stored.Models[0] != "qwen3-decision" {
			t.Errorf("edited entry = %+v, want url/model updated", stored)
		}
		// The whole-row write would have wiped these back to zero faces;
		// the edit carries them (preserve-on-edit, design decision 3).
		if stored.Validity != "valid" || !stored.ValidatedAt.Equal(stamp) {
			t.Errorf("edited verdict = (%q, %v), want the stored verdict preserved", stored.Validity, stored.ValidatedAt)
		}
		if stored.QuotaUsedPercentage != -1 {
			t.Errorf("edited percentage = %g, want the unknown face preserved", stored.QuotaUsedPercentage)
		}
	})
}

// TestKeysDecisionRowFaces pins the Decision row's own render (design
// decisions 3 and 4): the Actions dropdown with its adapted action set,
// the quota/validity/verdict-call cells, and the config-sourced face's
// dropdown-less row.
func TestKeysDecisionRowFaces(t *testing.T) {
	newManagedRow := func(t *testing.T) *keysHarness {
		t.Helper()
		h := newKeysHarness(t)
		if code, _, _ := decisionSaveForm(t, h, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-decision-material", "verdict"); code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}
		return h
	}

	t.Run("the managed row renders the Actions dropdown", func(t *testing.T) {
		h := newManagedRow(t)
		section := decisionSection(h.get(t, "/keys"))
		for _, want := range []string{
			`details class="key-actions`,
			">Actions <",
			`href="#decision-form"`, // Edit
			`hx-post="/keys/decision/validate"`,
			`hx-post="/keys/decision/check"`,
			">Check Now<",
			`hx-post="/keys/decision/delete"`,
			"hx-confirm=",
		} {
			if !strings.Contains(section, want) {
				t.Errorf("the decision row's dropdown lost %q:\n%s", want, section)
			}
		}
		// The omitted actions (design decision 7): no Replicate (one
		// reserved entry), no Re-enable (no dry state to clear).
		for _, gone := range []string{"Replicate", "Re-enable"} {
			if strings.Contains(section, gone) {
				t.Errorf("the decision row's dropdown carries %q — the observational entry has no such action:\n%s", gone, section)
			}
		}
	})

	t.Run("a never-validated row renders the plain face", func(t *testing.T) {
		h := newManagedRow(t)
		section := decisionSection(h.get(t, "/keys"))
		// The validity cell's plain face: the label uncolored, no verdict
		// word on the dropdown's validate button.
		if !strings.Contains(section, `<span class="">Validate</span>`) {
			t.Errorf("the decision row lost the plain validate face:\n%s", section)
		}
		if strings.Contains(section, ">Valid</button>") || strings.Contains(section, ">Invalid</button>") {
			t.Errorf("the unvalidated row rendered a verdict word:\n%s", section)
		}
		// The quota triple's unknown face: the format declared, no
		// percentage invented.
		if !strings.Contains(section, ">verdict</td>") {
			t.Errorf("the row's quota cell lost the declared format:\n%s", section)
		}
	})

	t.Run("the config-sourced row renders no dropdown", func(t *testing.T) {
		h := newKeysHarness(t)
		h.s.cfg.VerdictRepair = config.VerdictRepairConfig{URL: "http://config.example/v1", Model: "config-model"}
		section := decisionSection(h.get(t, "/keys"))
		for _, action := range []string{
			`hx-post="/keys/decision/validate"`,
			`hx-post="/keys/decision/check"`,
			`hx-post="/keys/decision/delete"`,
			`details class="key-actions`,
		} {
			if strings.Contains(section, action) {
				t.Errorf("the config-sourced row rendered the decision action %q:\n%s", action, section)
			}
		}
	})

	t.Run("the verdict-call cell renders the zero face alone", func(t *testing.T) {
		h := newManagedRow(t)
		section := decisionSection(h.get(t, "/keys"))
		if !strings.Contains(section, "0 calls · promoted 0 · fail-open 0 · off 0 · failures 0") {
			t.Errorf("the row's metric cell lost the zero face:\n%s", section)
		}
		if !strings.Contains(section, "p50 — · p95 — · last —") {
			t.Errorf("the row's metric cell lost the dash percentile face:\n%s", section)
		}
	})

	t.Run("the verdict-call cell folds the ledger's reports", func(t *testing.T) {
		h := newManagedRow(t)
		seedVerdictCalls(t, h)
		section := decisionSection(h.get(t, "/keys"))
		if !strings.Contains(section, "4 calls · promoted 2 · fail-open 2 · off 1 · failures 2") {
			t.Errorf("the row's metric cell lost the folded mix:\n%s", section)
		}
		if !strings.Contains(section, "p50 100ms · p95 300ms") {
			t.Errorf("the row's metric cell lost the folded latencies:\n%s", section)
		}
		// The newest report stands six minutes before the wall clock.
		if !strings.Contains(section, "last 6m ago") {
			t.Errorf("the row's metric cell lost the last report's age:\n%s", section)
		}
	})
}

// TestKeysDecisionValidatePersists pins the persisted-validation face
// (design decision 3): the row's Validate and Check Now actions run the
// verdict format's one classify check and persist its verdict onto the
// entry, the faces render green/red per the stored word, and the verdict
// survives a server restart — beside the ad-hoc form Probe, which still
// persists nothing.
func TestKeysDecisionValidatePersists(t *testing.T) {
	liveBody := `{"answers": {"verdict": {"type": "choice", "choice": "APPROVED", "confidence": 1}}}`

	t.Run("validate persists the valid verdict", func(t *testing.T) {
		var hits atomic.Int32
		h, stubURL := decisionCheckStub(t, &hits, http.StatusOK, liveBody)
		if code, _, _ := decisionSaveForm(t, h, stubURL, "tev1:latest", "sk-decision-material", "verdict"); code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}

		code, _, body := h.postForm(t, "/keys/decision/validate", url.Values{})
		if code != http.StatusOK {
			t.Fatalf("validate = %d, want the refreshed section body", code)
		}
		if !strings.Contains(body, "validated "+metricsrelay.DecisionAlias+" — valid at") {
			t.Errorf("the validate flash lost its answer:\n%s", body)
		}
		stored, found, err := h.store.Key(metricsrelay.DecisionAlias)
		if err != nil || !found {
			t.Fatalf("Key(verdict_repair) = (%+v, %v, %v), want the row", stored, found, err)
		}
		if stored.Validity != "valid" || stored.ValidatedAt.IsZero() {
			t.Errorf("stored verdict = (%q, %v), want valid at a stamped moment", stored.Validity, stored.ValidatedAt)
		}
		// The check never invents a percentage (the format has none).
		if stored.QuotaUsedPercentage != -1 {
			t.Errorf("stored percentage = %g, want the unknown face untouched", stored.QuotaUsedPercentage)
		}
		if got := hits.Load(); got != 1 {
			t.Errorf("the stub saw %d requests, want exactly one classify call", got)
		}
		// The page re-render reads the persisted verdict back green.
		section := decisionSection(h.get(t, "/keys"))
		if !strings.Contains(section, ">Valid</button>") || !strings.Contains(section, "text-emerald-700") {
			t.Errorf("the row lost the green valid face:\n%s", section)
		}
	})

	t.Run("a refusal persists the invalid verdict", func(t *testing.T) {
		var hits atomic.Int32
		h, stubURL := decisionCheckStub(t, &hits, http.StatusInternalServerError, "boom")
		if code, _, _ := decisionSaveForm(t, h, stubURL, "tev1:latest", "", "verdict"); code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}

		_, _, body := h.postForm(t, "/keys/decision/check", url.Values{})
		if !strings.Contains(body, "checked "+metricsrelay.DecisionAlias+" — invalid at") {
			t.Errorf("the check flash lost its answer:\n%s", body)
		}
		if stored, _, _ := h.store.Key(metricsrelay.DecisionAlias); stored.Validity != "invalid" || stored.ValidatedAt.IsZero() {
			t.Errorf("stored verdict = (%q, %v), want the refusal persisted invalid", stored.Validity, stored.ValidatedAt)
		}
		section := decisionSection(h.get(t, "/keys"))
		if !strings.Contains(section, ">Invalid</button>") || !strings.Contains(section, "text-red-600") {
			t.Errorf("the row lost the red invalid face:\n%s", section)
		}
	})

	t.Run("the stored face survives a restart", func(t *testing.T) {
		var hits atomic.Int32
		h, stubURL := decisionCheckStub(t, &hits, http.StatusOK, liveBody)
		if code, _, _ := decisionSaveForm(t, h, stubURL, "tev1:latest", "sk-decision-material", "verdict"); code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}
		if _, _, body := h.postForm(t, "/keys/decision/validate", url.Values{}); !strings.Contains(body, "— valid at") {
			t.Fatalf("the validate flash lost its answer:\n%s", body)
		}
		if err := h.store.Close(); err != nil {
			t.Fatalf("close the validated store: %v", err)
		}

		h2 := reopenKeysHarness(t, h.dbPath)
		section := decisionSection(h2.get(t, "/keys"))
		if !strings.Contains(section, ">Valid</button>") || !strings.Contains(section, "text-emerald-700") {
			t.Errorf("the restarted dash lost the persisted valid face:\n%s", section)
		}
		if !strings.Contains(section, ">verdict</td>") {
			t.Errorf("the restarted dash lost the declared quota format:\n%s", section)
		}
	})

	t.Run("a locked store refuses the actions", func(t *testing.T) {
		h := newDecisionAuthHarness(t, "")
		for _, route := range []string{"/keys/decision/validate", "/keys/decision/check", "/keys/decision/delete"} {
			_, _, body := h.postForm(t, route, url.Values{})
			if !strings.Contains(body, "the key store is locked") {
				t.Errorf("POST %s flash = %q, want the locked refusal", route, body)
			}
		}
		// A locked boot cannot unseal the rows back (Key reads found=false
		// there), so nothing persisted is proven by reopening unlocked:
		// the seeded entry still stands, carrying no validate verdict.
		unlocked, err := metricsrelay.OpenStore(h.dbPath, 0, authPassphrase)
		if err != nil {
			t.Fatalf("reopen the store unlocked: %v", err)
		}
		defer unlocked.Close()
		stored, found, err := unlocked.Key(metricsrelay.DecisionAlias)
		if err != nil || !found {
			t.Fatalf("read the seeded entry unlocked: found %v, err %v", found, err)
		}
		if stored.Validity != "" {
			t.Errorf("stored validity = %q, want the locked actions to persist nothing", stored.Validity)
		}
	})

	t.Run("an entry-less store refuses the actions", func(t *testing.T) {
		h := newKeysHarness(t)
		for _, route := range []string{"/keys/decision/validate", "/keys/decision/check", "/keys/decision/delete"} {
			_, _, body := h.postForm(t, route, url.Values{})
			if !strings.Contains(body, "no Decision API entry is stored") {
				t.Errorf("POST %s flash = %q, want the entry-less refusal", route, body)
			}
		}
	})
}

// TestKeysDecisionDelete pins the override's removal face (design decision
// 4): Delete removes the dash-managed row so the section folds the config's
// verdict_repair again, and the flash names the fallback with the
// sealed-store caveat when the store carries a password.
func TestKeysDecisionDelete(t *testing.T) {
	t.Run("delete removes the row and folds the config back", func(t *testing.T) {
		h := newKeysHarness(t)
		h.s.cfg.VerdictRepair = config.VerdictRepairConfig{URL: "http://config.example/v1", Model: "config-model"}
		if code, _, _ := decisionSaveForm(t, h, "http://127.0.0.1:11434/v1", "tev1:latest", "", "verdict"); code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}

		code, _, body := h.postForm(t, "/keys/decision/delete", url.Values{})
		if code != http.StatusOK {
			t.Fatalf("delete = %d, want the refreshed section body", code)
		}
		if !strings.Contains(body, "deleted "+metricsrelay.DecisionAlias) || !strings.Contains(body, "fall back to the config&#39;s") {
			t.Errorf("the delete flash lost its answer:\n%s", body)
		}
		if _, found, _ := h.store.Key(metricsrelay.DecisionAlias); found {
			t.Fatal("the delete left the stored row behind")
		}
		// The section folds the config again: no managed note, no actions.
		section := decisionSection(h.get(t, "/keys"))
		if strings.Contains(section, "dash-managed entry's values") || strings.Contains(section, `details class="key-actions`) {
			t.Errorf("the deleted row's faces survived:\n%s", section)
		}
		if !strings.Contains(section, "the config's") {
			t.Errorf("the section lost the config fold after the delete:\n%s", section)
		}
	})

	t.Run("the flash names the sealed-store caveat", func(t *testing.T) {
		h := newDecisionAuthHarness(t, authPassphrase) // sealed, booted unlocked
		if code, _, _ := decisionSaveForm(t, h, "http://127.0.0.1:11434/v1", "tev1:latest", "", ""); code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}
		_, _, body := h.postForm(t, "/keys/decision/delete", url.Values{})
		if !strings.Contains(body, "password-sealed") || !strings.Contains(body, "keep the config&#39;s section") {
			t.Errorf("the delete flash lost the sealed caveat:\n%s", body)
		}
	})
}

// TestKeysDecisionMetricsFold pins the Q2 metric set's fold (design
// decision 5): the verdict-usage reports summarize into the dialed call
// count, the outcome mix (off rounds ride the mix, never the call count),
// endpoint failures among the dialed, the nearest-rank p50/p95 of the
// dialed latencies, and the last report's age — and a ledger that answers
// nothing folds to the all-dash zero face.
func TestKeysDecisionMetricsFold(t *testing.T) {
	now := time.Now().Add(-2 * time.Hour)
	seed := func(h *keysHarness) {
		t.Helper()
		base := now.Add(-5 * time.Minute)
		for _, vc := range []metricsrelay.VerdictCall{
			{At: base, Outcome: metricsrelay.VerdictOutcomePromoted, Status: 200, DurationMS: 100},
			{At: base.Add(time.Minute), Outcome: metricsrelay.VerdictOutcomePromoted, Status: 200, DurationMS: 300},
			{At: base.Add(2 * time.Minute), Outcome: metricsrelay.VerdictOutcomeFailOpen, Status: 500, DurationMS: 200},
			{At: base.Add(3 * time.Minute), Outcome: metricsrelay.VerdictOutcomeFailOpen, Status: 0, DurationMS: 50},
			{At: base.Add(4 * time.Minute), Outcome: metricsrelay.VerdictOutcomeOff, DurationMS: -1},
		} {
			h.led.AppendVerdictCall(vc)
		}
	}

	t.Run("the reports fold into the Q2 set", func(t *testing.T) {
		h := newKeysHarness(t)
		seed(h)
		m := h.s.verdictMetrics(now)
		if m.Calls != 4 {
			t.Errorf("calls = %d, want the four dialed reports (the off consult dialed nothing)", m.Calls)
		}
		if m.Promoted != 2 || m.FailOpen != 2 || m.Off != 1 {
			t.Errorf("outcome mix = (promoted %d, fail-open %d, off %d), want 2/2/1", m.Promoted, m.FailOpen, m.Off)
		}
		if m.Failures != 2 {
			t.Errorf("failures = %d, want the 500 and the no-answer call among the dialed", m.Failures)
		}
		if m.P50 != "100ms" || m.P95 != "300ms" {
			t.Errorf("latencies = (p50 %q, p95 %q), want the nearest-rank 100ms/300ms", m.P50, m.P95)
		}
		// The newest report stands one minute before the fold clock.
		if m.Last != "1m ago" {
			t.Errorf("last = %q, want the newest report's age against the fold clock", m.Last)
		}
	})

	t.Run("a quiet ledger folds the zero face", func(t *testing.T) {
		h := newKeysHarness(t)
		m := h.s.verdictMetrics(now)
		if m.Calls != 0 || m.Promoted != 0 || m.FailOpen != 0 || m.Off != 0 || m.Failures != 0 {
			t.Errorf("quiet fold = %+v, want the zero counts", m)
		}
		if m.P50 != "—" || m.P95 != "—" || m.Last != "—" {
			t.Errorf("quiet fold = (p50 %q, p95 %q, last %q), want the all-dash face", m.P50, m.P95, m.Last)
		}
	})

	t.Run("an unwired ledger folds the zero face too", func(t *testing.T) {
		s := newUIServer(config.Config{}, nil, nil, nil)
		m := s.verdictMetrics(now)
		if m.Calls != 0 || m.P50 != "—" || m.Last != "—" {
			t.Errorf("unwired fold = %+v, want the all-dash zero face", m)
		}
	})
}
