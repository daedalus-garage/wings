// The pool's staging-discovery surface (Q1, ruled 2026-12-22): one GET
// endpoint a pooled worker's round staging calls to learn the serving
// model its key class acquires against, plus the client half the
// worker's staging runs. This is
// item 1's transport — the pool entry's models field is the model source
// in pool mode, discovered worker-side at staging time; the relay never
// rewrites a request body, so ledger rows stay truthful to what was
// asked. Auth is the worker's existing registration token (the same
// secret the managed proxy's credential substitution gates on), checked
// against the live registration the request names — the listener is
// loopback, but the surface hands out nothing sensitive either way: a
// model string.
package metricsrelay

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"time"
)

// entryInfoPath is the surface's route on the relay listener.
const entryInfoPath = "/pool/entry-info"

// EntryInfoTokenHeader carries the registration token on the discovery
// GET — a header, not a query param, so the secret never lands in any
// request log the listener's front keeps.
const EntryInfoTokenHeader = "X-Wings-Registration-Token"

// entryInfoTimeout bounds the worker-side fetch: staging must not stall
// on a wedged relay — a miss stages no model and the round's own
// provider staging answers loud.
const entryInfoTimeout = 3 * time.Second

// serveEntryInfo answers GET /pool/entry-info?worker=<name>&wire=<wire>
// [&class=<class>] with {"model": "..."} — the serving model the round's
// key class stages: the first eligible entry of that class (enabled, not
// dry, not expired — the acquire pre-flight's availability half)
// carrying a models list, and that list's first model. The class is the
// pool's scoping (ClassDev default / ClassReviewer), the same value
// acquire scopes its candidates by; absent it reads as the default
// class, and any other spelling reads as the class it names (unknown
// ones as dev — acquire's same contract). An entry with an empty models
// list serves everything and commits to no model, so the scan passes
// it; no entry of the class listing one answers model "" and the round
// stages nothing (its provider staging's url-without-model refusal is
// the loud face). A reviewer class that commits to no model at all —
// the cannot-serve shape — falls to the dev class's scan, acquire's
// widened trigger mirrored (models-based: a class whose entries list
// models but serve none right now keeps its own model and hands the
// round to acquire's D18 waiting face; dev never falls the other way).
// Authed by the worker's registration token; a dead registration
// answers 401 — the token cannot be checked against anything.
func (r *Relay) serveEntryInfo(w http.ResponseWriter, req *http.Request) {
	worker := req.URL.Query().Get("worker")
	wire := req.URL.Query().Get("wire")
	if worker == "" || wire == "" {
		http.Error(w, "metricsrelay: entry-info needs worker and wire", http.StatusBadRequest)
		return
	}
	if wire != WireAnthropic && wire != WireOpenAI {
		http.Error(w, "metricsrelay: unknown wire "+wire, http.StatusBadRequest)
		return
	}
	if !r.poolReady(w) {
		return
	}
	_, _, _, _, regToken, ok := r.registry.Resolve(worker, wire)
	if !ok {
		http.Error(w, "metricsrelay: no live registration for worker "+worker+" on wire "+wire, http.StatusUnauthorized)
		return
	}
	if !tokenPresented(req.Header.Get(EntryInfoTokenHeader), regToken) {
		http.Error(w, "metricsrelay: entry-info presents no valid registration token", http.StatusUnauthorized)
		return
	}
	class := req.URL.Query().Get("class")
	keys, err := r.pool.store.KeysForWire(wire)
	if err != nil {
		http.Error(w, "metricsrelay: "+err.Error(), http.StatusInternalServerError)
		return
	}
	now := time.Now()
	model := classEntryModel(keys, class, now)
	if model == "" && class == ClassReviewer {
		// The reviewer class pinned nothing: no entry of it lists a
		// model — the models-based, availability-blind cannot-serve
		// shape behind acquire's widened trigger (a class listing
		// models but serving none right now pins above and stays
		// class-scoped for acquire's D18 waiting face). The dev class's
		// scan answers instead — exactly the entries acquire's fallback
		// widens to; dev never falls the other way.
		log.Printf("metricsrelay: pool: reviewer class on wire %s cannot serve any model — the dev class's model stages for review rounds", wire)
		model = classEntryModel(keys, ClassDev, now)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"model": model})
}

// classEntryModel pins one class's model off the wire's entries (alias
// order): the first entry of the class that is eligible (the acquire
// pre-flight's availability half — enabled, not dry, not expired) and
// lists models answers that list's first model. When no entry of the
// class is eligible but some list models, the first listing entry's
// model answers anyway: the class owns the model even while all of its
// entries are temporarily unavailable, and staging it hands the round to
// acquire's D18 waiting face rather than silently re-routing the round
// onto another class's models. An entry with an empty models list serves
// everything and commits to no model, so it passes (its model would be
// the empty string, which stages nothing anyway). "" when the class
// commits to no model at all — the fallback trigger's shape.
func classEntryModel(keys []ManagedKey, class string, now time.Time) string {
	listing := ""
	for i := range keys {
		if !classMatches(&keys[i], class) || len(keys[i].Models) == 0 {
			continue
		}
		if entryEligible(&keys[i], keys[i].Models[0], now) {
			return keys[i].Models[0]
		}
		if listing == "" {
			listing = keys[i].Models[0]
		}
	}
	return listing
}

// FetchEntryModel is the worker staging's half: one bounded GET of the
// discovery surface, the registration token riding the header and the
// round's key class naming the scan (the pool's ClassDev/ClassReviewer
// values — the same scoping acquire applies to its candidates; the
// caller maps its role onto the class). Any failure (transport, status,
// body) surfaces as the error; the caller logs and stages nothing —
// discovery is best-effort by contract, with the provider staging's
// refusals as the loud backstop.
func FetchEntryModel(ctx context.Context, root, worker, token, wire, class string) (string, error) {
	u, err := url.Parse(root)
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("metricsrelay: entry-info: bad relay root %q", root)
	}
	u.Path = entryInfoPath
	q := u.Query()
	q.Set("worker", worker)
	q.Set("wire", wire)
	q.Set("class", class)
	u.RawQuery = q.Encode()
	callCtx, cancel := context.WithTimeout(ctx, entryInfoTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodGet, u.String(), nil)
	if err != nil {
		return "", err
	}
	req.Header.Set(EntryInfoTokenHeader, token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("metricsrelay: entry-info: %s", resp.Status)
	}
	var doc struct {
		Model string `json:"model"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		return "", err
	}
	return doc.Model, nil
}
