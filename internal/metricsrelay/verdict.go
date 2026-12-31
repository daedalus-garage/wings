// The Decision API entry's operational faces (the verdict key dash parity
// task): the `verdict` quota format's one-shot classify check, the
// verdict-usage report endpoint the worker's repair path files its
// fire-and-forget telemetry through, and the verdict-call rows the dash's
// Decision row folds its Q2 metric set from.
//
// ponytail: the systemone wire face below (question, request/answer
// structs, either-face answer decode, the request-path rule) deliberately
// mirrors internal/activities' classify shapes — activities imports this
// package, so the mirror cannot point the other way, and the format check
// must dial the exact ProbeDecisionEndpoint request shape natively for its
// tests to pin it against a stub systemone server. The two copies note
// each other: a wire-face change lands in both files together.
package metricsrelay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/daedalus-garage/wings/internal/config"
)

// PathVerdictReport is the relay's verdict-usage report endpoint — the one
// fire-and-forget POST the repair path files per classify call (design
// decision 5; routing the report through the relay's proxy contract was
// considered and rejected there). Loopback-only like everything else on
// this listener; no auth — the report carries no credential material.
const PathVerdictReport = "/verdict/report"

// VerdictOutcome values stamp a verdict-call row with the repair consult's
// outcome (Q2's outcome mix): the high-confidence APPROVED promotion, the
// fail-open (a classify that failed, refused, or answered below the
// promotion bar — the round keeps its pre-repair behavior), and the
// repair-off consult (the layer unconfigured — no call was dialed).
const (
	VerdictOutcomePromoted = "promoted"
	VerdictOutcomeFailOpen = "fail-open"
	VerdictOutcomeOff      = "off"
)

// VerdictCall is one repair consult's report row: the outcome above, plus
// — only when a classify call was actually dialed — the HTTP status (0
// when the dial never reached an HTTP answer) and the call's latency.
// DurationMS is -1 when the consult dialed nothing (the off outcome, or a
// budget-starved skip): absent fields are never guessed, the quota-state
// triple's nullable convention carried over.
type VerdictCall struct {
	At         time.Time
	Outcome    string
	Status     int
	DurationMS int64 // -1 = not dialed
}

// verdictMarkers are the four wings review verdict markers — the mirror of
// activities' set (agentstream.go). See the package-level ponytail note:
// the parser's set stays the single source there; this copy exists so the
// format check can carry the exact classify request. Change both together.
var verdictMarkers = []string{"APPROVED", "CHANGES_REQUESTED", "NEEDS_MAINTAINER", "REBUILD"}

// verdictDescriptions mirrors activities' table, marker for marker — the
// same fail-open applies: a marker without an entry here never reaches a
// criteria map (the check fails closed before dialing).
var verdictDescriptions = map[string]string{
	"APPROVED":          "the review accepts the change as-is",
	"CHANGES_REQUESTED": "the review asks for changes or lists findings to address",
	"NEEDS_MAINTAINER":  "the review halts for maintainer input (the task cannot be completed as stated)",
	"REBUILD":           "the review asks for an implementation change rather than a test change",
}

// verdictQuestionKey is the named questions-map key of the review verdict
// question — the same name activities' classify rides, on the request and
// the answers lookup.
const verdictQuestionKey = "verdict"

// decisionProbeState is the check request's state: activities' fixed probe
// string, verbatim — the check certifies the endpoint's contract, never a
// classification of real review content.
const decisionProbeState = "probe — one live check of the decision endpoint"

// verdictQuestionMirror builds the named verdict choice question from the
// mirrored marker set — activities' verdictQuestion, byte for byte. ok is
// false when a marker lacks its description entry.
func verdictQuestionMirror() (map[string]string, string, bool) {
	criteria := make(map[string]string, len(verdictMarkers))
	for _, marker := range verdictMarkers {
		desc, known := verdictDescriptions[marker]
		if !known {
			return nil, "", false
		}
		criteria[marker] = desc
	}
	return criteria, "Which final review verdict does this review round support?", true
}

// verdictRequestURL joins the endpoint base with the request path under
// the rule activities' decisionRequestURL applies: the
// WINGS_VERDICT_REPAIR_PATH var, when present, is the literal suffix (an
// empty value dials the bare endpoint — the Cloudflare run-route face),
// absent leaves the legacy /systemone append standing. LookupEnv, not
// Getenv: only presence can carry the empty case.
func verdictRequestURL(endpoint string) string {
	base := strings.TrimSuffix(endpoint, "/")
	if path, ok := os.LookupEnv(config.VerdictRepairPathEnv); ok {
		return base + path
	}
	return base + "/systemone"
}

// decodeVerdictAnswers is activities' decodeDecisionAnswers: either wire
// face — the legacy top-level answers map, or the Cloudflare Workers AI
// result envelope — read into the answers map. The top-level face wins
// when both appear; a body carrying neither fails.
func decodeVerdictAnswers(r io.Reader) (choice string, confidence float64, ok bool, err error) {
	var wire struct {
		Answers map[string]struct {
			Choice     string  `json:"choice"`
			Confidence float64 `json:"confidence"`
		} `json:"answers"`
		Result struct {
			Answers map[string]struct {
				Choice     string  `json:"choice"`
				Confidence float64 `json:"confidence"`
			} `json:"answers"`
		} `json:"result"`
	}
	if err := json.NewDecoder(r).Decode(&wire); err != nil {
		return "", 0, false, err
	}
	answers := wire.Answers
	if answers == nil {
		answers = wire.Result.Answers
	}
	if answers == nil {
		return "", 0, false, fmt.Errorf("no answers field in either the top-level or the result-envelope face")
	}
	answer, answered := answers[verdictQuestionKey]
	if !answered || !slices.Contains(verdictMarkers, answer.Choice) {
		return "", 0, false, fmt.Errorf("the answer is not a decision-capable verdict classification")
	}
	// The confidence's own gate, the classify path's: outside [0,1] — a
	// different scale, a misread field — is garbage like any other
	// malformed answer.
	if answer.Confidence < 0 || answer.Confidence > 1 {
		return "", 0, false, fmt.Errorf("the answer's confidence is outside [0,1] — not a decision-capable verdict classification")
	}
	return answer.Choice, answer.Confidence, true, nil
}

// verdictProbe dials the decision endpoint once with the smallest classify
// request — the exact request shape activities' ProbeDecisionEndpoint
// builds (the same resolved request path, the fixed probe state, the
// verdict question, the Bearer key when set) — and reports whether a
// decision-capable answer came back. live is true exactly on a 200 whose
// body decodes in either wire face; a refusal, transport failure, or
// malformed answer is not. A plain typed client, no retry, nothing stored.
func verdictProbe(ctx context.Context, client *http.Client, endpoint, model, key string) (live bool, status int, err error) {
	criteria, instructions, ok := verdictQuestionMirror()
	if !ok {
		return false, 0, fmt.Errorf("the verdict marker set has no description table entry")
	}
	reqBody, err := json.Marshal(map[string]any{
		"model": model,
		"state": decisionProbeState,
		"questions": map[string]any{
			verdictQuestionKey: map[string]any{
				"type":         "choice",
				"instructions": instructions,
				"criteria":     criteria,
			},
		},
	})
	if err != nil { // unreachable: map of marshalable values
		return false, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, verdictRequestURL(endpoint), bytes.NewReader(reqBody))
	if err != nil {
		return false, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, resp.StatusCode, fmt.Errorf("the endpoint refused the classify request")
	}
	_, _, ok, err = decodeVerdictAnswers(resp.Body)
	if err != nil {
		return false, resp.StatusCode, err
	}
	return true, resp.StatusCode, nil
}

// verdictQuotaCheck is the `verdict` format's check — binary per the
// maintainer's ruling: one smallest classify call (the ProbeDecisionEndpoint
// request shape) against the entry's stored url/model/key; a 200
// decision-capable answer persists valid, everything else invalid. The
// quota-state triple stays unknown (UQ7): the format has no usage
// percentage source, so the check never writes one — the row's carried
// unknown face stands. The verdict persists through the targeted
// SetKeyValidity (the whole-row write would revert a concurrent dry mark
// or quota refresh — none exists on the decision row, but the targeted
// shape is the store's rule for verdict-column writes). The decision entry
// is observational: the check records, it never disables or dries.
func (p *Pool) verdictQuotaCheck(k *ManagedKey) error {
	model := ""
	if len(k.Models) > 0 {
		model = k.Models[0] // the decision model rides the row's one-entry model list
	}
	if model == "" {
		return fmt.Errorf("metricsrelay: verdict check %s: no model stored — the decision entry names its one decision model in the models list", k.Alias)
	}
	k.QuotaUsedPercentage = -1 // the unknown face, never a struct-zero 0%
	live, _, perr := verdictProbe(context.Background(), p.client, k.URL, model, k.Key)
	now := p.now()
	k.Validity, k.ValidatedAt = "invalid", now
	if live {
		k.Validity = "valid"
	}
	if err := p.store.SetKeyValidity(k.Alias, k.Validity, k.ValidatedAt); err != nil {
		return err
	}
	_ = perr // the binary ruling: a dead or refusing endpoint reads invalid, not an error
	return nil
}

// serveVerdictReport is POST <relay>/verdict/report — the repair path's
// fire-and-forget report landing. One nullable report payload per consult
// (Q2): the outcome names itself, the status and duration ride only when a
// classify call was dialed (absent JSON fields store as the row's
// not-dialed faces). Like every ledger write: a failure answers the
// reporter, never blocks it — the reporter fails open regardless.
func (r *Relay) serveVerdictReport(w http.ResponseWriter, req *http.Request) {
	if r.ledger == nil {
		http.Error(w, "metricsrelay: no ledger wired", http.StatusServiceUnavailable)
		return
	}
	var body struct {
		Outcome    string `json:"outcome"`
		Status     *int   `json:"status"`
		DurationMS *int64 `json:"duration_ms"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, 1<<20)).Decode(&body); err != nil {
		http.Error(w, "metricsrelay: verdict report: "+err.Error(), http.StatusBadRequest)
		return
	}
	switch body.Outcome {
	case VerdictOutcomePromoted, VerdictOutcomeFailOpen, VerdictOutcomeOff:
	default:
		http.Error(w, "metricsrelay: verdict report: outcome must be promoted, fail-open, or off", http.StatusBadRequest)
		return
	}
	vc := VerdictCall{At: time.Now(), Outcome: body.Outcome, Status: 0, DurationMS: -1}
	if body.Status != nil {
		vc.Status = *body.Status
	}
	if body.DurationMS != nil && *body.DurationMS >= 0 {
		vc.DurationMS = *body.DurationMS
	}
	r.ledger.AppendVerdictCall(vc)
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte("{}"))
}
