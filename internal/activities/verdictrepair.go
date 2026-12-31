package activities

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/daedalus-garage/wings/internal/config"
	"github.com/daedalus-garage/wings/internal/metricsrelay"
)

// repairPromotionThreshold is the confidence a classification of APPROVED
// must reach before a marker-less round promotes to approval; below it —
// and for every other verdict — the round continues as changes-requested,
// annotated with the most-likely verdict and confidence. Mutation-checked
// in both directions: a classification at the threshold must promote, one
// below it must not.
const repairPromotionThreshold = 0.9

// repairTimeout bounds one decision-model classify call. A slower endpoint
// fails the repair and the round keeps the pre-repair marker-less behavior:
// the fail-open is the layer's contract, and the strike budget — not a
// retry loop — is its retry policy.
const repairTimeout = 60 * time.Second

// verdictReportTimeout bounds one usage-report POST — the report is
// observability and never rides the repair's own budget (fire-and-forget
// on its own goroutine, its failure invisible to the consult).
const verdictReportTimeout = 2 * time.Second

// classifyCall carries the dial facts the usage report needs: whether the
// classify call went out at all, the HTTP status it reached (0 when the
// dial never got an answer), and its latency.
type classifyCall struct {
	dialed   bool
	status   int
	duration time.Duration
}

// repairReviewVerdict is the NoVerdict repair: it asks the configured
// decision model (verdict_repair.url / model, key optional) to classify the
// reviewer's marker-less output into one of the four markers, annotates the
// result with the most-likely verdict and confidence, and — only for a
// high-confidence APPROVED — promotes the round to approval: the workflow's
// review() decides approval before its verdictless strike accounting, so a
// promoted round ends the loop exactly as a parsed approval would (streaks
// reset, no strike, no strike-budget park discarding the promotion).
// Everything else is fail-open: an unconfigured, budget-starved,
// unreachable, timed-out, or garbage-answering endpoint returns the result
// untouched, byte-identical to the pre-repair behavior (changes-requested,
// whole output as comments, counted by the workflow's verdictless strike
// budget exactly as before — the repair outcome never touches strike
// accounting; only the workflow counts strikes).
func repairReviewVerdict(ctx context.Context, result ReviewResult) ReviewResult {
	logger := activityLogger(ctx)
	if !repairConfigured() {
		// The layer is off (verdict_repair unset): marker-less rounds keep
		// the pre-repair behavior, silently — an off toggle is not a
		// failure worth a log line on every marker-less round. The state
		// still travels typed on the result, so the park note can name the
		// real cause — a repair layer that never ran — instead of leaving
		// the reader to blame a classifier that was never invoked.
		result.RepairState = "off"
		// The consult still files its usage report — the off bucket is the
		// Decision row's outcome mix's third member (Q2), a repair
		// consultation that dialed nothing. Never blocks: the report is
		// dropped wholesale when no relay is staged.
		reportVerdictUsage(metricsrelay.VerdictOutcomeOff, classifyCall{})
		return result
	}
	verdict, confidence, ok, call := classifyReviewVerdictCall(ctx, result.Comments)
	// The consult's outcome (Q2's mix): the promoted bucket is the
	// high-confidence APPROVED answer — the same condition the promotion
	// below applies — and everything else that ran is the fail-open: a
	// refused, timed-out, garbage, or below-threshold classification keeps
	// the round's pre-repair behavior. One report per consult, its call
	// facts only when the dial went out.
	outcome := metricsrelay.VerdictOutcomeFailOpen
	if ok && verdict == "APPROVED" && confidence >= repairPromotionThreshold {
		outcome = metricsrelay.VerdictOutcomePromoted
	}
	reportVerdictUsage(outcome, call)
	if !ok {
		logger.Warn("Verdict repair could not classify the marker-less review; keeping it as changes-requested",
			"Verdict", "", "Confidence", 0.0, "Repaired", false)
		result.RepairState = "failed"
		return result
	}
	// The model is recorded only on the classified path: the grade card's
	// models roster reads it to decide whether the verdict-repair entry
	// belongs on the card (the actually-used rule — a repair that never
	// answered names no model), and every fail-open outcome above leaves
	// the field empty so configured-but-unanswered never reads as used.
	result.RepairModel = os.Getenv(config.VerdictRepairModelEnv)
	result.LikelyVerdict = verdict
	result.LikelyConfidence = confidence
	repaired := verdict == "APPROVED" && confidence >= repairPromotionThreshold
	if repaired {
		result.Approved = true
	}
	logger.Info("Verdict repair classified the marker-less review",
		"Verdict", verdict, "Confidence", confidence, "Repaired", repaired)
	return result
}

// repairConfigured reports whether the decision endpoint is configured —
// both the URL and the model name must be set (the key is optional). Off
// means the repair layer never runs.
func repairConfigured() bool {
	return os.Getenv(config.VerdictRepairURLEnv) != "" && os.Getenv(config.VerdictRepairModelEnv) != ""
}

// systemoneQuestion is one named entry of the decision request's questions
// field map. A choice question names its answer set in criteria — option
// key to description, 2–26 entries (the endpoint rejects anything else).
type systemoneQuestion struct {
	Type         string            `json:"type"`
	Instructions string            `json:"instructions"`
	Criteria     map[string]string `json:"criteria"`
}

// systemoneRequest is the decision endpoint's whole request body: the model
// name, one state carried as data (never instructions), and a named
// question map — no positional fields, no generation parameters (the
// answer is scored by the pointer head, not generated).
type systemoneRequest struct {
	Model     string                       `json:"model"`
	State     string                       `json:"state"`
	Questions map[string]systemoneQuestion `json:"questions"`
}

// systemoneAnswer is one question's answer: the chosen criteria key with
// the full score distribution and the confidence in the choice.
type systemoneAnswer struct {
	Type          string             `json:"type"`
	Choice        string             `json:"choice"`
	Probabilities map[string]float64 `json:"probabilities"`
	Confidence    float64            `json:"confidence"`
}

// verdictQuestionKey is the named questions-map key of the review verdict
// question — the same name on the request and the answers lookup.
const verdictQuestionKey = "verdict"

// decisionRequestURL joins the endpoint base with the request path: the
// WINGS_VERDICT_REPAIR_PATH var, when present, is the literal suffix —
// an empty value dials the bare endpoint verbatim (the Cloudflare Workers
// AI run-route face) — while absent leaves the legacy /systemone append
// standing. LookupEnv, not Getenv: only presence can carry the empty case.
func decisionRequestURL(endpoint string) string {
	base := strings.TrimSuffix(endpoint, "/")
	if path, ok := os.LookupEnv(config.VerdictRepairPathEnv); ok {
		return base + path
	}
	return base + "/systemone"
}

// decodeDecisionAnswers reads a classify response body in either wire face
// — the legacy top-level answers map, or the Cloudflare Workers AI
// envelope, which wraps the same answers inside a result object — and
// returns the answers map from whichever face carried it. The top-level
// face wins when both appear; a body carrying neither (undecodable, or an
// envelope without answers) fails, and every caller treats that as its own
// fail-open.
func decodeDecisionAnswers(r io.Reader) (map[string]systemoneAnswer, error) {
	var wire struct {
		Answers map[string]systemoneAnswer `json:"answers"`
		Result  struct {
			Answers map[string]systemoneAnswer `json:"answers"`
		} `json:"result"`
	}
	if err := json.NewDecoder(r).Decode(&wire); err != nil {
		return nil, err
	}
	if wire.Answers != nil {
		return wire.Answers, nil
	}
	if wire.Result.Answers != nil {
		return wire.Result.Answers, nil
	}
	return nil, fmt.Errorf("no answers field in either the top-level or the result-envelope face")
}

// verdictDescriptions anchor each marker's semantics in the decision
// question's criteria. Keyed by marker and iterated under verdictMarkers,
// so the choice set cannot drift from the set the verdict parser
// exact-matches — a marker added to verdictMarkers without an entry here
// fails the classify open like any other malformed answer, never an empty
// criterion: add both together.
var verdictDescriptions = map[string]string{
	"APPROVED":          "the review accepts the change as-is",
	"CHANGES_REQUESTED": "the review asks for changes or lists findings to address",
	"NEEDS_MAINTAINER":  "the review halts for maintainer input (the task cannot be completed as stated)",
	"REBUILD":           "the review asks for an implementation change rather than a test change",
}

// classifyReviewVerdict is the classify dial's call-fact-less face: the
// verdict/confidence/ok triple, without the usage report's dial facts —
// the shape callers that only classify through.
func classifyReviewVerdict(ctx context.Context, review string) (verdict string, confidence float64, ok bool) {
	verdict, confidence, ok, _ = classifyReviewVerdictCall(ctx, review)
	return verdict, confidence, ok
}

// classifyReviewVerdictCall dials the decision endpoint with one
// classify-only request — the decision model's native systemone contract
// (POST <url> plus the request path resolved from the staged
// WINGS_VERDICT_REPAIR_PATH suffix, the default /systemone when the var is
// absent; the OpenAI-compat chat paths reject decision-capable models, so
// no chat-completions fallback exists): state carries the marker-less
// review as data, and the named "verdict" choice question offers the four
// markers as criteria, making the answer the pointer head's scored choice
// rather than generated text. A plain typed HTTP client in the activity
// path: no tools, no session, no jail, no streaming. It returns the
// most-likely marker, the classifier's confidence in it, and ok — false on
// any unconfigured, budget-starved, unreachable, timed-out, or
// unparseable outcome (the caller's fail-open). Never retried. The fourth
// return carries the dial facts the usage report files: dialed stays false
// on every pre-dial skip, status stays 0 when the dial never reached an
// HTTP answer.
func classifyReviewVerdictCall(ctx context.Context, review string) (verdict string, confidence float64, ok bool, call classifyCall) {
	endpoint, model := os.Getenv(config.VerdictRepairURLEnv), os.Getenv(config.VerdictRepairModelEnv)
	if endpoint == "" || model == "" {
		return "", 0, false, classifyCall{}
	}
	// The call rides the review activity's remaining StartToClose budget —
	// the same budget the jailed reviewer round just consumed. A round that
	// brushed that ceiling leaves less than the call needs, and dialing
	// anyway would fail the whole activity at StartToClose, destroying the
	// round (comments, session, annotation) instead of degrading to the
	// pre-repair behavior. Skip unless the full call fits — the same
	// headroom discipline as the fallback retry, and the documented
	// fail-open for a slow endpoint.
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < repairTimeout {
		return "", 0, false, classifyCall{}
	}
	// The question is the marker set itself — verdictMarkers is the single
	// source, so the choice keys cannot drift from the parser's set.
	question, ok := verdictQuestion()
	if !ok {
		return "", 0, false, classifyCall{}
	}
	reqBody, err := json.Marshal(systemoneRequest{
		Model:     model,
		State:     review,
		Questions: map[string]systemoneQuestion{verdictQuestionKey: question},
	})
	if err != nil { // unreachable: struct of marshalable values
		return "", 0, false, classifyCall{}
	}
	callCtx, cancel := context.WithTimeout(ctx, repairTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodPost,
		decisionRequestURL(endpoint), bytes.NewReader(reqBody))
	if err != nil {
		return "", 0, false, classifyCall{}
	}
	req.Header.Set("Content-Type", "application/json")
	if key := os.Getenv(config.VerdictRepairKeyEnv); key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	start := time.Now()
	resp, err := http.DefaultClient.Do(req)
	call = classifyCall{dialed: true, duration: time.Since(start)}
	if err != nil {
		return "", 0, false, call
	}
	defer resp.Body.Close()
	call.status = resp.StatusCode
	if resp.StatusCode != http.StatusOK {
		return "", 0, false, call
	}
	answers, err := decodeDecisionAnswers(resp.Body)
	if err != nil {
		return "", 0, false, call
	}
	answer, answered := answers[verdictQuestionKey]
	if !answered || !slices.Contains(verdictMarkers, answer.Choice) {
		return "", 0, false, call
	}
	// A confidence outside [0,1] — a different scale, a misread field — is
	// garbage like any other malformed answer: fail open rather than let a
	// rescaled number impersonate certainty.
	if answer.Confidence < 0 || answer.Confidence > 1 {
		return "", 0, false, call
	}
	return answer.Choice, answer.Confidence, true, call
}

// reportVerdictUsage files the consult's one fire-and-forget usage report
// with the metrics relay (the verdict parity task, design decision 5): the
// outcome is the consult's, the call facts ride only when a classify call
// was dialed. The relay root is derived from the staged relay env roots —
// the same vars the per-round staging reads, exported bare
// (http://127.0.0.1:<port>) at worker boot — by replacing the path with
// the report endpoint, the derivation the status probe already uses.
// Absent, unparsable, or dead, the report is silently dropped on its own
// goroutine: a dead or absent relay never blocks or fails a repair — the
// fail-open contract covers its telemetry too.
func reportVerdictUsage(outcome string, call classifyCall) {
	root := ""
	for _, env := range []string{config.MetricsRelayAnthropicEnv, config.MetricsRelayOpenAIEnv} {
		raw := envLookup(os.Environ(), env)
		if raw == "" {
			continue
		}
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" {
			continue
		}
		u.Path = metricsrelay.PathVerdictReport
		u.RawQuery, u.Fragment, u.User = "", "", nil
		root = u.String()
		break
	}
	if root == "" {
		return
	}
	payload := struct {
		Outcome    string `json:"outcome"`
		Status     *int   `json:"status,omitempty"`
		DurationMS *int64 `json:"duration_ms,omitempty"`
	}{Outcome: outcome}
	if call.dialed {
		status := call.status
		ms := call.duration.Milliseconds()
		payload.Status, payload.DurationMS = &status, &ms
	}
	body, err := json.Marshal(payload)
	if err != nil { // unreachable: struct of marshalable values
		return
	}
	req, err := http.NewRequest(http.MethodPost, root, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	go func() {
		client := &http.Client{Timeout: verdictReportTimeout}
		resp, err := client.Do(req)
		if err == nil {
			resp.Body.Close()
		}
	}()
}

// verdictQuestion builds the named verdict choice question from the
// marker set — the one request the classify call and the dash's probe
// (ProbeDecisionEndpoint) both carry, so the criteria cannot drift from
// the parser's set. ok is false when a marker lacks its description
// entry (the same fail-open the classify path answers).
func verdictQuestion() (systemoneQuestion, bool) {
	criteria := make(map[string]string, len(verdictMarkers))
	for _, marker := range verdictMarkers {
		desc, known := verdictDescriptions[marker]
		if !known {
			return systemoneQuestion{}, false
		}
		criteria[marker] = desc
	}
	return systemoneQuestion{
		Type:         "choice",
		Instructions: "Which final review verdict does this review round support?",
		Criteria:     criteria,
	}, true
}

// decisionProbeTimeout bounds the probe call — shorter than the repair
// call's budget: the probe is an operator-waiting check, not a round
// riding an activity deadline.
const decisionProbeTimeout = 15 * time.Second

// decisionProbeState is the probe request's state: a fixed string, never
// review content — the probe certifies the endpoint's contract, not any
// classification it would produce for a real review.
const decisionProbeState = "probe — one live check of the decision endpoint"

// DecisionProbe is ProbeDecisionEndpoint's answer — the dash's Decision
// API form's probe verdict (D10). Status carries the HTTP status when a
// response arrived; Err names any refusal, transport failure, or
// malformed answer; Live is true exactly when a decision-capable
// classification came back. Nothing is persisted and the endpoint triple
// is caller-supplied — only the request path resolves environmentally,
// from the staged WINGS_VERDICT_REPAIR_PATH var under the same
// presence rule the repair call rides (absent → the /systemone default).
type DecisionProbe struct {
	Live   bool
	Status int
	Err    string
}

// ProbeDecisionEndpoint dials the decision endpoint once with the
// smallest classify request — the same systemone contract the repair
// call rides (POST <url> plus the same resolved request path), the
// fixed probe state, and the verdict question — and reports whether a
// decision-capable answer came back. The dash's probe button's one call
// (D10), verification before save: a plain typed client, no retry,
// nothing stored.
func ProbeDecisionEndpoint(ctx context.Context, endpoint, model, key string) DecisionProbe {
	out := DecisionProbe{}
	if endpoint == "" || model == "" {
		out.Err = "url and model are required — the repair layer's own on-rule"
		return out
	}
	question, ok := verdictQuestion()
	if !ok {
		out.Err = "the verdict marker set has no description table entry"
		return out
	}
	reqBody, err := json.Marshal(systemoneRequest{
		Model:     model,
		State:     decisionProbeState,
		Questions: map[string]systemoneQuestion{verdictQuestionKey: question},
	})
	if err != nil { // unreachable: struct of marshalable values
		out.Err = err.Error()
		return out
	}
	callCtx, cancel := context.WithTimeout(ctx, decisionProbeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodPost,
		decisionRequestURL(endpoint), bytes.NewReader(reqBody))
	if err != nil {
		out.Err = err.Error()
		return out
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		out.Err = err.Error()
		return out
	}
	defer resp.Body.Close()
	out.Status = resp.StatusCode
	if resp.StatusCode != http.StatusOK {
		out.Err = "the endpoint refused the classify request"
		return out
	}
	answers, err := decodeDecisionAnswers(resp.Body)
	if err != nil {
		out.Err = "answer unreadable: " + err.Error()
		return out
	}
	answer, answered := answers[verdictQuestionKey]
	if !answered || !slices.Contains(verdictMarkers, answer.Choice) {
		out.Err = "the answer is not a decision-capable verdict classification"
		return out
	}
	// The confidence's own gate, the classify path's: outside [0,1] — a
	// different scale, a misread field — is garbage like any other
	// malformed answer. The probe certifies the contract the repair call
	// parses; an answer the repair would refuse may not pass green.
	if answer.Confidence < 0 || answer.Confidence > 1 {
		out.Err = "the answer's confidence is outside [0,1] — not a decision-capable verdict classification"
		return out
	}
	out.Live = true
	return out
}
