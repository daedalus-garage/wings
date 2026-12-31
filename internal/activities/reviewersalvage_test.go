package activities

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/daedalus-garage/wings/internal/config"
)

// reviewerNoDeliveryRounds is a hands reviewer ride whose frames carry one
// prose turn as a text event and die on a terminal failed event of class
// "no-delivery" — the same shape TestHandsRoundNoDeliveryKillClassifies
// pins, with the review prose in the text event. An empty prose drops the
// text event entirely: the kill ships bare (no salvage envelope), the
// shape a round killed before any turn crosses with.
func reviewerNoDeliveryRounds(prose string) []handsServeStep {
	steps := []handsServeStep{serveStarted(0, "conv-2a8464029e36").step()}
	if prose != "" {
		steps = append(steps, serveText(1, prose).step())
	}
	steps = append(steps, serveFailed(2, "no-delivery", "2 turns with no delivery tool call").step())
	return steps
}

// salvageReviewerRound stages RunJailedReviewerActivity for a hands ride
// killed on the deliver contract: the serving-provider env from the
// kill-classification pins, the git stub the diff and digest collections
// share, and the worktree daemon stub playing the kill frames. The prose
// rides one text event (handsStrandedText takes the last event, never a
// concatenation).
func salvageReviewerRound(t *testing.T, prose string) {
	t.Helper()
	handsNoDeliveryRoundEnv(t)
	newStubLog(t)
	stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
	stubHandsServeDaemon(t, handsServeScriptOf(round(reviewerNoDeliveryRounds(prose)...)))
}

// salvageReviewerWorktree is the short-path worktree the salvage cases
// drive — short because the daemon's socket nests four dirs under it and
// a unix socket path dies past the 108-byte sun_path limit — with the
// daemon's stop armed for the test's end.
func salvageReviewerWorktree(t *testing.T) string {
	t.Helper()
	wt := shortGitRepo(t)
	t.Cleanup(func() { StopHandsServeDaemon(wt) })
	return wt
}

// salvageReviewerInput is the review input every salvage case drives.
func salvageReviewerInput(worktree string) ReviewInput {
	return ReviewInput{WorktreePath: worktree, Focus: "the implementation", Role: RoleDevReview}
}

// assertSalvageEnvelopeCarried pins the preserved-error contract the park
// reason depends on: the activity's returned error still carries both
// envelope markers, so the park keeps the stranded prose for the maintainer.
func assertSalvageEnvelopeCarried(t *testing.T, err error) {
	t.Helper()
	for _, want := range []string{noDeliveryCaptureBegin, noDeliveryCaptureEnd} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q should contain %q — the park reason must keep the stranded prose", err.Error(), want)
		}
	}
}

// reviewerDeliveryInvalidRounds is a hands reviewer ride killed on the
// deliver contract's schema-refusal face — the live 2026-11-30 shape: the
// complete review rides the refused deliver tool call's args.content (the
// delivery the contract rejected, its files_changed a string where the
// schema wants an array — the field that triggered the class), the last
// text event is bare whitespace, and the terminal failed event carries
// class "delivery-invalid". Empty content keeps the deliver call off the
// stream: the kill ships bare.
func reviewerDeliveryInvalidRounds(content string) []handsServeStep {
	steps := []handsServeStep{serveStarted(0, "conv-2a8464029e36").step()}
	if content != "" {
		steps = append(steps, serveEvent(`{"round_id":"r-1","seq":1,"kind":"tool_call","payload":{"call":{"id":"call_04012700","name":"deliver","args":{"summary":"Plan review complete","files_changed":"","content":`+strconv.Quote(content)+`}}}}`).step())
	}
	steps = append(steps,
		serveText(2, "\n\n").step(),
		serveFailed(3, "delivery-invalid", "the delivery violates the schema again: payload.files_changed is not a array").step())
	return steps
}

// salvageDeliveryInvalidReviewerRound stages RunJailedReviewerActivity for
// a hands ride killed on the schema-refusal face: the same scaffolding
// salvageReviewerRound stages, with the refused deliver call carrying the
// review instead of a text event.
func salvageDeliveryInvalidReviewerRound(t *testing.T, content string) {
	t.Helper()
	handsNoDeliveryRoundEnv(t)
	newStubLog(t)
	stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
	stubHandsServeDaemon(t, handsServeScriptOf(round(reviewerDeliveryInvalidRounds(content)...)))
}

// TestRunJailedReviewerActivityDeliveryInvalidSalvage pins the end-to-end
// recovery on the live 2026-11-30 kill shape: a reviewer round whose
// refused deliver call carries the complete review ending in a bare
// CHANGES_REQUESTED marker, whose last text event is bare whitespace, and
// whose terminal failed event declares class "delivery-invalid" returns
// the synthetic verdict parsed from the marker — the capture is exactly
// the deliver content the contract rejected, the blank text event never
// blanks it, and the marker parse needs no classify endpoint call.
func TestRunJailedReviewerActivityDeliveryInvalidSalvage(t *testing.T) {
	salvageDeliveryInvalidReviewerRound(t,
		"# Plan Review\n\nthe adder overflows on large inputs\n\nCHANGES_REQUESTED")
	cs := newClassifyServer(t, "APPROVED", 0.99)
	armVerdictRepair(t, cs, "")

	res, err := RunJailedReviewerActivity(context.Background(), salvageReviewerInput(salvageReviewerWorktree(t)))
	if err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}
	if res.Approved || res.NeedsMaintainer || res.Rebuild {
		t.Errorf("verdict = %+v, want the parsed CHANGES_REQUESTED (no lifecycle flag)", res)
	}
	if res.NoVerdict {
		t.Error("NoVerdict = true, want the marker parse")
	}
	if res.Comments != "# Plan Review\n\nthe adder overflows on large inputs" {
		t.Errorf("Comments = %q, want the refused deliver content above the marker line", res.Comments)
	}
	if res.LikelyVerdict != "" || res.LikelyConfidence != 0 {
		t.Errorf("annotation = %q %.2f, want zero — the parse alone decided", res.LikelyVerdict, res.LikelyConfidence)
	}
	if res.SessionID != "" || (res.Usage != Usage{}) || res.Thinking != "" || res.DiffDigest != "" {
		t.Errorf("synthetic fields = session %q usage %+v thinking %q digest %q, want all zero — no round ran to completion",
			res.SessionID, res.Usage, res.Thinking, res.DiffDigest)
	}
	if got := cs.count(); got != 0 {
		t.Errorf("decision endpoint dialed %d times, want 0 — a parsed capture needs no classify call", got)
	}
}

// TestRunJailedReviewerActivityNoDeliverySalvage pins the reviewer seat's
// salvage hook: a no-delivery kill whose envelope carries a complete review
// is judged with the exact pipeline a completed round gets — parseReviewVerdict
// first (a capture ending in a marker parses with no endpoint call), then
// repairReviewVerdict on a NoVerdict parse (same classify-only call, same
// promotion rule, same annotation fields) — and returned as a synthetic
// result with SessionID, Usage, Thinking, and DiffDigest zero. Every
// fail-open outcome — a bare kill (no envelope), an unconfigured endpoint,
// a failing or garbage-answering classify, a budget-starved context —
// returns the original error unchanged, wrapped exactly as before, and the
// envelope-present failures keep both markers in the message so the park
// reason keeps the stranded prose. The repair-classified results keep
// NoVerdict set: the synthetic round must count against the workflow's
// verdictless strike budget (the loop bound — a prose-never-parses reviewer
// parks in three), which the accounting counts only on a NoVerdict round,
// exactly like a completed marker-less round.
func TestRunJailedReviewerActivityNoDeliverySalvage(t *testing.T) {
	markerProse := "the adder overflows on large inputs\n\nCHANGES_REQUESTED"
	markerlessProse := "the adder overflows on large inputs and the tests never exercise it"

	t.Run("a capture ending in a marker parses without the endpoint", func(t *testing.T) {
		salvageReviewerRound(t, markerProse)
		cs := newClassifyServer(t, "APPROVED", 0.99)
		armVerdictRepair(t, cs, "")

		res, err := RunJailedReviewerActivity(context.Background(), salvageReviewerInput(salvageReviewerWorktree(t)))
		if err != nil {
			t.Fatalf("RunJailedReviewerActivity: %v", err)
		}
		if res.Approved || res.NeedsMaintainer || res.Rebuild {
			t.Errorf("verdict = %+v, want the parsed CHANGES_REQUESTED (no lifecycle flag)", res)
		}
		if res.NoVerdict {
			t.Error("NoVerdict = true, want the marker parse")
		}
		if res.Comments != "the adder overflows on large inputs" {
			t.Errorf("Comments = %q, want everything above the marker line", res.Comments)
		}
		if res.LikelyVerdict != "" || res.LikelyConfidence != 0 {
			t.Errorf("annotation = %q %.2f, want zero — the parse alone decided", res.LikelyVerdict, res.LikelyConfidence)
		}
		if res.SessionID != "" || (res.Usage != Usage{}) || res.Thinking != "" || res.DiffDigest != "" {
			t.Errorf("synthetic fields = session %q usage %+v thinking %q digest %q, want all zero — no round ran to completion",
				res.SessionID, res.Usage, res.Thinking, res.DiffDigest)
		}
		if got := cs.count(); got != 0 {
			t.Errorf("decision endpoint dialed %d times, want 0 — a parsed capture needs no classify call", got)
		}
	})

	t.Run("a marker-less capture classifies as changes-requested", func(t *testing.T) {
		salvageReviewerRound(t, markerlessProse)
		cs := newClassifyServer(t, "CHANGES_REQUESTED", 0.8)
		armVerdictRepair(t, cs, "")

		res, err := RunJailedReviewerActivity(context.Background(), salvageReviewerInput(salvageReviewerWorktree(t)))
		if err != nil {
			t.Fatalf("RunJailedReviewerActivity: %v", err)
		}
		if res.Approved || res.NeedsMaintainer || res.Rebuild {
			t.Errorf("verdict = %+v, want a changes-requested round with nothing routed", res)
		}
		if res.LikelyVerdict != "CHANGES_REQUESTED" || res.LikelyConfidence != 0.8 {
			t.Errorf("annotation = %q %.2f, want the classify answer riding verbatim", res.LikelyVerdict, res.LikelyConfidence)
		}
		if !res.NoVerdict {
			t.Error("NoVerdict = false, want the flag kept — the synthetic round must count against the verdictless strike budget")
		}
		if res.Comments != markerlessProse {
			t.Errorf("Comments = %q, want the whole stranded prose", res.Comments)
		}
		if got := cs.count(); got != 1 {
			t.Errorf("decision endpoint dialed %d times, want 1", got)
		}
	})

	t.Run("a high-confidence approval promotes", func(t *testing.T) {
		salvageReviewerRound(t, markerlessProse)
		cs := newClassifyServer(t, "APPROVED", 0.95)
		armVerdictRepair(t, cs, "")

		res, err := RunJailedReviewerActivity(context.Background(), salvageReviewerInput(salvageReviewerWorktree(t)))
		if err != nil {
			t.Fatalf("RunJailedReviewerActivity: %v", err)
		}
		if !res.Approved {
			t.Errorf("Approved = false with annotation %q %.2f, want the promotion (threshold met)", res.LikelyVerdict, res.LikelyConfidence)
		}
	})

	t.Run("a repair-classified maintainer halt annotates without routing", func(t *testing.T) {
		salvageReviewerRound(t, markerlessProse)
		cs := newClassifyServer(t, "NEEDS_MAINTAINER", 0.95)
		armVerdictRepair(t, cs, "")

		res, err := RunJailedReviewerActivity(context.Background(), salvageReviewerInput(salvageReviewerWorktree(t)))
		if err != nil {
			t.Fatalf("RunJailedReviewerActivity: %v", err)
		}
		if res.NeedsMaintainer || res.Approved {
			t.Errorf("verdict = %+v, want the annotation to stay an annotation — a repair-classified NEEDS_MAINTAINER never routes", res)
		}
		if res.LikelyVerdict != "NEEDS_MAINTAINER" || res.LikelyConfidence != 0.95 {
			t.Errorf("annotation = %q %.2f, want the classify answer riding verbatim", res.LikelyVerdict, res.LikelyConfidence)
		}
	})

	t.Run("a bare kill keeps the error", func(t *testing.T) {
		salvageReviewerRound(t, "")
		cs := newClassifyServer(t, "APPROVED", 0.99)
		armVerdictRepair(t, cs, "")

		_, err := RunJailedReviewerActivity(context.Background(), salvageReviewerInput(salvageReviewerWorktree(t)))
		if !errors.Is(err, ErrAgentNoDelivery) {
			t.Fatalf("error = %v, want ErrAgentNoDelivery preserved", err)
		}
		if !strings.Contains(err.Error(), "review run: ") {
			t.Errorf("error %q should keep the review run wrap — the preserved path is byte-identical", err.Error())
		}
		if strings.Contains(err.Error(), noDeliveryCaptureBegin) {
			t.Errorf("error %q carries an envelope, want the bare kill", err.Error())
		}
		if got := cs.count(); got != 0 {
			t.Errorf("decision endpoint dialed %d times, want 0 — nothing to salvage, no classify call", got)
		}
	})

	t.Run("an unconfigured repair keeps the error", func(t *testing.T) {
		salvageReviewerRound(t, markerlessProse)
		t.Setenv(config.VerdictRepairURLEnv, "")
		t.Setenv(config.VerdictRepairModelEnv, "")

		_, err := RunJailedReviewerActivity(context.Background(), salvageReviewerInput(salvageReviewerWorktree(t)))
		if !errors.Is(err, ErrAgentNoDelivery) {
			t.Fatalf("error = %v, want ErrAgentNoDelivery preserved", err)
		}
		assertSalvageEnvelopeCarried(t, err)
	})

	t.Run("a failing classify keeps the error", func(t *testing.T) {
		t.Run("HTTP 500", func(t *testing.T) {
			salvageReviewerRound(t, markerlessProse)
			cs := newClassifyServer(t, "APPROVED", 0.99)
			cs.status = http.StatusInternalServerError
			armVerdictRepair(t, cs, "")

			_, err := RunJailedReviewerActivity(context.Background(), salvageReviewerInput(salvageReviewerWorktree(t)))
			if !errors.Is(err, ErrAgentNoDelivery) {
				t.Fatalf("error = %v, want ErrAgentNoDelivery preserved", err)
			}
			assertSalvageEnvelopeCarried(t, err)
			if got := cs.count(); got != 1 {
				t.Errorf("decision endpoint dialed %d times, want 1 — the classify ran and failed open", got)
			}
		})

		t.Run("confidence out of range", func(t *testing.T) {
			salvageReviewerRound(t, markerlessProse)
			cs := newClassifyServer(t, "APPROVED", 1.5)
			armVerdictRepair(t, cs, "")

			_, err := RunJailedReviewerActivity(context.Background(), salvageReviewerInput(salvageReviewerWorktree(t)))
			if !errors.Is(err, ErrAgentNoDelivery) {
				t.Fatalf("error = %v, want ErrAgentNoDelivery preserved", err)
			}
			assertSalvageEnvelopeCarried(t, err)
			if got := cs.count(); got != 1 {
				t.Errorf("decision endpoint dialed %d times, want 1 — the classify ran and failed open", got)
			}
		})
	})

	t.Run("a budget-starved context keeps the error", func(t *testing.T) {
		salvageReviewerRound(t, markerlessProse)
		cs := newClassifyServer(t, "APPROVED", 0.99)
		armVerdictRepair(t, cs, "")
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		_, err := RunJailedReviewerActivity(ctx, salvageReviewerInput(salvageReviewerWorktree(t)))
		if !errors.Is(err, ErrAgentNoDelivery) {
			t.Fatalf("error = %v, want ErrAgentNoDelivery preserved", err)
		}
		assertSalvageEnvelopeCarried(t, err)
		if got := cs.count(); got != 0 {
			t.Errorf("decision endpoint dialed %d times, want 0 — the headroom rule skips the call", got)
		}
	})
}

// rideEvent builds one turn-level hands frame (text, usage, tool_call —
// the shapes the stranded-capture salvage walks) for a scripted daemon ride.
func rideEvent(seq int, kind string, set func(*handsEvent)) serveEvent {
	e := handsEvent{RoundID: "conv-2a8464029e36", Seq: seq, Kind: kind}
	set(&e)
	b, err := json.Marshal(e)
	if err != nil {
		panic(fmt.Sprintf("marshal ride event: %v", err))
	}
	return serveEvent(string(b))
}

func rideText(seq int, text string) serveEvent {
	return rideEvent(seq, "text", func(e *handsEvent) { e.Payload.Text = text })
}

func rideUsage(seq int, in, out int64) serveEvent {
	return rideEvent(seq, "usage", func(e *handsEvent) {
		e.Payload.InputTokens = in
		e.Payload.OutputTokens = out
	})
}

// reviewerNoDeliveryRoundsEvents is reviewerNoDeliveryRounds for a ride
// whose frames carry several turn-level events instead of one prose turn:
// coherent text, a usage frame at the output ceiling, and the degenerate
// clamp-tail prose a no-delivery watchdog strands in the stream.
func reviewerNoDeliveryRoundsEvents(events ...serveEvent) []handsServeStep {
	steps := []handsServeStep{serveStarted(0, "conv-2a8464029e36").step()}
	for _, e := range events {
		steps = append(steps, e.step())
	}
	steps = append(steps, serveFailed(len(events)+1, "no-delivery", "2 turns with no delivery tool call").step())
	return steps
}

// salvageReviewerRoundEvents stages RunJailedReviewerActivity for a hands
// ride killed on the no-delivery watchdog with the given turn-level frames.
func salvageReviewerRoundEvents(t *testing.T, events ...serveEvent) {
	t.Helper()
	handsNoDeliveryRoundEnv(t)
	newStubLog(t)
	stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
	stubHandsServeDaemon(t, handsServeScriptOf(round(reviewerNoDeliveryRoundsEvents(events...)...)))
}

const degenerateTail = "lorem lorem lorem lorem lorem lorem lorem lorem lorem lorem "

// TestRunJailedReviewerActivityNoDeliveryCaptureRidesWhole pins Item A end
// to end since the no-cropping ruling: a no-delivery kill whose capture is
// coherent text followed by a usage frame at the output ceiling and a
// degenerate clamp tail is salvaged whole — the last substantive text wins,
// so the classify input and Comments are the stranded tail itself, never a
// tail-onset truncation of it, and the round is judged from it.
func TestRunJailedReviewerActivityNoDeliveryCaptureRidesWhole(t *testing.T) {
	salvageReviewerRoundEvents(t,
		rideText(1, "the adder overflows on large inputs\nand the suite never covers the overflow path"),
		rideUsage(2, 15114, handsDefaultMaxOutTokens),
		rideText(3, degenerateTail),
	)
	cs := newClassifyServer(t, "CHANGES_REQUESTED", 0.8)
	armVerdictRepair(t, cs, "")

	res, err := RunJailedReviewerActivity(context.Background(), salvageReviewerInput(salvageReviewerWorktree(t)))
	if err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}
	if res.Approved || res.NeedsMaintainer || res.Rebuild {
		t.Errorf("verdict = %+v, want changes-requested from the whole capture", res)
	}
	if !res.NoVerdict {
		t.Error("NoVerdict = false, want the flag kept — the salvage round counts against the verdictless strike budget")
	}
	if res.LikelyVerdict != "CHANGES_REQUESTED" || res.LikelyConfidence != 0.8 {
		t.Errorf("annotation = %q %.2f, want the classify answer riding verbatim", res.LikelyVerdict, res.LikelyConfidence)
	}
	want := strings.TrimSpace(degenerateTail)
	if res.Comments != want {
		t.Errorf("Comments = %q, want the whole stranded capture (the clamp tail rides, nothing is cut)", res.Comments)
	}
	if got := cs.count(); got != 1 {
		t.Errorf("decision endpoint dialed %d times, want 1", got)
	}
	if got := cs.last().state; got != want {
		t.Errorf("classify input = %q, want the whole stranded capture — the tail rides to the endpoint uncropped", got)
	}
	if res.SessionID != "" || (res.Usage != Usage{}) || res.Thinking != "" || res.DiffDigest != "" {
		t.Errorf("synthetic fields = session %q usage %+v thinking %q digest %q, want all zero — no round ran to completion",
			res.SessionID, res.Usage, res.Thinking, res.DiffDigest)
	}
}

// TestRunJailedReviewerActivityNoDeliveryDegenerateTailSalvages pins that a
// clamp opening before any substantive text no longer starves the salvage:
// the degenerate clamp tail that follows is itself substantive text, so the
// stranded capture is that tail whole — the salvage envelope is built, the
// classify runs on it, and its verdict rides — instead of the bare kill the
// old tail-onset truncation produced.
func TestRunJailedReviewerActivityNoDeliveryDegenerateTailSalvages(t *testing.T) {
	salvageReviewerRoundEvents(t,
		rideUsage(1, 15114, handsDefaultMaxOutTokens),
		rideText(2, degenerateTail),
	)
	cs := newClassifyServer(t, "APPROVED", 0.99)
	armVerdictRepair(t, cs, "")

	res, err := RunJailedReviewerActivity(context.Background(), salvageReviewerInput(salvageReviewerWorktree(t)))
	if err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v — the stranded tail is a capture; the salvage must run", err)
	}
	if !res.Approved {
		t.Errorf("Approved = false with annotation %q %.2f, want the promotion (threshold met)", res.LikelyVerdict, res.LikelyConfidence)
	}
	if !res.NoVerdict {
		t.Error("NoVerdict = false, want the flag kept — a repair-promoted round still counts against the strike budget")
	}
	if res.LikelyVerdict != "APPROVED" || res.LikelyConfidence != 0.99 {
		t.Errorf("annotation = %q %.2f, want the classify answer riding verbatim", res.LikelyVerdict, res.LikelyConfidence)
	}
	if want := strings.TrimSpace(degenerateTail); res.Comments != want {
		t.Errorf("Comments = %q, want the whole stranded tail", res.Comments)
	}
	if got := cs.count(); got != 1 {
		t.Errorf("decision endpoint dialed %d times, want 1 — the degenerate tail is real capture", got)
	}
}

// TestRunJailedReviewerActivityNoDeliveryMarkerAheadLosesToLastText pins the
// last-text-wins rule: a bare CHANGES_REQUESTED marker riding before the
// clamp no longer decides the round, because the capture is the last
// substantive text — the degenerate tail — and that marker-less tail
// classifies through the repair endpoint instead of parsing.
func TestRunJailedReviewerActivityNoDeliveryMarkerAheadLosesToLastText(t *testing.T) {
	salvageReviewerRoundEvents(t,
		rideText(1, "the adder overflows on large inputs\n\nCHANGES_REQUESTED"),
		rideUsage(2, 15114, handsDefaultMaxOutTokens),
		rideText(3, degenerateTail),
	)
	cs := newClassifyServer(t, "APPROVED", 0.99)
	armVerdictRepair(t, cs, "")

	res, err := RunJailedReviewerActivity(context.Background(), salvageReviewerInput(salvageReviewerWorktree(t)))
	if err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}
	if !res.Approved {
		t.Errorf("Approved = false with annotation %q %.2f, want the promotion off the whole capture", res.LikelyVerdict, res.LikelyConfidence)
	}
	if !res.NoVerdict {
		t.Error("NoVerdict = false, want the flag kept — the tail is marker-less, so the classify decided")
	}
	if got := cs.count(); got != 1 {
		t.Errorf("decision endpoint dialed %d times, want 1 — the marker ahead of the clamp is not the capture", got)
	}
	if want := strings.TrimSpace(degenerateTail); res.Comments != want {
		t.Errorf("Comments = %q, want the whole stranded tail — last text wins whole", res.Comments)
	}
}
