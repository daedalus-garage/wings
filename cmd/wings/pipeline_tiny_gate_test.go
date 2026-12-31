package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daedalus-garage/wings/internal/config"
)

// hugeInput is a task input whose biased-high estimate dwarfs its strict
// count (a single 40000-character run of 'a' counts 5000 o200k_base tokens
// but estimates ceil(40000/4) = 10000), so it separates the two arms of the
// gate's max.
const hugeInputLen = 40000

func hugeInput() string { return strings.Repeat("a", hugeInputLen) }

// TestTinyInputGateShipsRawText pins the gate's pass path since the
// no-cropping ruling: an under-cap input comes back byte-identical — the
// raw prompt is what the workflow embeds, with no rewriting pass in the
// gate's way (the gate meters, it never minifies).
func TestTinyInputGateShipsRawText(t *testing.T) {
	in := "In order to fix the parser, utilize the harness. Do not skip the suite."
	got, err := tinyInputGate(in, config.Config{})
	if err != nil {
		t.Fatalf("tinyInputGate: %v", err)
	}
	if got != in {
		t.Errorf("tinyInputGate = %q, want the raw prompt %q unchanged", got, in)
	}

	// A structurally awkward prompt rides equally untouched: only the
	// caps refuse, nothing normalizes.
	noisy := "  IN ORDER to fix the parser!!\n\nutilize the harness.\tDo not skip the suite.\n"
	if got, err := tinyInputGate(noisy, config.Config{}); err != nil || got != noisy {
		t.Errorf("tinyInputGate = %q (%v), want the raw prompt byte-identical", got, err)
	}
}

// TestTinyInputGateRefusesOverCap pins the fail path: over the default cap
// the run never starts, and the error carries the count, the cap that
// refused it, and the split-the-task guidance.
func TestTinyInputGateRefusesOverCap(t *testing.T) {
	_, err := tinyInputGate(hugeInput(), config.Config{})
	if err == nil {
		t.Fatal("tinyInputGate(40000 'a's) = nil error, want the default-cap refusal")
	}
	for _, want := range []string{"tiny input too large", "4098", "split the work"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("tinyInputGate error %q should name %q", err, want)
		}
	}
}

// TestTinyInputGateHonorsConfiguredCap pins the config knob: a raised
// ceiling admits what the default refuses, a lowered one refuses ordinary
// input, and the error names the configured ceiling.
func TestTinyInputGateHonorsConfiguredCap(t *testing.T) {
	raised := config.Config{}
	raised.Tiny.MaxInputTokens = 1 << 20
	if _, err := tinyInputGate(hugeInput(), raised); err != nil {
		t.Errorf("tinyInputGate with a raised cap: %v", err)
	}

	lowered := config.Config{}
	lowered.Tiny.MaxInputTokens = 8
	_, err := tinyInputGate(strings.Repeat("utilize the parser. ", 50), lowered)
	if err == nil {
		t.Fatal("tinyInputGate with an 8-token cap = nil error, want a refusal")
	}
	if !strings.Contains(err.Error(), "8-token tiny cap") {
		t.Errorf("tinyInputGate error %q should name the configured cap", err)
	}
}

// TestTinyInputGateUsesBiasedHighEstimate pins the max: the gate answers to
// the higher of the strict o200k_base count and the chars/4 estimate, so it
// cannot under-count against the arithmetic that governs the wire budget.
// The 40000-'a' input counts 5000 tokens — under this cap — but estimates
// 10000, and the refusal must say 10000.
func TestTinyInputGateUsesBiasedHighEstimate(t *testing.T) {
	cfg := config.Config{}
	cfg.Tiny.MaxInputTokens = 6000
	_, err := tinyInputGate(hugeInput(), cfg)
	if err == nil {
		t.Fatal("tinyInputGate(count 5000, estimate 10000, cap 6000) = nil error, want the estimate to refuse it")
	}
	if !strings.Contains(err.Error(), "10000 tokens") {
		t.Errorf("tinyInputGate error %q should carry the estimate, not the strict count", err)
	}
}

// TestTinyInputGateCapIsInclusive pins the boundary: an input whose gate
// number equals the cap passes (32 'a's: count 4, estimate 8, cap 8); one
// more character pushes the estimate to 9 and refuses.
func TestTinyInputGateCapIsInclusive(t *testing.T) {
	cfg := config.Config{}
	cfg.Tiny.MaxInputTokens = 8

	if _, err := tinyInputGate(strings.Repeat("a", 32), cfg); err != nil {
		t.Errorf("tinyInputGate(32 'a's, cap 8): %v", err)
	}
	if _, err := tinyInputGate(strings.Repeat("a", 33), cfg); err == nil {
		t.Error("tinyInputGate(33 'a's, cap 8) = nil error, want the estimate-9 refusal")
	}
}

// TestTinyGateRunWiring pins the dispatch wiring end to end, in a
// subprocess: a `run` resolving to the tiny flow gates its task input
// before any submission side effect — the over-cap diagnostic surfaces
// ahead of the repo-path resolution that would otherwise fail first — both
// through tiny.enabled's reroute and through an explicit -w tiny, while a
// non-tiny flow's run is never gated.
func TestTinyGateRunWiring(t *testing.T) {
	huge := hugeInput()
	missingRepo := filepath.Join(t.TempDir(), "no-such-repo")

	t.Run("tiny.enabled reroute gates before any side effect", func(t *testing.T) {
		cfg := filepath.Join(t.TempDir(), "config.yaml")
		// The repair model is a decision model: verdict repair rides the
		// systemone decision wire, which a generating chat model cannot
		// serve — the fixture must not be liftable into a real config as a
		// configured-but-never-classifying repair layer.
		if err := os.WriteFile(cfg, []byte("agent: claude\ntiny:\n  enabled: true\nverdict_repair:\n  url: http://127.0.0.1:11434/v1\n  model: tev1:latest\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		// A nonexistent repo path: if the gate failed to fire (or fired
		// late), the run would die on "repo path ... is not a directory"
		// inside startPipelineFolders instead.
		stdout, stderr, code := runMainIn(t, "", "-c", cfg, "run", missingRepo, "42", huge)
		if code != 1 {
			t.Errorf("wings run (over-cap tiny input) exit code = %d, want 1", code)
		}
		if stdout != "" {
			t.Errorf("stdout = %q, want empty", stdout)
		}
		if !strings.HasPrefix(stderr, "tiny input too large: ") {
			t.Errorf("stderr should start with the tiny gate's diagnostic, got %q", stderr)
		}
		if strings.Contains(stderr, "repo path") {
			t.Errorf("stderr = %q, want the gate to fire before any submission side effect", stderr)
		}
	})

	t.Run("explicit -w tiny gates without tiny.enabled", func(t *testing.T) {
		cfg := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(cfg, []byte("agent: claude\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		stdout, stderr, code := runMainIn(t, "", "-c", cfg, "-w", "tiny", "run", missingRepo, "42", huge)
		if code != 1 {
			t.Errorf("wings run -w tiny (over-cap input) exit code = %d, want 1", code)
		}
		if stdout != "" {
			t.Errorf("stdout = %q, want empty", stdout)
		}
		if !strings.HasPrefix(stderr, "tiny input too large: ") {
			t.Errorf("stderr should start with the tiny gate's diagnostic, got %q", stderr)
		}
	})

	t.Run("non-tiny flow is never gated", func(t *testing.T) {
		cfg := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(cfg, []byte("agent: claude\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		_, stderr, code := runMainIn(t, "", "-c", cfg, "run", missingRepo, "42", huge)
		if code != 1 {
			t.Errorf("wings run (over-cap input, default flow) exit code = %d, want 1", code)
		}
		if !strings.HasPrefix(stderr, "run failed: repo path ") {
			t.Errorf("stderr should be the repo-path failure the ungated run reaches, got %q", stderr)
		}
		if strings.Contains(stderr, "tiny input too large") {
			t.Errorf("stderr = %q, want no tiny gate on the default flow", stderr)
		}
	})
}
