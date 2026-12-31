package shrink

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

// The shrink package is measurement-only since the 2026-12-31 no-cropping
// ruling: Count and Estimate meter o200k_base tokens for the gates that
// refuse — the old Task input diet is gone, and nothing here rewrites
// content. These pins cover the meters and the embedded ranks; the raw
// input's ride is pinned on the gate that reads them
// (cmd/wings's tinyInputGate).

// TestCount pins the strict counter: empty text counts zero, a real
// mergeable-rank count is not the chars/4 estimate ("hello world" is two
// tokens, not ceil(11/4)), a special-token string riding in the text counts
// as its ordinary pieces — never interpreted as the special itself (one
// token) — and the count is stable call to call.
func TestCount(t *testing.T) {
	for _, c := range []struct {
		in   string
		want int
	}{
		{"", 0},
		{"hello world", 2},
		{"<|endoftext|>", 7},
	} {
		got, err := Count(c.in)
		if err != nil {
			t.Fatalf("Count(%q): %v", c.in, err)
		}
		if got != c.want {
			t.Errorf("Count(%q) = %d, want %d", c.in, got, c.want)
		}
		if again, err := Count(c.in); err != nil || again != got {
			t.Errorf("Count(%q) again = (%d, %v), want the same count", c.in, again, err)
		}
	}
}

// TestCountIsAConstantFunctionOfContent pins the meter's losslessness on
// real prose: the same text always counts the same, whatever the gates use
// it for — the count never rewrites or normalizes its input.
func TestCountIsAConstantFunctionOfContent(t *testing.T) {
	in := "In order to fix the parser, utilize the harness. Do not skip the suite."
	first, err := Count(in)
	if err != nil {
		t.Fatalf("Count: %v", err)
	}
	for i := 0; i < 3; i++ {
		again, err := Count(in)
		if err != nil || again != first {
			t.Fatalf("Count run %d = (%d, %v), want the same %d every call", i+1, again, err, first)
		}
	}
}

// TestEstimate pins the biased-high chars/4 estimator: ceiling division,
// empty text included.
func TestEstimate(t *testing.T) {
	for _, c := range []struct {
		in   string
		want int
	}{
		{"", 0},
		{"abc", 1},
		{"abcd", 1},
		{"abcde", 2},
	} {
		if got := Estimate(c.in); got != c.want {
			t.Errorf("Estimate(%q) = %d, want %d", c.in, got, c.want)
		}
	}
}

// TestEstimateNeverUndercountsTheStrictMeter pins the bias direction on a
// real sentence: the estimate is at least the strict count's neighborhood —
// it may over-count but must not read far under it, or the gate arm that
// trusts it would admit what the wire budget refuses. ("hello world" counts
// 2 strict, estimates 3.)
func TestEstimateNeverUndercountsTheStrictMeter(t *testing.T) {
	in := "hello world"
	strict, err := Count(in)
	if err != nil {
		t.Fatalf("Count: %v", err)
	}
	if est := Estimate(in); est < strict-1 {
		t.Errorf("Estimate = %d, strict Count = %d — the biased-high estimate read far under the strict meter", est, strict)
	}
}

// TestEmbeddedRanks pins the strict counter's offline integrity: the
// embedded ranks file is byte-identical to the canonical o200k_base file
// (the sha256 OpenAI's own tiktoken pins), the loader refuses any other
// encoding's file instead of falling back to the network, and the real file
// parses into the full rank table.
func TestEmbeddedRanks(t *testing.T) {
	sum := sha256.Sum256([]byte(o200kBaseRanks))
	if got := hex.EncodeToString(sum[:]); got != "446a9538cb6c348e3516120d7c08b09f57c36495e2acfffe59a5bf8b0cfb1a2d" {
		t.Errorf("embedded o200k_base.tiktoken sha256 = %s, want the canonical hash pinned in count.go", got)
	}

	ranks, err := (embeddedLoader{}).LoadTiktokenBpe("/somewhere/cl100k_base.tiktoken")
	if err == nil || ranks != nil {
		t.Errorf("LoadTiktokenBpe(cl100k) = (%d ranks, %v), want a refusal — only o200k_base is embedded", len(ranks), err)
	}

	ranks, err = (embeddedLoader{}).LoadTiktokenBpe("/somewhere/o200k_base.tiktoken")
	if err != nil {
		t.Fatalf("LoadTiktokenBpe(o200k_base): %v", err)
	}
	if len(ranks) < 199000 {
		t.Errorf("LoadTiktokenBpe(o200k_base) parsed %d ranks, want the full ~200k table", len(ranks))
	}
}
