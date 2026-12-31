package activities

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestValidateJudgeScore pins one judge's half-step scale: 1 through 5
// inclusive, 0.5 steps only — the scale the grade ruling fixes and every
// downstream consumer (stamp validation, score parsing) shares.
func TestValidateJudgeScore(t *testing.T) {
	cases := []struct {
		name  string
		score float64
		valid bool
	}{
		{"the floor is valid", 1, true},
		{"the ceiling is valid", 5, true},
		{"whole steps are valid", 3, true},
		{"half steps are valid", 2.5, true},
		{"4.5 is valid", 4.5, true},
		{"below the floor is invalid", 0.5, false},
		{"zero is invalid", 0, false},
		{"above the ceiling is invalid", 5.5, false},
		{"a quarter step is invalid", 2.25, false},
		{"a tenth step is invalid", 4.1, false},
		{"negative is invalid", -1, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := validateJudgeScore(c.score)
			if c.valid && err != nil {
				t.Errorf("validateJudgeScore(%v) = %v, want nil", c.score, err)
			}
			if !c.valid {
				if err == nil {
					t.Errorf("validateJudgeScore(%v) = nil, want the scale refusal", c.score)
				} else if !strings.Contains(err.Error(), "half-step scale") {
					t.Errorf("validateJudgeScore(%v) = %v, want it to name the half-step scale", c.score, err)
				}
			}
		})
	}
}

// TestParseGradeScore pins the judge reply's machine contract: the last
// non-empty line is exactly the SCORE: marker plus one number on the
// half-step scale — bounds inclusive, half steps only. Any other shape
// (prose after the marker, a missing marker, a non-numeric or
// out-of-scale number) fails the parse rather than guessing a score.
func TestParseGradeScore(t *testing.T) {
	cases := []struct {
		name  string
		out   string
		score float64
		ok    bool
	}{
		{"a bare score line", "SCORE: 4", 4, true},
		{"a half-step score", "SCORE: 2.5", 2.5, true},
		{"the floor", "SCORE: 1", 1, true},
		{"the ceiling", "SCORE: 5", 5, true},
		{"an assessment above the score line", "The diff fits the brief and stays scoped.\nSCORE: 3.5", 3.5, true},
		{"trailing blank lines do not un-end the score", "Solid work.\nSCORE: 4\n\n", 4, true},
		{"marker without a space still parses", "SCORE:4", 4, true},
		{"below the floor fails", "SCORE: 0.5", 0, false},
		{"above the ceiling fails", "SCORE: 5.5", 0, false},
		{"a quarter step fails", "SCORE: 2.25", 0, false},
		{"a non-numeric score fails", "SCORE: four", 0, false},
		{"an empty score fails", "SCORE:", 0, false},
		{"prose after the marker fails", "SCORE: 4\nThat is my honest read.", 0, false},
		{"a reply without the marker fails", "The run is fine. I liked it a lot.", 0, false},
		{"an empty reply fails", "", 0, false},
		{"a lower-case marker fails", "score: 4", 0, false},
		{"trailing words on the score line fail", "SCORE: 4 extra", 0, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			score, ok := ParseGradeScore(c.out)
			if ok != c.ok {
				t.Fatalf("ParseGradeScore(%q) ok = %v, want %v", c.out, ok, c.ok)
			}
			if ok && score != c.score {
				t.Errorf("ParseGradeScore(%q) = %v, want %v", c.out, score, c.score)
			}
		})
	}
}

// TestGradeScoreReport pins the assessment parse: everything above the
// score line is the report (the reasoning the stamp stores and the
// challenger reads), trailing whitespace trimmed; a reply whose marker is
// somehow absent degrades to the whole reply rather than a guess.
func TestGradeScoreReport(t *testing.T) {
	t.Run("the assessment is everything above the score line", func(t *testing.T) {
		out := "What: the diff implements the brief.\nHow: two rounds, one loop.\nSCORE: 4\n"
		if got, want := GradeScoreReport(out), "What: the diff implements the brief.\nHow: two rounds, one loop."; got != want {
			t.Errorf("GradeScoreReport = %q, want %q", got, want)
		}
	})
	t.Run("trailing blanks around the score line are trimmed off the report", func(t *testing.T) {
		out := "Scoped and sound.\n\nSCORE: 2.5\n\n"
		if got, want := GradeScoreReport(out), "Scoped and sound."; got != want {
			t.Errorf("GradeScoreReport = %q, want %q", got, want)
		}
	})
	t.Run("no marker returns the whole trimmed reply", func(t *testing.T) {
		out := "A plain reply with no score line.\n\n"
		if got, want := GradeScoreReport(out), "A plain reply with no score line."; got != want {
			t.Errorf("GradeScoreReport = %q, want the whole trimmed reply %q", got, want)
		}
	})
	t.Run("an empty reply is an empty report", func(t *testing.T) {
		if got := GradeScoreReport(""); got != "" {
			t.Errorf("GradeScoreReport(\"\") = %q, want empty", got)
		}
	})
}

// TestGradeVerdictWord pins the review-verdict words the pack's
// changes-requested count and its review history render from: anything
// that isn't a named verdict is changes requested.
func TestGradeVerdictWord(t *testing.T) {
	cases := []struct {
		name string
		res  ReviewResult
		want string
	}{
		{"approved", ReviewResult{Approved: true}, "APPROVED"},
		{"needs maintainer", ReviewResult{NeedsMaintainer: true}, "NEEDS_MAINTAINER"},
		{"rebuild", ReviewResult{Rebuild: true}, "REBUILD"},
		{"no verdict", ReviewResult{NoVerdict: true}, "NO VERDICT"},
		{"changes requested is the default", ReviewResult{}, "CHANGES_REQUESTED"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := gradeVerdictWord(c.res); got != c.want {
				t.Errorf("gradeVerdictWord(%+v) = %q, want %q", c.res, got, c.want)
			}
		})
	}
}

// gitWorktree makes a temp dir and git inits it: writeGradeEvidence's
// scratch-dir exclusion shells out to git, so the pack needs a repo.
func gitWorktree(t *testing.T) string {
	t.Helper()
	wt := t.TempDir()
	if out, err := exec.Command("git", "init", wt).CombinedOutput(); err != nil {
		t.Fatalf("git init %s: %v: %s", wt, err, out)
	}
	return wt
}

// TestWriteGradeEvidence pins the evidence pack render: fixed section order
// with "## " headers, the table of contents computed from the captured
// header boundaries (never from rescanning the verbatim bodies), and the
// handoff fields the grade flow's prompts read. A "## " line embedded in a
// verbatim body can't spawn a phantom TOC entry or truncate a real section
// (F1).
func TestWriteGradeEvidence(t *testing.T) {
	wt := gitWorktree(t)
	ctx := context.Background()

	walk := &gradeTargetWalk{
		input: gradeTargetInput{
			RepoPath: "/repo/alpha",
			IssueID:  "iss9",
			Flow:     "feature-dev",
			Prompt:   "Implement the thing, and keep it small.\n",
		},
		startedAt: time.Date(2026, 10, 14, 9, 0, 0, 0, time.UTC),
		closedAt:  time.Date(2026, 10, 14, 9, 12, 0, 0, time.UTC),
		outcome:   "approved",
		reviews: []gradeReviewRecord{
			{Verdict: "CHANGES_REQUESTED",
				Comments: "Fix the off-by-one.\n\n## not-a-real-header\nthis line must never open a section"},
		},
		roundSpans: []time.Duration{time.Minute, 2 * time.Minute},
	}
	const diff = "diff --git a/foo.go b/foo.go\nnew file mode 100644\n"
	const stat = "1 file changed, 12 insertions\n"

	handoff, err := writeGradeEvidence(ctx, wt, walk, diff, stat)
	if err != nil {
		t.Fatalf("writeGradeEvidence: %v", err)
	}

	pack, err := os.ReadFile(filepath.Join(wt, gradeEvidencePath))
	if err != nil {
		t.Fatalf("read pack: %v", err)
	}
	text := string(pack)

	// The title block names the issue and the outcome; the verbatim bodies
	// render unchanged, header lines included.
	for _, want := range []string{
		"# Grade evidence — iss9",
		"Run iss9, flow feature-dev. Outcome: approved.",
		"Started 2026-10-14T09:00:00Z, closed 2026-10-14T09:12:00Z",
		"Fix the off-by-one.",
		"## not-a-real-header",
		diff,
		stat,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("pack lacks %q:\n%s", want, text)
		}
	}

	// The real headers, in render order. "### Review 1 — ..." inside the
	// verbatim review text must not be mistaken for a section header.
	wantHeaders := []string{"## Task brief", "## Deliverable diff", "## Run metrics", "## Review history"}
	var pos []int
	allLines := strings.Split(text, "\n")
	for _, h := range wantHeaders {
		found := -1
		for i, line := range allLines {
			if line == h {
				found = i + 1
				break
			}
		}
		if found < 0 {
			t.Fatalf("pack lacks header %q:\n%s", h, text)
		}
		pos = append(pos, found)
	}

	// The table of contents comes from the captured boundaries: each section
	// runs from its header line to the line before the next header, the last
	// to `next` — one past the final content line (text ends with "\n",
	// so next is len(allLines)).
	end := len(allLines)
	var wantTOC []string
	for i := range pos {
		e := end
		if i+1 < len(pos) {
			e = pos[i+1] - 1
		}
		wantTOC = append(wantTOC, fmt.Sprintf("lines %d-%d: %s", pos[i], e, wantHeaders[i][3:]))
	}
	if len(handoff.Files) != len(wantTOC) {
		t.Fatalf("handoff.Files = %+v, want %+v", handoff.Files, wantTOC)
	}
	for i := range wantTOC {
		if handoff.Files[i] != wantTOC[i] {
			t.Errorf("handoff.Files[%d] = %q, want %q", i, handoff.Files[i], wantTOC[i])
		}
	}
	for _, entry := range handoff.Files {
		if strings.Contains(entry, "not-a-real-header") || strings.Contains(entry, "Review 1") {
			t.Errorf("TOC entry %q carries a header found only inside a verbatim body (F1)", entry)
		}
	}

	if got, want := handoff.Path, gradeEvidencePath; got != want {
		t.Errorf("handoff.Path = %q, want %q", got, want)
	}
	if got, want := handoff.Lines, diffLineCount(text); got != want {
		t.Errorf("handoff.Lines = %d, want %d", got, want)
	}
	if got, want := handoff.Stat, stat; got != want {
		t.Errorf("handoff.Stat = %q, want %q", got, want)
	}
}

// TestStampGradeActivity pins the stamp's posture: a well-formed grade
// echoes out verbatim (the history-carried result every consumer decodes),
// and any malformation — an out-of-scale judge score, a sum that does not
// equal its parts — fails the activity loudly instead of stamping a
// grade that would read as real downstream.
func TestStampGradeActivity(t *testing.T) {
	t.Run("a valid grade echoes out verbatim", func(t *testing.T) {
		in := GradeStamp{
			JudgeOne:       3,
			JudgeTwo:       4.5,
			Sum:            7.5,
			JudgeOneReport: "What: fits.",
			JudgeTwoReport: "How: clean.",
		}
		out, err := StampGradeActivity(context.Background(), in)
		if err != nil {
			t.Fatalf("StampGradeActivity: %v", err)
		}
		if out != in {
			t.Errorf("StampGradeActivity = %+v, want the input echoed %+v", out, in)
		}
	})
	t.Run("the lowest grade stamps", func(t *testing.T) {
		out, err := StampGradeActivity(context.Background(), GradeStamp{JudgeOne: 1, JudgeTwo: 1, Sum: 2})
		if err != nil {
			t.Fatalf("StampGradeActivity: %v", err)
		}
		if out.Sum != 2 {
			t.Errorf("Sum = %v, want 2", out.Sum)
		}
	})
	t.Run("the highest grade stamps", func(t *testing.T) {
		out, err := StampGradeActivity(context.Background(), GradeStamp{JudgeOne: 5, JudgeTwo: 5, Sum: 10})
		if err != nil {
			t.Fatalf("StampGradeActivity: %v", err)
		}
		if out.Sum != 10 {
			t.Errorf("Sum = %v, want 10", out.Sum)
		}
	})
	t.Run("a sum that does not equal its judges fails", func(t *testing.T) {
		_, err := StampGradeActivity(context.Background(), GradeStamp{JudgeOne: 3, JudgeTwo: 2.5, Sum: 6})
		if err == nil || !strings.Contains(err.Error(), "does not equal") {
			t.Errorf("StampGradeActivity sum mismatch err = %v, want the arithmetic refusal", err)
		}
	})
	t.Run("an out-of-scale judge one fails", func(t *testing.T) {
		_, err := StampGradeActivity(context.Background(), GradeStamp{JudgeOne: 0.5, JudgeTwo: 4, Sum: 4.5})
		if err == nil || !strings.Contains(err.Error(), "judge one score") {
			t.Errorf("StampGradeActivity judge one err = %v, want the judge one refusal", err)
		}
	})
	t.Run("an out-of-scale judge two fails", func(t *testing.T) {
		_, err := StampGradeActivity(context.Background(), GradeStamp{JudgeOne: 4, JudgeTwo: 5.5, Sum: 9.5})
		if err == nil || !strings.Contains(err.Error(), "judge two score") {
			t.Errorf("StampGradeActivity judge two err = %v, want the judge two refusal", err)
		}
	})
}

// TestGradeEvidenceSections pins the evidence pack's table of contents:
// one entry per "## " section, "lines a-b: title", a section running from
// its header line to the line before the next header (the last section to
// the end of the file) — the address a slice read takes.
func TestGradeEvidenceSections(t *testing.T) {
	got := gradeEvidenceSections([]int{3, 7}, 10, []string{"Task brief", "Run metrics"})
	want := []string{"lines 3-6: Task brief", "lines 7-10: Run metrics"}
	if len(got) != len(want) {
		t.Fatalf("gradeEvidenceSections = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("section %d = %q, want %q", i, got[i], want[i])
		}
	}
}
