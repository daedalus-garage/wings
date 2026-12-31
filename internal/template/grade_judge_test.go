package template

import (
	"strings"
	"testing"
)

// gradeHandoff is the evidence pack handoff the grade-judge prompt tests
// render — the shape the evidence activity builds for a small pack.
func gradeHandoff() *GradeEvidenceHandoff {
	return &GradeEvidenceHandoff{
		Path:  ".dh/grade-evidence.md",
		Lines: 42,
		Stat:  " README.md | 2 +\n src/feat.go | 17 ++++++++++",
		Files: []string{"lines 3-6: Task brief", "lines 8-20: Deliverable diff", "lines 22-42: Review history"},
	}
}

// TestGradeJudgePinsTheTwoJudgeFaces pins the deliberation's prompt split:
// both judges weigh the shared correctness-and-fit anchor and read the
// same evidence pack, but the lenses after the anchor belong to one judge
// each — judge one scores what the run delivered through the
// scope-discipline lens, judge two (the challenger) scores how it ran
// through the process-economy and test-discipline lenses while weighing
// judge one's assessment as a peer's draft, never a verdict. Neither
// prompt carries the other's lens or vocabulary.
func TestGradeJudgeFaces(t *testing.T) {
	subject := "run listq-iss9 (flow feature-dev, outcome approved)"
	opponent := "judge one's assessment: the diff is right-sized and fits the brief."

	one, err := GradeJudge(subject, "", false, gradeHandoff())
	if err != nil {
		t.Fatalf("GradeJudge (judge one): %v", err)
	}
	for _, want := range []string{
		// The subject names the run under judgment — both judges'
		// assessments describe the same subject by name.
		subject,
		// The shared anchor, by name.
		"Correctness & fit",
		// Judge one's own lens, and the framing that names the seat.
		"Scope discipline",
		"scores what the run delivered",
		// The evidence pack handoff: path, size, digest, and the
		// precomputed section table of contents, rendered entry per line.
		".dh/grade-evidence.md",
		"42 lines",
		"src/feat.go | 17 ++++++++++",
		"- lines 3-6: Task brief",
		"- lines 22-42: Review history",
	} {
		if !strings.Contains(one, want) {
			t.Errorf("judge one prompt lacks %q", want)
		}
	}
	for _, banned := range []string{
		// The challenger's lenses never render in judge one's prompt.
		"Process economy",
		"Test discipline",
		// No opponent text on judge one.
		opponent,
		"peer's draft",
	} {
		if strings.Contains(one, banned) {
			t.Errorf("judge one prompt carries the challenger face %q:\n%s", banned, one)
		}
	}

	two, err := GradeJudge(subject, opponent, true, gradeHandoff())
	if err != nil {
		t.Fatalf("GradeJudge (judge two): %v", err)
	}
	for _, want := range []string{
		subject,
		"Correctness & fit",
		// The challenger's two lenses.
		"Process economy",
		"Test discipline",
		// The challenger framing: judge one's assessment is a peer's
		// draft to weigh and poke at, rendered verbatim.
		"peer's draft",
		opponent,
	} {
		if !strings.Contains(two, want) {
			t.Errorf("judge two prompt lacks %q", want)
		}
	}
	for _, banned := range []string{
		// Judge one's lens never renders in the challenger's prompt.
		"Scope discipline",
	} {
		if strings.Contains(two, banned) {
			t.Errorf("judge two prompt carries judge one's lens %q:\n%s", banned, two)
		}
	}
}

// TestGradeJudgeScoreContract pins the machine contract both prompts end
// on: the reply's final line is exactly the SCORE: marker plus one number
// enumerated over the half-step scale — the text activities.ParseGradeScore
// reads replies against.
func TestGradeJudgeScoreContract(t *testing.T) {
	const scale = "1, 1.5, 2, 2.5, 3, 3.5, 4, 4.5, or 5"
	one, err := GradeJudge("run listq-iss9 (flow feature-dev, outcome approved)", "", false, gradeHandoff())
	if err != nil {
		t.Fatalf("GradeJudge (judge one): %v", err)
	}
	two, err := GradeJudge("run listq-iss9 (flow feature-dev, outcome approved)", "an assessment", true, gradeHandoff())
	if err != nil {
		t.Fatalf("GradeJudge (judge two): %v", err)
	}
	for name, got := range map[string]string{"judge one": one, "judge two": two} {
		for _, want := range []string{"SCORE:", scale, "SCORE: 1", "SCORE: 5"} {
			if !strings.Contains(got, want) {
				t.Errorf("%s prompt lacks the score contract's %q", name, want)
			}
		}
		// The phase rules marker opens the prompt like every pipeline
		// phase rule: project/run instructions never override it.
		if !strings.Contains(got, phaseRulesMarker) {
			t.Errorf("%s prompt lacks the phase rules marker", name)
		}
	}
}

// TestGradeJudgeNilEvidence pins the nil-evidence guard: the startup
// render check builds a challenger prompt with an empty handoff and the
// guard renders no evidence section at all — no path, no digest, no table
// of contents — while the rubric and the score contract stay whole.
func TestGradeJudgeNilEvidence(t *testing.T) {
	got, err := GradeJudge("run listq-iss9 (flow feature-dev, outcome approved)", "", false, nil)
	if err != nil {
		t.Fatalf("GradeJudge (nil evidence): %v", err)
	}
	for _, want := range []string{"Correctness & fit", "Scope discipline", "SCORE:"} {
		if !strings.Contains(got, want) {
			t.Errorf("nil-evidence prompt lacks %q", want)
		}
	}
	for _, banned := range []string{
		".dh/grade-evidence.md",
		"Change digest",
		"lines 3-6",
		// No opponent rendering on judge one, even here.
		"peer's draft",
	} {
		if strings.Contains(got, banned) {
			t.Errorf("nil-evidence prompt carries an evidence face %q:\n%s", banned, got)
		}
	}
}
