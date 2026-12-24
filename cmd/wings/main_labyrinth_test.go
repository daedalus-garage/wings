package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daedalus-garage/wings/internal/config"
)

// installLabyrinthShow seeds a `labyrinth` stub on a temp PATH and returns
// the file it records every invocation in, one space-joined argv per line.
// WINGS_TEST_LABYRINTH_JSON is the body printed on stdout (the `show <ref>
// --json` machine face); WINGS_TEST_LABYRINTH_FAIL turns every call into an
// exit 1 carrying WINGS_TEST_LABYRINTH_ERR on stderr (the `labyrinth: `
// error face). No test here ever touches a live labyrinth.
func installLabyrinthShow(t *testing.T) string {
	t.Helper()
	bin := t.TempDir()
	log := filepath.Join(t.TempDir(), "labyrinth-calls.txt")
	script := "#!/bin/sh\n" +
		"printf '%s\\n' \"$*\" >> \"$WINGS_TEST_LABYRINTH_LOG\"\n" +
		"if [ -n \"$WINGS_TEST_LABYRINTH_FAIL\" ]; then\n" +
		"  printf '%s\\n' \"$WINGS_TEST_LABYRINTH_ERR\" >&2\n" +
		"  exit 1\n" +
		"fi\n" +
		"printf '%s\\n' \"$WINGS_TEST_LABYRINTH_JSON\"\n"
	if err := os.WriteFile(filepath.Join(bin, "labyrinth"), []byte(script), 0o755); err != nil {
		t.Fatalf("seed stub labyrinth: %v", err)
	}
	t.Setenv("PATH", bin)
	t.Setenv("WINGS_TEST_LABYRINTH_LOG", log)
	return log
}

// labyrinthCalls reads the stub's record file back, one argv line apiece.
func labyrinthCalls(t *testing.T, log string) []string {
	t.Helper()
	b, err := os.ReadFile(log)
	if err != nil {
		t.Fatalf("read the stub's call log: %v", err)
	}
	if len(b) == 0 {
		return nil
	}
	return strings.Split(strings.TrimRight(string(b), "\n"), "\n")
}

// TestResolveLabyrinthTask pins the submit-side resolution: the ref
// resolves once through `labyrinth show <ref> --json -p <project>`, the
// task's title, brief, and full description compose into the prompt the way
// -f content replaces it (blank fields skipped, pieces separated by a blank
// line), the numeric id the machine face carries rides beside the prompt
// for the WingsLabyrinthTask attribute (`wings list`'s TASK column), the
// project is the config override or the repo root's basename, and every
// failure reads "read labyrinth task: …" — the -f seam's face.
func TestResolveLabyrinthTask(t *testing.T) {
	taskJSON := `{
  "slug": "labyrinth-integration",
  "id": 307,
  "title": "  Implement labyrinth integration  ",
  "brief": "Feed a labyrinth task as the run's prompt.",
  "full_desc": "The whole design record.",
  "status": "filed"
}`

	t.Run("title, brief, and full description compose into the prompt", func(t *testing.T) {
		installLabyrinthShow(t)
		t.Setenv("WINGS_TEST_LABYRINTH_JSON", taskJSON)
		cfg := config.Config{Labyrinth: config.LabyrinthConfig{Enabled: true, Project: "proj-x"}}
		got, gotID, err := resolveLabyrinthTask("task-9", cfg, filepath.Join(t.TempDir(), "myrepo"))
		if err != nil {
			t.Fatalf("resolveLabyrinthTask: %v", err)
		}
		want := "Implement labyrinth integration\n\nFeed a labyrinth task as the run's prompt.\n\nThe whole design record."
		if got != want {
			t.Errorf("resolveLabyrinthTask = %q, want the three fields trimmed and blank-line joined: %q", got, want)
		}
		if gotID != 307 {
			t.Errorf("resolveLabyrinthTask id = %d, want 307 — the machine face's numeric id rides beside the prompt for `wings list`'s TASK column", gotID)
		}
	})

	t.Run("empty fields drop out of the composition", func(t *testing.T) {
		installLabyrinthShow(t)
		t.Setenv("WINGS_TEST_LABYRINTH_JSON", `{"title": "", "brief": "  Only the brief.  ", "full_desc": ""}`)
		cfg := config.Config{Labyrinth: config.LabyrinthConfig{Enabled: true}}
		got, gotID, err := resolveLabyrinthTask("brief-only", cfg, filepath.Join(t.TempDir(), "myrepo"))
		if err != nil {
			t.Fatalf("resolveLabyrinthTask: %v", err)
		}
		if got != "Only the brief." {
			t.Errorf("resolveLabyrinthTask = %q, want the blank fields skipped, not blank-line artifacts", got)
		}
		if gotID != 0 {
			t.Errorf("resolveLabyrinthTask id = %d, want 0 — a machine face without an id resolves to none", gotID)
		}
	})

	t.Run("the config override names the project on every call", func(t *testing.T) {
		log := installLabyrinthShow(t)
		t.Setenv("WINGS_TEST_LABYRINTH_JSON", taskJSON)
		cfg := config.Config{Labyrinth: config.LabyrinthConfig{Enabled: true, Project: "proj-x"}}
		if _, _, err := resolveLabyrinthTask("task-9", cfg, filepath.Join(t.TempDir(), "myrepo")); err != nil {
			t.Fatalf("resolveLabyrinthTask: %v", err)
		}
		want := []string{"show task-9 --json -p proj-x"}
		if got := labyrinthCalls(t, log); strings.Join(got, "|") != strings.Join(want, "|") {
			t.Errorf("labyrinth calls = %v, want %v (the machine face, -p explicit)", got, want)
		}
	})

	t.Run("an empty override derives the repo root's basename", func(t *testing.T) {
		log := installLabyrinthShow(t)
		t.Setenv("WINGS_TEST_LABYRINTH_JSON", taskJSON)
		cfg := config.Config{Labyrinth: config.LabyrinthConfig{Enabled: true}}
		if _, _, err := resolveLabyrinthTask("task-9", cfg, filepath.Join(t.TempDir(), "myrepo")); err != nil {
			t.Fatalf("resolveLabyrinthTask: %v", err)
		}
		want := []string{"show task-9 --json -p myrepo"}
		if got := labyrinthCalls(t, log); strings.Join(got, "|") != strings.Join(want, "|") {
			t.Errorf("labyrinth calls = %v, want %v (labyrinth's own project convention)", got, want)
		}
	})

	t.Run("a task with no text is a usage failure naming the ref", func(t *testing.T) {
		installLabyrinthShow(t)
		t.Setenv("WINGS_TEST_LABYRINTH_JSON", `{"title": "  ", "brief": "", "full_desc": ""}`)
		cfg := config.Config{Labyrinth: config.LabyrinthConfig{Enabled: true}}
		_, gotID, err := resolveLabyrinthTask("empty-task", cfg, filepath.Join(t.TempDir(), "myrepo"))
		if err == nil || !strings.Contains(err.Error(), "read labyrinth task") ||
			!strings.Contains(err.Error(), "empty-task") {
			t.Errorf("resolveLabyrinthTask(empty task) err = %v, want the read-labyrinth-task face naming the ref", err)
		}
		if gotID != 0 {
			t.Errorf("resolveLabyrinthTask(empty task) id = %d, want 0 — a failed resolution resolves no id", gotID)
		}
	})

	t.Run("the labyrinth error face rides the read-labyrinth-task seam", func(t *testing.T) {
		installLabyrinthShow(t)
		t.Setenv("WINGS_TEST_LABYRINTH_FAIL", "1")
		t.Setenv("WINGS_TEST_LABYRINTH_ERR", "labyrinth: unknown task 'nope'")
		cfg := config.Config{Labyrinth: config.LabyrinthConfig{Enabled: true, Project: "proj-x"}}
		_, _, err := resolveLabyrinthTask("nope", cfg, filepath.Join(t.TempDir(), "myrepo"))
		if err == nil || !strings.Contains(err.Error(), "read labyrinth task: labyrinth: unknown task 'nope'") {
			t.Errorf("resolveLabyrinthTask(unknown ref) err = %v, want the labyrinth: stderr through the read-labyrinth-task seam", err)
		}
	})

	t.Run("a broken machine face is a parse failure on the seam", func(t *testing.T) {
		installLabyrinthShow(t)
		t.Setenv("WINGS_TEST_LABYRINTH_JSON", "this is not json")
		cfg := config.Config{Labyrinth: config.LabyrinthConfig{Enabled: true, Project: "proj-x"}}
		_, _, err := resolveLabyrinthTask("task-9", cfg, filepath.Join(t.TempDir(), "myrepo"))
		if err == nil || !strings.Contains(err.Error(), "read labyrinth task: parse task-9") {
			t.Errorf("resolveLabyrinthTask(garbage json) err = %v, want the parse face through the seam", err)
		}
	})

	t.Run("a missing labyrinth binary fails on the same seam", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		cfg := config.Config{Labyrinth: config.LabyrinthConfig{Enabled: true, Project: "proj-x"}}
		_, _, err := resolveLabyrinthTask("task-9", cfg, filepath.Join(t.TempDir(), "myrepo"))
		if err == nil || !strings.Contains(err.Error(), "read labyrinth task:") {
			t.Errorf("resolveLabyrinthTask(no binary) err = %v, want the read-labyrinth-task face", err)
		}
	})
}

// TestMainRunLabyrinthDisabledRefusal pins the config gate in a subprocess:
// a fresh run carrying -l against a config whose labyrinth section is off
// is a usage error naming the flag — before the dispatch touches the repo
// or dials Temporal (the config below loads, the repo path is never
// validated).
func TestMainRunLabyrinthDisabledRefusal(t *testing.T) {
	stdout, stderr, code := runMainIn(t, "", "-c", validConfig(t), "run", "-l", "task-9", "/repo", "42")
	if code != 1 {
		t.Errorf("wings run -l (labyrinth disabled) exit code = %d, want 1", code)
	}
	if stdout != "" {
		t.Errorf("stdout = %q, want empty", stdout)
	}
	if !strings.HasPrefix(stderr, "-l/--labyrinth requires labyrinth.enabled: true in the config\n\n") {
		t.Errorf("stderr = %q, want the usage refusal naming the flag and its config key", stderr)
	}
	if !strings.HasSuffix(stderr, usage) {
		t.Errorf("stderr = %q, want the usage text under the refusal", stderr)
	}
}
