package main

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// The pins for -l/--labyrinth's value completion: the position offers the
// filed and failed labyrinth task slugs of the project the submit-time
// resolution will address — the config's labyrinth.project override when
// set, else the repo positional typed before the cursor (made absolute and
// basenamed, resolveLabyrinthTask's convention), else nothing — suppressed
// while -f/--file holds the prompt source (the pair is mutually exclusive
// at parse), and offered only under a run/fly line or the pre-command
// position. The labyrinth probe is a package var like the id sources, so
// every probe here runs against a stub: the suite never execs a real
// labyrinth. The offered ref is the slug — the permanent identity `wings
// run -l` addresses — never a numeric id: the probe's row struct names
// only slug and status, so the source has nothing else to offer.
//
// The flag-value candidates ride flagTable entries, but the -l entry's
// source (labyrinthCompletionCandidates) reads the labyrinthTaskRows var
// at call time, so stubbing the var (stubLabyrinthRows) reaches through
// the entry — unlike the -a/-dep entries, whose init-time closures froze
// the liveWorkflowIDs var, where the var stub does not reach and the
// stubFlagValueIDs entry-replacement pattern applies (completion_ids_test.go).

// writeLabyrinthCompletionConfig writes a loadable config whose Temporal is
// a guaranteed-refused dial (writeCompletionConfig's shape) with the
// labyrinth section on; an empty project omits the project key — the
// no-override shape whose resolution falls to the typed repo positional.
func writeLabyrinthCompletionConfig(t *testing.T, project string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	body := "agent: claude\nmetrics:\n  enabled: false\ntemporal:\n  host: 127.0.0.1:1\n  task_queue: wings\nlabyrinth:\n  enabled: true\n"
	if project != "" {
		body += "  project: " + project + "\n"
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// stubLabyrinthRows swaps the completion's labyrinth probe for a stub
// handing out fixed rows and recording the project each call addressed —
// the offered slugs must answer the project the submit-time resolution
// will address, not whichever one the cwd resolves to. Returns the
// recorded projects (nil while the probe sits unconsulted).
func stubLabyrinthRows(t *testing.T, rows []labyrinthTaskRow) *[]string {
	t.Helper()
	orig := labyrinthTaskRows
	var seen []string
	t.Cleanup(func() { labyrinthTaskRows = orig })
	labyrinthTaskRows = func(project string) []labyrinthTaskRow {
		seen = append(seen, project)
		return rows
	}
	return &seen
}

// TestCompleteLabyrinthValueCandidates pins the value position itself: both
// spellings offer the filed and failed slugs (sorted, prefix-filtered),
// the other states — started, implemented, merged, indexed, deleted,
// deferred, undefined — never surface, the fly alias is in scope while
// another command's -l value answers nothing and consults no probe, and
// the pre-command position offers too (global flags parse anywhere). The
// config override is the only project these lines can name, so every
// consulting call must address exactly it.
func TestCompleteLabyrinthValueCandidates(t *testing.T) {
	cfg := writeLabyrinthCompletionConfig(t, "proj-x")
	rows := []labyrinthTaskRow{
		{Slug: "started-task", Status: "started"},
		{Slug: "zeta-filed", Status: "filed"},
		{Slug: "implemented-task", Status: "implemented"},
		{Slug: "alpha-failed", Status: "failed"},
		{Slug: "merged-task", Status: "merged"},
		{Slug: "indexed-task", Status: "indexed"},
		{Slug: "deleted-task", Status: "deleted"},
		{Slug: "deferred-task", Status: "deferred"},
		{Slug: "undefined-task", Status: "undefined"},
	}
	for _, c := range []struct {
		name         string
		words        []string
		want         []string
		wantProjects []string
	}{
		{
			"short spelling offers the filed and failed slugs",
			[]string{"run", "-c", cfg, "-l", ""},
			[]string{"alpha-failed", "zeta-filed"}, []string{"proj-x"},
		},
		{
			"long spelling offers the same",
			[]string{"run", "-c", cfg, "--labyrinth", ""},
			[]string{"alpha-failed", "zeta-filed"}, []string{"proj-x"},
		},
		{
			"the partial word filters the slugs",
			[]string{"run", "-c", cfg, "-l", "al"},
			[]string{"alpha-failed"}, []string{"proj-x"},
		},
		{
			"a prefix no slug carries answers empty, the probe still asked once",
			[]string{"run", "-c", cfg, "-l", "zz"},
			nil, []string{"proj-x"},
		},
		{
			"the fly alias is in scope",
			[]string{"fly", "-c", cfg, "-l", ""},
			[]string{"alpha-failed", "zeta-filed"}, []string{"proj-x"},
		},
		{
			"the pre-command position offers too",
			[]string{"-c", cfg, "-l", ""},
			[]string{"alpha-failed", "zeta-filed"}, []string{"proj-x"},
		},
		{
			"another command's -l value answers nothing, the probe unasked",
			[]string{"continue", "-c", cfg, "-l", ""},
			nil, nil,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			seen := stubLabyrinthRows(t, rows)
			if got := complete(c.words); !reflect.DeepEqual(got, c.want) {
				t.Errorf("complete(%q) = %q, want %q", c.words, got, c.want)
			}
			if !reflect.DeepEqual(*seen, c.wantProjects) {
				t.Errorf("the probe saw projects %v, want %v", *seen, c.wantProjects)
			}
		})
	}
}

// TestCompleteLabyrinthProjectResolution pins the project resolution against
// the submit-time precedence (resolveLabyrinthTask): the config's
// labyrinth.project override wins over the line; without it the repo
// positional — the first positional word after the command word, wherever
// the flags sit — is made absolute and basenamed; and with neither, the
// probe offers nothing: a cwd-derived project would silently list the wrong
// project's tasks and complete into a ref `labyrinth show` refuses at
// submit — misleading candidates are worse than none. The first case is the
// positive control for the empty ones: the same no-override config does
// consult the probe once a repo is typed, so an empty answer there comes
// from the missing repo, not from a failed config load.
func TestCompleteLabyrinthProjectResolution(t *testing.T) {
	rows := []labyrinthTaskRow{{Slug: "slug-one", Status: "filed"}}
	cfg := writeLabyrinthCompletionConfig(t, "")
	cfgOverride := writeLabyrinthCompletionConfig(t, "proj-x")
	missing := filepath.Join(t.TempDir(), "gone.yaml")

	for _, c := range []struct {
		name         string
		words        []string
		want         []string
		wantProjects []string
	}{
		{
			"no override: the repo positional names the project",
			[]string{"run", "-c", cfg, "/home/dev/myrepo", "-l", ""},
			[]string{"slug-one"}, []string{"myrepo"},
		},
		{
			"the repo positional is the first word after the command, flags notwithstanding",
			[]string{"run", "-c", cfg, "-w", "flow", "/repo/two", "42", "-l", ""},
			[]string{"slug-one"}, []string{"two"},
		},
		{
			"a relative repo path is made absolute and basenamed",
			[]string{"run", "-c", cfg, "../sibling/repo-three", "-l", ""},
			[]string{"slug-one"}, []string{"repo-three"},
		},
		{
			"the override wins over the typed repo",
			[]string{"run", "-c", cfgOverride, "/home/dev/other-repo", "-l", ""},
			[]string{"slug-one"}, []string{"proj-x"},
		},
		{
			"the override covers a line with no repo typed",
			[]string{"run", "-c", cfgOverride, "-l", ""},
			[]string{"slug-one"}, []string{"proj-x"},
		},
		{
			"no override and no repo: nothing, the probe unasked",
			[]string{"run", "-c", cfg, "-l", ""},
			nil, nil,
		},
		{
			"an unloadable config: nothing, the probe unasked",
			[]string{"run", "-c", missing, "-l", ""},
			nil, nil,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			seen := stubLabyrinthRows(t, rows)
			if got := complete(c.words); !reflect.DeepEqual(got, c.want) {
				t.Errorf("complete(%q) = %q, want %q", c.words, got, c.want)
			}
			if !reflect.DeepEqual(*seen, c.wantProjects) {
				t.Errorf("the probe saw projects %v, want %v", *seen, c.wantProjects)
			}
		})
	}
}

// TestCompleteLabyrinthFileSuppression pins the mutual-exclusion guard: with
// -f/--file already on the typed line the -l value position answers
// nothing — the pair is mutually exclusive at parse, so completing a ref
// the run would refuse is noise — under either file spelling and wherever
// the file flag sits relative to the command, and the probe is never
// consulted. (Mirrors the depends-suppressed-by-append guard.)
func TestCompleteLabyrinthFileSuppression(t *testing.T) {
	cfg := writeLabyrinthCompletionConfig(t, "proj-x")
	rows := []labyrinthTaskRow{{Slug: "slug-one", Status: "filed"}}
	for _, c := range []struct {
		name  string
		words []string
	}{
		{"-f on the line", []string{"run", "-c", cfg, "-f", "prompt.md", "-l", ""}},
		{"--file on the line", []string{"run", "-c", cfg, "--file", "prompt.md", "-l", ""}},
		{"-f before the command", []string{"-f", "prompt.md", "-c", cfg, "-l", ""}},
	} {
		t.Run(c.name, func(t *testing.T) {
			seen := stubLabyrinthRows(t, rows)
			if got := complete(c.words); got != nil {
				t.Errorf("complete(%q) = %q, want nil — the pair is mutually exclusive at parse", c.words, got)
			}
			if len(*seen) != 0 {
				t.Errorf("the probe consulted %v under suppression", *seen)
			}
		})
	}
}

// TestCompleteLabyrinthProbeFailOpen pins the probe's failure contract: a
// dead labyrinth degrades at the seam to empty rows — the one shape every
// failure mode (missing binary, nonzero exit, unparseable JSON) resolves
// to below the seam — so the value position answers nil and the completion
// scripts fall back to shell file completion; and one tab press is exactly
// one probe call, the single `labyrinth list` exec filtered client-side,
// no double dial.
func TestCompleteLabyrinthProbeFailOpen(t *testing.T) {
	cfg := writeLabyrinthCompletionConfig(t, "proj-x")
	seen := stubLabyrinthRows(t, nil)
	if got := complete([]string{"run", "-c", cfg, "-l", ""}); got != nil {
		t.Errorf("complete(run -l) on a dead labyrinth = %q, want nil", got)
	}
	if len(*seen) != 1 {
		t.Errorf("the probe consulted %d times for one tab press, want exactly one exec", len(*seen))
	}
}
