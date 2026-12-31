package main

import (
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
)

// aliasPairs is the stamped alias set: each themed spelling and the
// original command word it dispatches to (cmd/wings/main.go's dispatch
// cases, originals first). Every alias test below walks this table.
var aliasPairs = [][2]string{
	{"fly", "run"},
	{"witness", "attach"},
	{"mend", "continue"},
	{"threads", "list"},
	{"vigil", "status"},
	{"melt", "wipe"},
	{"tower", "dash"},
	{"steer", "guide"},
}

// TestAliasDispatchParity pins the dispatch fall-through: each alias,
// invoked into an arity-only failure, dies with its original's canonical
// diagnostic — the alias reached the same handler, and the diagnostics
// keep their canonical command words (the metrics precedent), so nothing
// was spawned and no Temporal dial happened on the way out. usageFail's
// shape (diagnostic, blank line, usage text, exit 1) matches the
// TestMainUsageFail contract.
func TestAliasDispatchParity(t *testing.T) {
	for _, c := range []struct {
		name string
		args []string
		want string
	}{
		{"fly with no repo", []string{"fly"}, `run takes <repo-path> <issue-id> "<prompt>"`},
		{"mend bare", []string{"mend"}, `continue takes <workflow-id> "<prompt>"`},
		{"steer bare", []string{"steer"}, `guide takes <workflow-id> "<message>"`},
		{"witness without an id", []string{"witness"}, `attach takes <workflow-id>`},
		{"threads with a zero max", []string{"threads", "0"}, `list takes an optional maximum number of sessions (got "0")`},
		{"vigil with an extra word", []string{"vigil", "extra"}, "status takes no arguments"},
		{"melt without an id", []string{"melt"}, `wipe takes <workflow-id>`},
		{"tower with an unknown action", []string{"tower", "frobnicate"}, `unknown dash action "frobnicate" (start, stop, restart, status, list, foreground)`},
	} {
		t.Run(c.name, func(t *testing.T) {
			args := append([]string{"-c", validConfig(t)}, c.args...)
			stdout, stderr, code := runMainIn(t, "", args...)
			if code != 1 {
				t.Errorf("wings %v exit code = %d, want 1", c.args, code)
			}
			if stdout != "" {
				t.Errorf("wings %v stdout = %q, want empty", c.args, stdout)
			}
			if !strings.HasPrefix(stderr, c.want+"\n\n") {
				t.Errorf("wings %v stderr should start with %q followed by a blank line, got %q", c.args, c.want, stderr)
			}
			if !strings.HasSuffix(stderr, usage) {
				t.Errorf("wings %v stderr should end with the usage text, got %q", c.args, stderr)
			}
		})
	}
}

// TestAliasFlagGuards pins the parse-level parity: every flag a command
// accepts, its alias accepts, the guards that reject a command reject its
// alias, and every rejection message keeps its canonical wording (the
// diagnostics ruling) — accepting an alias spelling changes what parses,
// never what is printed.
func TestAliasFlagGuards(t *testing.T) {
	t.Run("run-scoped flags parse under fly", func(t *testing.T) {
		for _, c := range []struct {
			args     []string
			wantRest []string
		}{
			{[]string{"fly", "-p", "team", "/repo", "42", "do it"}, []string{"fly", "/repo", "42", "do it"}},
			{[]string{"fly", "-w", "tiny", "/repo", "42", "do it"}, []string{"fly", "/repo", "42", "do it"}},
			{[]string{"fly", "-folder", "/a", "/repo", "42", "do it"}, []string{"fly", "/repo", "42", "do it"}},
			{[]string{"fly", "-dep", "wf-2", "/repo", "42", "do it"}, []string{"fly", "/repo", "42", "do it"}},
			{[]string{"fly", "-task", "/t.md", "/repo", "42", "do it"}, []string{"fly", "/repo", "42", "do it"}},
			{[]string{"fly", "-f", "notes.md", "/repo", "42", "do it"}, []string{"fly", "/repo", "42", "do it"}},
			{[]string{"fly", "--skip-preflight", "/repo", "42", "do it"}, []string{"fly", "/repo", "42", "do it"}},
			// --dep-skip means nothing without the chain (the shared
			// --dep-skip-requires--dep rule), so it rides with -dep here
			// exactly as the run-shaped case in flags_test.go does.
			{[]string{"fly", "--dep-skip", "/repo", "42", "-dep", "wf-1", "do it"}, []string{"fly", "/repo", "42", "do it"}},
			{[]string{"fly", "-a", "wf-1", "carry on"}, []string{"fly", "carry on"}},
		} {
			if _, rest, err := parseFlags(c.args); err != nil {
				t.Errorf("parseFlags(%v): %v", c.args, err)
			} else if !reflect.DeepEqual(rest, c.wantRest) {
				t.Errorf("parseFlags(%v) rest = %v, want %v", c.args, rest, c.wantRest)
			}
		}
	})

	t.Run("mend takes continue's flags", func(t *testing.T) {
		for _, c := range []struct {
			args     []string
			wantRest []string
		}{
			{[]string{"mend", "-d", "wf-1", "carry on"}, []string{"mend", "wf-1", "carry on"}},
			{[]string{"mend", "-cli", "pi", "wf-1", "carry on"}, []string{"mend", "wf-1", "carry on"}},
		} {
			if _, rest, err := parseFlags(c.args); err != nil {
				t.Errorf("parseFlags(%v): %v", c.args, err)
			} else if !reflect.DeepEqual(rest, c.wantRest) {
				t.Errorf("parseFlags(%v) rest = %v, want %v", c.args, rest, c.wantRest)
			}
		}
	})

	t.Run("melt takes wipe's --yes, vigil takes status's -v, tower takes dash's --rotate-keys", func(t *testing.T) {
		if f, rest, err := parseFlags([]string{"melt", "--yes", "wf-1"}); err != nil || !f.yes {
			t.Errorf("parseFlags(melt --yes) = (yes %v, %v), want (true, nil)", f.yes, err)
		} else if !reflect.DeepEqual(rest, []string{"melt", "wf-1"}) {
			t.Errorf("parseFlags(melt --yes) rest = %v, want [melt wf-1]", rest)
		}
		if f, rest, err := parseFlags([]string{"vigil", "-v"}); err != nil || !f.verbose {
			t.Errorf("parseFlags(vigil -v) = (verbose %v, %v), want (true, nil)", f.verbose, err)
		} else if !reflect.DeepEqual(rest, []string{"vigil"}) {
			t.Errorf("parseFlags(vigil -v) rest = %v, want [vigil]", rest)
		}
		for _, c := range []struct {
			args     []string
			wantRest []string
		}{
			{[]string{"tower", "--rotate-keys"}, []string{"tower"}},
			{[]string{"--rotate-keys", "tower", "start"}, []string{"tower", "start"}},
		} {
			if f, rest, err := parseFlags(c.args); err != nil || !f.rotateKeys {
				t.Errorf("parseFlags(%v) = (rotateKeys %v, %v), want (true, nil)", c.args, f.rotateKeys, err)
			} else if !reflect.DeepEqual(rest, c.wantRest) {
				t.Errorf("parseFlags(%v) rest = %v, want %v", c.args, rest, c.wantRest)
			}
		}
	})

	t.Run("fly prefers the repo-local config like run", func(t *testing.T) {
		repo := t.TempDir()
		local := filepath.Join(repo, ".wings", "config.yaml")
		if err := os.MkdirAll(filepath.Dir(local), 0o755); err != nil {
			t.Fatal(err)
		}
		writeConfig(t, local)
		defaults := flags{configPath: defaultConfigPath, workflow: defaultWorkflowName}

		got, ok := runLocalConfigPath([]string{"fly", repo, "42", "do it"}, defaults)
		if !ok {
			t.Fatal("runLocalConfigPath should select the repo-local config for fly")
		}
		if got != local {
			t.Errorf("runLocalConfigPath = %q, want %q", got, local)
		}
		// The other aliases are not run: no repo-local preference.
		if _, ok := runLocalConfigPath([]string{"witness", repo}, defaults); ok {
			t.Error("runLocalConfigPath should only apply to run and fly")
		}
	})

	t.Run("rejections keep their canonical messages under aliases", func(t *testing.T) {
		for _, c := range []struct {
			args []string
			want string
		}{
			// The run-scoped sweep still catches the non-run spellings.
			{[]string{"threads", "-p", "team"}, "-p/--prefix only applies to run"},
			{[]string{"steer", "-p", "team", "wf-1", "hello"}, "-p/--prefix only applies to run"},
			{[]string{"witness", "-a", "wf-1"}, "-a/--append only applies to run"},
			{[]string{"witness", "-w", "tiny", "wf-1"}, "-w/--workflow only applies to a fresh run"},
			// steer and witness share guide and attach's posture: no run
			// options, no -cli, and -d stays refused — attach's blocking
			// is its whole purpose, witness is purely a spelling.
			{[]string{"witness", "-cli", "pi", "wf-1"}, "-cli/--cli only applies to run and continue"},
			{[]string{"witness", "-d", "wf-1"}, "-d/--detach only applies to a fresh run, continue, mend, and grade"},
			{[]string{"steer", "-d", "wf-1", "hello"}, "-d/--detach only applies to a fresh run, continue, mend, and grade"},
			// --yes stays wipe's alone; --rotate-keys stays the boot faces'
			// alone — every non-boot face rejects with the canonical
			// message, aliases included.
			{[]string{"vigil", "--yes"}, "--yes only applies to wings wipe <workflow-id>"},
			{[]string{"mend", "--yes", "wf-1", "carry on"}, "--yes only applies to wings wipe <workflow-id>"},
			{[]string{"fly", "--rotate-keys", "/repo", "42", "do it"}, "--rotate-keys only applies to wings dash, tower, and metrics"},
			{[]string{"tower", "status", "--rotate-keys"}, "--rotate-keys only applies to wings dash, tower, and metrics"},
			// -v stays status's verbose switch; -t stays refused on run.
			{[]string{"threads", "-v"}, "verbose only applies to wings status"},
		} {
			if _, _, err := parseFlags(c.args); err == nil || err.Error() != c.want {
				t.Errorf("parseFlags(%v) err = %v, want %q", c.args, err, c.want)
			}
		}
	})

	t.Run("fly rejects run's -t like run", func(t *testing.T) {
		const runRejection = "-t/--type does not apply to wings run — the worker it starts comes untyped (both pollers); type one with `wings worker start -t <type>`"
		for _, args := range [][]string{
			{"fly", "-t", "dev"},
			{"fly", "--type=test"},
		} {
			if _, _, err := parseFlags(args); err == nil || err.Error() != runRejection {
				t.Errorf("parseFlags(%v) err = %v, want %q", args, err, runRejection)
			}
		}
	})
}

// TestAliasCompletionProbe pins the completion surface under the Q1
// ruling: command-name completion offers both spellings (the aliases are
// commandHelp keys; the originals are not suppressed — metrics stays the
// one hidden word), and the id, action, and flag-value positions answer
// alias spellings exactly like their originals.
func TestAliasCompletionProbe(t *testing.T) {
	var aliases, originals []string
	for _, pair := range aliasPairs {
		aliases = append(aliases, pair[0])
		originals = append(originals, pair[1])
	}

	t.Run("command completion offers both spellings", func(t *testing.T) {
		offered := complete(nil)
		for _, word := range append(slices.Clone(aliases), originals...) {
			if !slices.Contains(offered, word) {
				t.Errorf("complete(nil) does not offer %q — both spellings must be offered", word)
			}
		}
		if slices.Contains(offered, "metrics") {
			t.Error("complete(nil) offers metrics — the hidden compatibility alias must stay the one suppressed word")
		}
		// The originals stay offered by their own prefixes too, while the
		// hidden one answers nothing even by prefix.
		if got := complete([]string{"ru"}); !slices.Equal(got, []string{"run"}) {
			t.Errorf("complete(ru) = %q, want [run] — the original is not suppressed", got)
		}
		if got := complete([]string{"fl"}); !slices.Equal(got, []string{"fly"}) {
			t.Errorf("complete(fl) = %q, want [fly]", got)
		}
		if got := complete([]string{"met"}); got != nil {
			t.Errorf("complete(met) = %q, want nil — metrics is offered nowhere", got)
		}
	})

	t.Run("id and action positions answer alias spellings", func(t *testing.T) {
		live := &idSourceSpy{ids: []string{"wf-live-2", "wf-live-1"}}
		recent := &idSourceSpy{ids: []string{"wf-old-2", "wf-live-1", "wf-old-1"}}
		stubIDSources(t, live, recent)
		wantActions := slices.Clone(metricsActions)
		sort.Strings(wantActions)

		for _, c := range []struct {
			words []string
			want  []string
		}{
			// witness and steer offer running ids like attach and guide.
			{[]string{"witness", ""}, []string{"wf-live-1", "wf-live-2"}},
			{[]string{"steer", "wf-l"}, []string{"wf-live-1", "wf-live-2"}},
			// mend and melt offer recent ids like continue and wipe.
			{[]string{"mend", ""}, []string{"wf-live-1", "wf-old-1", "wf-old-2"}},
			{[]string{"melt", "zz"}, nil},
			// tower offers the dash actions; threads takes no id at all.
			{[]string{"tower", ""}, wantActions},
			{[]string{"threads", ""}, nil},
			// A filled id position saturates, as on the originals.
			{[]string{"mend", "wf-1", ""}, nil},
			{[]string{"witness", "wf-1", ""}, nil},
		} {
			if got := complete(c.words); !reflect.DeepEqual(got, c.want) {
				t.Errorf("complete(%q) = %q, want %q", c.words, got, c.want)
			}
		}
	})

	t.Run("fly's flag value positions offer live ids like run", func(t *testing.T) {
		spy := &idSourceSpy{ids: []string{"wf-1"}}
		stubFlagValueIDs(t, spy)

		for _, words := range [][]string{
			{"fly", "-a", ""},
			{"fly", "-dep", ""},
		} {
			if got := complete(words); !slices.Equal(got, []string{"wf-1"}) {
				t.Errorf("complete(%q) = %q, want [wf-1] — fly's value positions ride run's id source", words, got)
			}
		}
		// Off the run/fly scope the value position answers nothing, as on
		// the originals.
		if got := complete([]string{"melt", "-a", ""}); got != nil {
			t.Errorf("complete(melt -a) = %q, want nil — -a parses under run alone", got)
		}
	})
}

// TestAliasHelpSurfaces pins the help posture under the Q1 ruling: the
// root usage screen's command rows are keyed to the eight themed aliases
// and none of the eight original command words appears as a row — but
// unlisted is not scrubbed: the originals stay in the screen's prose (the
// EXAMPLES keep their canonical invocations) and every original keeps
// dispatching with its own unchanged --help screen behind its own
// spelling. Each alias answers --help with a pointer to its original's
// full reference, and the dash screen's compatibility sentence covers
// tower alongside metrics.
func TestAliasHelpSurfaces(t *testing.T) {
	t.Run("the root usage screen lists the aliases, not the originals", func(t *testing.T) {
		for _, pair := range aliasPairs {
			alias, original := pair[0], pair[1]
			if !regexp.MustCompile(`(?m)^  ` + regexp.QuoteMeta(alias) + `\b`).MatchString(usage) {
				t.Errorf("the root usage screen has no command row for the alias %q", alias)
			}
			if regexp.MustCompile(`(?m)^  ` + regexp.QuoteMeta(original) + `\b`).MatchString(usage) {
				t.Errorf("the root usage screen still lists the original command %q — the aliases are the listed spellings", original)
			}
		}
		// Unlisted is not removed: the Q1 ruling keeps the originals'
		// --help screens and prose untouched — only the root screen's
		// rows move to the alias spellings. The screen's EXAMPLES still
		// invoke the canonical words.
		if !strings.Contains(usage, "wings run ./my-repo") {
			t.Error("the root usage screen scrubbed the canonical example — originals are unlisted as rows, not removed from the screen's prose")
		}
	})

	t.Run("every alias answers --help with a pointer screen", func(t *testing.T) {
		for _, pair := range aliasPairs {
			alias, original := pair[0], pair[1]
			screen := commandHelp[alias]
			if screen == "" {
				t.Errorf("commandHelp has no screen for the alias %q — wings %s --help would print nothing", alias, alias)
				continue
			}
			if !strings.Contains(screen, "alias of wings "+original) {
				t.Errorf("the %q help screen does not name its original with an \"alias of wings %s\" pointer: %q", alias, original, screen)
			}
			if want := `Use "wings ` + original + ` --help" for the full reference.`; !strings.Contains(screen, want) {
				t.Errorf("the %q help screen does not point at the full reference (%q): %q", alias, want, screen)
			}
			for _, spelling := range []string{"--help", "-h", "help"} {
				stdout, stderr, code := runMainIn(t, "", alias, spelling)
				if code != 0 {
					t.Errorf("wings %s %s exit code = %d, want 0", alias, spelling, code)
				}
				if stderr != "" {
					t.Errorf("wings %s %s stderr = %q, want empty", alias, spelling, stderr)
				}
				if stdout != screen {
					t.Errorf("wings %s %s stdout = %q, want the alias's own help screen", alias, spelling, stdout)
				}
			}
		}
	})

	t.Run("originals keep their own screens", func(t *testing.T) {
		for _, pair := range aliasPairs {
			original := pair[1]
			if commandHelp[original] == "" {
				t.Errorf("commandHelp lost the original %q screen", original)
				continue
			}
			stdout, stderr, code := runMainIn(t, "", original, "--help")
			if code != 0 {
				t.Errorf("wings %s --help exit code = %d, want 0", original, code)
			}
			if stderr != "" {
				t.Errorf("wings %s --help stderr = %q, want empty", original, stderr)
			}
			if stdout != commandHelp[original] {
				t.Errorf("wings %s --help stdout = %q, want the command's unchanged help screen", original, stdout)
			}
		}
	})

	t.Run("the dash screen names its tower alias", func(t *testing.T) {
		if !strings.Contains(dashHelp, "tower") {
			t.Error("dashHelp does not mention tower — the compatibility-alias sentence must cover it")
		}
	})
}
