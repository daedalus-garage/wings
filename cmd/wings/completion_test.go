package main

import (
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/daedalus-garage/wings/internal/config"
)

// TestCompleteTopLevelCommands pins the empty-line and prefix behavior of the
// probe at the command position: with nothing typed it offers every
// help-screened command exactly once, sorted — commandHelp is the single
// source, so a command added once is help-screened and completed together —
// except the dash command's hidden "metrics" alias: accepted everywhere,
// offered nowhere. A partial word narrows the listing. Global flags before
// the cursor are skipped wherever they sit (the "--name=value" form
// included), never mistaken for the command.
func TestCompleteTopLevelCommands(t *testing.T) {
	var want []string
	for name := range commandHelp {
		if name == "metrics" {
			continue // the dash command's hidden compatibility alias
		}
		want = append(want, name)
	}
	sort.Strings(want)

	for _, c := range []struct {
		words []string
		want  []string
	}{
		{nil, want},
		{[]string{""}, want},
		{[]string{"wo"}, []string{"worker"}},
		{[]string{"das"}, []string{"dash"}},
		{[]string{"met"}, nil}, // the hidden alias is not offered, even by its own prefix
		{[]string{"ver"}, []string{"version"}},
		{[]string{"zzz"}, nil},
		// A global flag and its value, in either spelling form, precede the
		// command and are consumed by the scan.
		{[]string{"-c", "cfg.yaml", ""}, want},
		{[]string{"--config", "cfg.yaml", ""}, want},
		{[]string{"--config=cfg.yaml", ""}, want},
		{[]string{"-d", "wo"}, []string{"worker"}},
	} {
		if got := complete(c.words); !reflect.DeepEqual(got, c.want) {
			t.Errorf("complete(%q) = %q, want %q", c.words, got, c.want)
		}
	}
}

// TestCompleteNoSecondPositional pins that the probe answers nothing once a
// command is on the line and the next position is not one it completes:
// run/continue take paths and prompts the shell's file completion serves,
// and an unknown first word is not a completion context at all.
func TestCompleteNoSecondPositional(t *testing.T) {
	for _, words := range [][]string{
		{"run", ""},
		{"run", "/repo", ""},
		{"continue", "wf-1", ""},
		{"frobnicate", ""},
		{"worker", "status", ""},
		{"worker", "restart", "alpha", ""},
	} {
		if got := complete(words); got != nil {
			t.Errorf("complete(%q) = %q, want nil", words, got)
		}
	}
}

// TestCompleteWorkerActions pins the worker subcommand position: the probe
// offers exactly the dispatched workerActions (sorted) — the same table the
// unknown-action diagnostic names — filtered by the partial word, and
// nothing for a word that dispatch would reject.
func TestCompleteWorkerActions(t *testing.T) {
	sorted := append([]string(nil), workerActions...)
	sort.Strings(sorted)

	for _, c := range []struct {
		words []string
		want  []string
	}{
		{[]string{"worker", ""}, sorted},
		{[]string{"-c", "cfg.yaml", "worker", ""}, sorted},
		{[]string{"worker", "re"}, []string{"report", "restart"}},
		{[]string{"worker", "sta"}, []string{"start", "status"}},
		{[]string{"worker", "dance"}, nil},
	} {
		if got := complete(c.words); !reflect.DeepEqual(got, c.want) {
			t.Errorf("complete(%q) = %q, want %q", c.words, got, c.want)
		}
	}
}

// TestCompleteRestartTargets pins the record-driven restart-target position:
// the record-spelling "all" plus every worker with a config record on file,
// running or not — read from daemonDir at completion time, so a worker
// started later is offered without reinstalling anything. A missing daemon
// directory is nothing on record, not an error: "all" alone is offered.
func TestCompleteRestartTargets(t *testing.T) {
	reset := daemonDir
	t.Cleanup(func() { daemonDir = reset })
	daemonDir = t.TempDir()
	for _, name := range []string{"alpha", "forge"} {
		if err := os.WriteFile(filepath.Join(daemonDir, "worker-"+name+".conf"), []byte("x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// Non-record files in the daemon directory are not worker names.
	if err := os.WriteFile(filepath.Join(daemonDir, "worker-alpha.pid"), []byte("123\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	for _, c := range []struct {
		words []string
		want  []string
	}{
		{[]string{"worker", "restart", ""}, []string{"all", "alpha", "forge"}},
		{[]string{"worker", "restart", "all"}, []string{"all"}},
		{[]string{"worker", "restart", "alp"}, []string{"alpha"}},
		{[]string{"worker", "restart", "zz"}, nil},
	} {
		if got := complete(c.words); !reflect.DeepEqual(got, c.want) {
			t.Errorf("complete(%q) = %q, want %q", c.words, got, c.want)
		}
	}

	daemonDir = filepath.Join(t.TempDir(), "gone")
	if got := complete([]string{"worker", "restart", ""}); !reflect.DeepEqual(got, []string{"all"}) {
		t.Errorf("complete(restart, missing daemon dir) = %q, want [all]", got)
	}
}

// TestCompleteFlags pins the flag position: every unused spelling matching
// the partial word is offered, sorted; a flag already used — by either of
// its spellings — is suppressed, so the same option is never offered twice;
// and the word after a value-taking flag is that flag's value, which the
// probe answers with nothing (the shell's file completion serves it).
func TestCompleteFlags(t *testing.T) {
	allFlags := make([]string, 0, len(flagTable))
	for spelling := range flagTable {
		allFlags = append(allFlags, spelling)
	}
	sort.Strings(allFlags)

	for _, c := range []struct {
		words []string
		want  []string
	}{
		{[]string{"-"}, allFlags},
		{[]string{"--co"}, []string{"--config", "--cot", "--cot-n"}},
		{[]string{"run", "--det"}, []string{"--detach"}},
		// Flag completion is command-scoped, and a single-dash prefix includes
		// both long and short spellings from that command's surface.
		{[]string{"wipe", "wf-1", "--yes", "-"}, []string{"--config", "--help", "-c", "-h"}},
		// A double-dash prefix keeps only the command's long spellings.
		{[]string{"wipe", "wf-1", "-c", "cfg.yaml", "--"}, []string{"--help", "--yes"}},
		// The dependency flags complete like any value-taking flag: by
		// prefix. --dep-skip's VALUE position offers nothing — it is a
		// tri-state boolean — and the id-source pins for --depends live in
		// completion_ids_test.go.
		{[]string{"run", "--dep"}, []string{"--dep-skip", "--depends"}},
		// -dep already used: neither spelling is offered again, and the
		// command-scoped surface excludes flags belonging to other commands.
		{[]string{"run", "-dep", "wf-1", "-"}, []string{
			"--append", "--cli", "--config", "--dep-skip", "--detach",
			"--file", "--folder", "--help", "--labyrinth", "--prefix",
			"--skip-preflight", "--task", "--wait", "--workflow", "-a", "-c",
			"-cli", "-d", "-dep-skip", "-f", "-folder", "-h", "-l", "-p",
			"-task", "-w",
		}},
		// The word after a value-taking flag is being completed as that
		// flag's value — no candidates.
		{[]string{"-f", ""}, nil},
		{[]string{"--file", ""}, nil},
		{[]string{"run", "-cli", ""}, []string{"aider", "claude", "codex", "hands", "opencode", "pi"}},
		// -cot-n is value-taking too: its value position answers with
		// nothing.
		{[]string{"log", "wf-1", "-cot", "--cot-n", ""}, nil},
	} {
		if got := complete(c.words); !reflect.DeepEqual(got, c.want) {
			t.Errorf("complete(%q) = %q, want %q", c.words, got, c.want)
		}
	}
}

// TestCompleteInitProfiles pins the init profile position: both profiles on
// an empty word, narrowed by the partial one, and — because the profiles
// compose — a line already carrying one profile still offers the other,
// while the saturated line answers nothing: a third profile argument is a
// usage failure, so there is nothing left to complete. Global flags before
// the command change nothing.
func TestCompleteInitProfiles(t *testing.T) {
	for _, c := range []struct {
		words []string
		want  []string
	}{
		{[]string{"init", ""}, []string{"prompt", "tiny"}},
		{[]string{"init", "t"}, []string{"tiny"}},
		{[]string{"-c", "cfg.yaml", "init", ""}, []string{"prompt", "tiny"}},
		{[]string{"init", "prompt", ""}, []string{"tiny"}},
		{[]string{"init", "tiny", ""}, []string{"prompt"}},
		{[]string{"init", "tiny", "p"}, []string{"prompt"}},
		{[]string{"init", "prompt", "tiny", ""}, nil},
	} {
		if got := complete(c.words); !reflect.DeepEqual(got, c.want) {
			t.Errorf("complete(%q) = %q, want %q", c.words, got, c.want)
		}
	}
}

// TestCompleteCompletionShells pins the completion shell position: the two
// shells completionScript installs, one argument deep — a second shell
// argument is a usage failure, so the position past it answers nothing, and
// neither does a shell the dispatch would reject.
func TestCompleteCompletionShells(t *testing.T) {
	for _, c := range []struct {
		words []string
		want  []string
	}{
		{[]string{"completion", ""}, []string{"bash", "install", "zsh"}},
		{[]string{"completion", "z"}, []string{"zsh"}},
		{[]string{"completion", "i"}, []string{"install"}},
		{[]string{"completion", "tcsh"}, nil},
		{[]string{"completion", "bash", ""}, nil},
	} {
		if got := complete(c.words); !reflect.DeepEqual(got, c.want) {
			t.Errorf("complete(%q) = %q, want %q", c.words, got, c.want)
		}
	}
}

// TestCompleteRestartTargetFlags pins that the only flag offered in the
// restart-target position is --all: the record-driven restart invocations
// reject the global flags outright, so offering them would complete a line
// parseFlags hard-errors on.
func TestCompleteRestartTargetFlags(t *testing.T) {
	for _, c := range []struct {
		words []string
		want  []string
	}{
		{[]string{"worker", "restart", "--a"}, []string{"--all"}},
		{[]string{"worker", "restart", "-"}, []string{"--all"}},
		{[]string{"worker", "restart", "--config"}, nil},
	} {
		if got := complete(c.words); !reflect.DeepEqual(got, c.want) {
			t.Errorf("complete(%q) = %q, want %q", c.words, got, c.want)
		}
	}
}

// TestCompletePositionalWordsSkipFlags pins the positional-tail filter both
// argument positions apply: a global flag (either spelling, the "=" form
// included) between the command and its arguments never counts toward the
// init profile saturation or the worker action/target positions — parseFlags
// strips the global flags from anywhere, so `init -c cfg.yaml prompt` is a
// legal one-profile line and `worker -c cfg.yaml restart` is a restart line,
// not a saturated one the probe would answer with nothing.
func TestCompletePositionalWordsSkipFlags(t *testing.T) {
	// The worker restart-target cases read the recorded workers from
	// daemonDir, seeded like TestCompleteRestartTargets's.
	reset := daemonDir
	t.Cleanup(func() { daemonDir = reset })
	daemonDir = t.TempDir()
	for _, name := range []string{"arete", "forge"} {
		if err := os.WriteFile(filepath.Join(daemonDir, "worker-"+name+".conf"), []byte("x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	targets := []string{"all", "arete", "forge"}

	for _, c := range []struct {
		words []string
		want  []string
	}{
		{[]string{"init", "-c", "cfg.yaml", ""}, []string{"prompt", "tiny"}},
		{[]string{"init", "--config=cfg.yaml", ""}, []string{"prompt", "tiny"}},
		{[]string{"init", "prompt", "-c", "cfg.yaml", ""}, []string{"tiny"}},
		{[]string{"init", "-c", "cfg.yaml", "prompt", "tiny", ""}, nil},
		{[]string{"worker", "-c", "cfg.yaml", ""}, sortedWorkerActions()},
		// The "=" form must be stripped too: unstripped, it saturates the
		// action position and the probe answers nothing.
		{[]string{"worker", "--config=cfg.yaml", ""}, sortedWorkerActions()},
		{[]string{"worker", "-c", "cfg.yaml", "restart", ""}, targets},
		{[]string{"worker", "restart", "-c", "cfg.yaml", ""}, targets},
	} {
		if got := complete(c.words); !reflect.DeepEqual(got, c.want) {
			t.Errorf("complete(%q) = %q, want %q", c.words, got, c.want)
		}
	}
}

// withoutNames returns spellings whose semantic flag name is not in names.
func withoutNames(spellings []string, names ...string) []string {
	drop := map[string]bool{}
	for _, n := range names {
		drop[n] = true
	}
	var out []string
	for _, s := range spellings {
		if !drop[flagTable[s].name] {
			out = append(out, s)
		}
	}
	return out
}

// TestCompletionScript pins the installer surface: bash and zsh each get a
// script that feeds the shell's tab press to the __complete probe (so an
// installed script self-updates with the binary), and an unknown shell
// yields nothing — the dispatch, not this function, is what rejects it.
func TestCompletionScript(t *testing.T) {
	bash := completionScript("bash")
	if !strings.Contains(bash, "__complete") || !strings.Contains(bash, "complete -o default") {
		t.Errorf("bash script should wire tab to __complete via complete -o default, got %q", bash)
	}
	zsh := completionScript("zsh")
	if !strings.Contains(zsh, "__complete") || !strings.Contains(zsh, "compadd") {
		t.Errorf("zsh script should wire tab to __complete via compadd, got %q", zsh)
	}
	// The rename's installer contract: both scripts name the helper and the
	// binary with the wings spelling — an installer still carrying the
	// pre-rename name wires tab completion to a binary that no longer
	// exists. The legacy binary name is rebuilt from fragments because the
	// rename's grep gate keeps every legacy literal out of the tree.
	legacyBinary := "dae" + "dalus"
	for _, script := range []string{bash, zsh} {
		if !strings.Contains(script, "__wings_complete") || !strings.Contains(script, " wings") {
			t.Errorf("script should register __wings_complete against the wings binary, got %q", script)
		}
		if strings.Contains(script, legacyBinary) {
			t.Errorf("script still carries the pre-rename binary name: %q", script)
		}
	}
	if bash == zsh {
		t.Error("bash and zsh scripts should differ")
	}
	if got := completionScript("tcsh"); got != "" {
		t.Errorf("completionScript(tcsh) = %q, want empty", got)
	}
}

// TestCompletionInstallTo pins the fpath install: the completion lands in
// the first writable directory of the given fpath, skipping missing and
// unwritable entries, named for compinit's autoload (_wings) and carrying
// the #compdef header that registers it.
func TestCompletionInstallTo(t *testing.T) {
	root := t.TempDir()
	missing := filepath.Join(root, "missing")
	locked := filepath.Join(root, "locked")
	writable := filepath.Join(root, "writable")
	for _, dir := range []string{locked, writable} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(locked, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(locked, 0o755) })

	path, err := installCompletionTo([]string{missing, locked, writable})
	if err != nil {
		t.Fatalf("installCompletionTo: %v", err)
	}
	if path != filepath.Join(writable, completionZshFile) {
		t.Errorf("installed to %q, want %q", path, filepath.Join(writable, completionZshFile))
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(body), "#compdef wings\n") {
		t.Errorf("completion body should open with the #compdef registration, got %q", body)
	}
	if !strings.Contains(string(body), "__complete") {
		t.Errorf("completion body should call the __complete probe, got %q", body)
	}
	if _, err := installCompletionTo([]string{missing, locked}); err == nil {
		t.Error("installCompletionTo over an all-unwritable fpath should fail")
	}
}

// TestEnsureCompletion pins the silent self-heal: a missing completion file
// is created and reported (a new file needs the compinit caches cleared),
// an already-current file is left alone unreported, and a stale body is
// refreshed in place without reporting.
func TestEnsureCompletion(t *testing.T) {
	omz := filepath.Join(t.TempDir(), ".oh-my-zsh", "custom", "completions")
	path := filepath.Join(omz, completionZshFile)

	if !ensureCompletionIn(omz) {
		t.Fatal("ensureCompletionIn should report a first-time creation")
	}
	if body, err := os.ReadFile(path); err != nil || string(body) != completionZshBody {
		t.Fatalf("completion file = %q, %v; want the completion body", body, err)
	}

	if ensureCompletionIn(omz) {
		t.Error("ensureCompletionIn should not report an already-current file")
	}

	if err := os.WriteFile(path, []byte("# stale body"), 0o644); err != nil {
		t.Fatal(err)
	}
	if ensureCompletionIn(omz) {
		t.Error("ensureCompletionIn should not report a content refresh")
	}
	if body, err := os.ReadFile(path); err != nil || string(body) != completionZshBody {
		t.Fatalf("stale body was not refreshed in place: %q, %v", body, err)
	}
}

// TestMainCompleteProbe pins the hidden probe end to end in a subprocess:
// one candidate per line and nothing else, exit 0, from a directory with no
// config — the probe answers before flags are parsed or a config is
// resolved, because its words are candidates, not arguments.
func TestMainCompleteProbe(t *testing.T) {
	var want []string
	for name := range commandHelp {
		if name == "metrics" {
			continue // the dash command's hidden compatibility alias
		}
		want = append(want, name)
	}
	sort.Strings(want)
	wantOut := strings.Join(want, "\n") + "\n"

	dir := t.TempDir()
	stdout, stderr, code := runMainIn(t, dir, "__complete", "")
	if code != 0 {
		t.Errorf("wings __complete exit code = %d, want 0", code)
	}
	if stderr != "" {
		t.Errorf("wings __complete stderr = %q, want empty", stderr)
	}
	if stdout != wantOut {
		t.Errorf("wings __complete stdout = %q, want every command one per line (%q)", stdout, wantOut)
	}

	// The alias answers nothing at the command position — end to end.
	stdout, _, code = runMainIn(t, dir, "__complete", "met")
	if code != 0 || stdout != "" {
		t.Errorf("wings __complete met = (exit %d) %q, want nothing — the metrics alias is offered nowhere", code, stdout)
	}
	// ...while its actions still complete once typed.
	stdout, _, code = runMainIn(t, dir, "__complete", "metrics", "")
	if code != 0 || stdout != strings.Join([]string{"foreground", "list", "restart", "start", "status", "stop"}, "\n")+"\n" {
		t.Errorf("wings __complete metrics = (exit %d) %q, want the dash actions one per line", code, stdout)
	}

	stdout, _, code = runMainIn(t, dir, "__complete", "worker", "")
	if code != 0 || stdout != strings.Join(sortedWorkerActions(), "\n")+"\n" {
		t.Errorf("wings __complete worker = (exit %d) %q, want the worker actions one per line", code, stdout)
	}

	stdout, _, code = runMainIn(t, dir, "__complete", "--config=cfg.yaml", "wo")
	if code != 0 || stdout != "worker\n" {
		t.Errorf("wings __complete --config=cfg.yaml wo = (exit %d) %q, want worker", code, stdout)
	}

	stdout, _, code = runMainIn(t, dir, "__complete", "init", "")
	if code != 0 || stdout != "prompt\ntiny\n" {
		t.Errorf("wings __complete init = (exit %d) %q, want init's profiles one per line", code, stdout)
	}

	stdout, _, code = runMainIn(t, dir, "__complete", "completion", "z")
	if code != 0 || stdout != "zsh\n" {
		t.Errorf("wings __complete completion z = (exit %d) %q, want zsh", code, stdout)
	}
}

// TestMainCompletionCommand pins the completion subcommand end to end:
// bash/zsh print exactly completionScript's bytes with exit 0 and no
// config needed; a missing or unknown shell, or an extra argument, is a
// usage failure.
func TestMainCompletionCommand(t *testing.T) {
	stdout, stderr, code := runMainIn(t, "", "completion", "bash")
	if code != 0 || stderr != "" || stdout != completionScript("bash") {
		t.Errorf("wings completion bash = (exit %d) stdout %q stderr %q, want the bash script", code, stdout, stderr)
	}
	// Config-exempt like version and init: a missing -c config must not
	// stand between an rc file and its completion script.
	stdout, _, code = runMainIn(t, "", "-c", filepath.Join(t.TempDir(), "no-such.yaml"), "completion", "zsh")
	if code != 0 || stdout != completionScript("zsh") {
		t.Errorf("wings completion zsh (missing config) = (exit %d) %q, want the zsh script", code, stdout)
	}

	const diagnostic = "completion takes bash, zsh, or install"
	for _, args := range [][]string{
		{"completion"},
		{"completion", "tcsh"},
		{"completion", "bash", "zsh"},
	} {
		full := append([]string{"-c", validConfig(t)}, args...)
		stdout, stderr, code := runMainIn(t, "", full...)
		if code != 1 {
			t.Errorf("wings %v exit code = %d, want 1", args, code)
		}
		if stdout != "" {
			t.Errorf("wings %v stdout = %q, want empty", args, stdout)
		}
		if !strings.HasPrefix(stderr, diagnostic+"\n\n") || !strings.HasSuffix(stderr, usage) {
			t.Errorf("wings %v stderr = %q, want the diagnostic then the usage text", args, stderr)
		}
	}
}

// TestMainCompletionHelp pins that completion's help screen answers the
// same --help/-h/help spellings every other dispatched command does, with
// no config of its own.
func TestMainCompletionHelp(t *testing.T) {
	for _, spelling := range []string{"--help", "-h", "help"} {
		stdout, stderr, code := runMainIn(t, "", "completion", spelling)
		if code != 0 {
			t.Errorf("wings completion %s exit code = %d, want 0", spelling, code)
		}
		if stderr != "" {
			t.Errorf("wings completion %s stderr = %q, want empty", spelling, stderr)
		}
		if stdout != commandHelp["completion"] {
			t.Errorf("wings completion %s stdout = %q, want the completion help screen", spelling, stdout)
		}
	}
}

// sortedWorkerActions is workerActions as the probe lists them: sorted.
func sortedWorkerActions() []string {
	sorted := append([]string(nil), workerActions...)
	sort.Strings(sorted)
	return sorted
}

// TestCompleteValueCandidates pins the value sources introduced for flags
// whose values are selected from Wings-owned data. The live-id source is
// stubbed, as in the other completion tests; flow and agent names come from
// the registries the parser validates against, and worker names come from
// the same records used by worker restart.
func TestCompleteValueCandidates(t *testing.T) {
	oldLive := liveWorkflowIDs
	oldDaemonDir := daemonDir
	t.Cleanup(func() {
		liveWorkflowIDs = oldLive
		daemonDir = oldDaemonDir
	})
	liveWorkflowIDs = func(string, []string) []string { return []string{"wings-alpha", "wings-beta"} }
	daemonDir = t.TempDir()
	for _, name := range []string{"worker-zeta.conf", "worker-alpha.conf"} {
		if err := os.WriteFile(filepath.Join(daemonDir, name), []byte("config\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	flows := make([]string, 0, len(workflowRegistry))
	for name := range workflowRegistry {
		flows = append(flows, name)
	}
	sort.Strings(flows)
	agents := append([]string(nil), config.Agents()...)
	sort.Strings(agents)

	for _, c := range []struct {
		name  string
		words []string
		want  []string
	}{
		{"workflow", []string{"run", "-w", ""}, flows},
		{"agent", []string{"run", "-cli", ""}, agents},
		{"workflow alias", []string{"fly", "-w", ""}, flows},
		{"worker type", []string{"worker", "start", "-t", ""}, []string{"dev", "test"}},
		{"recorded dash worker", []string{"dash", "list", "--worker", ""}, []string{"alpha", "zeta"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := complete(c.words); !reflect.DeepEqual(got, c.want) {
				t.Errorf("complete(%q) = %q, want %q", c.words, got, c.want)
			}
		})
	}
}

// TestCompletePreCommandValueCandidates pins value completion before the
// command word is present. Global flags parse anywhere, so the candidate
// source must not require `run` to have already appeared. Append mode is the
// one intentional exception: it rejects -dep, so its candidates are empty.
func TestCompletePreCommandValueCandidates(t *testing.T) {
	spy := &idSourceSpy{ids: []string{"wings-alpha", "wings-beta"}}
	stubFlagValueIDs(t, spy)

	for _, c := range []struct {
		words []string
		want  []string
	}{
		{[]string{"-dep", ""}, []string{"wings-alpha", "wings-beta"}},
		{[]string{"-a", ""}, []string{"wings-alpha", "wings-beta"}},
		{[]string{"-w", ""}, func() []string {
			want := make([]string, 0, len(workflowRegistry))
			for name := range workflowRegistry {
				want = append(want, name)
			}
			sort.Strings(want)
			return want
		}()},
		{[]string{"-a", "wings-alpha", "-dep", ""}, nil},
	} {
		if got := complete(c.words); !reflect.DeepEqual(got, c.want) {
			t.Errorf("complete(%q) = %q, want %q", c.words, got, c.want)
		}
	}
}

// TestCompleteCommandScopedFlags pins the accepted spelling set for every
// command and subcommand. The expected sets are the CLI's command-local
// guard surface, plus the universal help spellings. Keeping the full sets
// here catches both wrong offers and omissions of local flags.
func TestCompleteCommandScopedFlags(t *testing.T) {
	global := []string{"-c", "--config", "-w", "--workflow", "-d", "--detach", "-p", "--prefix", "-cli", "--cli", "-folder", "--folder", "-dep", "--depends", "-task", "--task", "-f", "--file", "-l", "--labyrinth", "-a", "--append", "-t", "--type", "--skip-preflight", "-dep-skip", "--dep-skip", "--wait", "--yes", "--status", "-cot", "--cot", "-cot-n", "--cot-n", "--rotate-keys", "-v", "--verbose"}
	longOnly := func(spellings []string) []string {
		var out []string
		for _, spelling := range spellings {
			if strings.HasPrefix(spelling, "--") {
				out = append(out, spelling)
			}
		}
		return out
	}
	sets := map[string][]string{
		"run":               {"-c", "--config", "-w", "--workflow", "-d", "--detach", "--wait", "-p", "--prefix", "-cli", "--cli", "-folder", "--folder", "-dep", "--depends", "-task", "--task", "-f", "--file", "-l", "--labyrinth", "-a", "--append", "--skip-preflight", "-dep-skip", "--dep-skip"},
		"continue":          {"-c", "--config", "-d", "--detach", "-cli", "--cli"},
		"guide":             {"-c", "--config", "--wait"},
		"attach":            {"-c", "--config"},
		"list":              {"-c", "--config"},
		"status":            {"-c", "--config", "-v", "--verbose"},
		"log":               {"-cot", "--cot", "-cot-n", "--cot-n", "--status"},
		"wipe":              {"-c", "--config", "--yes"},
		"worker":            {"-c", "--config", "-t", "--type"},
		"worker start":      {"-c", "--config", "-t", "--type"},
		"worker stop":       {"-c", "--config"},
		"worker status":     {},
		"worker restart":    {"-c", "--config", "-t", "--type", "--all", "-f", "--force"},
		"worker foreground": {"-c", "--config", "-t", "--type"},
		"worker wakeup":     {"-c", "--config"},
		"worker report":     {"-c", "--config", "--json", "--table"},
		"dash":              {"-c", "--config", "--no-auth", "--reset-pw", "--rotate-keys"},
		"dash start":        {"-c", "--config", "--no-auth", "--reset-pw", "--rotate-keys"},
		"dash restart":      {"-c", "--config", "--no-auth", "--reset-pw", "--rotate-keys"},
		"dash status":       {},
		"dash stop":         {},
		"dash list":         {"--worker", "--page", "--json"},
		"dash foreground":   {},
		"init":              {},
		"config":            {},
		"version":           {},
		"completion":        {},
	}
	aliases := map[string]string{
		"fly": "run", "mend": "continue", "steer": "guide", "witness": "attach",
		"threads": "list", "vigil": "status", "melt": "wipe",
	}

	for command, want := range sets {
		want = append(longOnly(want), "--help")
		sort.Strings(want)
		words := strings.Fields(command)
		if command == "worker restart" {
			// The bare restart target position has its dedicated --all
			// completion; a named target followed by a flag is the ordinary
			// command-scoped flag position.
			words = append(words, "alpha")
		}
		t.Run(command, func(t *testing.T) {
			if got := complete(append(words, "--")); !reflect.DeepEqual(got, want) {
				t.Errorf("complete(%q) = %q, want %q", words, got, want)
			}
		})
	}
	for alias, original := range aliases {
		want := append(longOnly(sets[original]), "--help")
		sort.Strings(want)
		if got := complete([]string{alias, "--"}); !reflect.DeepEqual(got, want) {
			t.Errorf("complete(%q) = %q, want %q", alias, got, want)
		}
	}
	for alias, command := range map[string]string{
		"tower start": "dash start",
		"tower list":  "dash list",
	} {
		want := append(longOnly(sets[command]), "--help")
		sort.Strings(want)
		words := strings.Fields(alias)
		if got := complete(append(words, "--")); !reflect.DeepEqual(got, want) {
			t.Errorf("complete(%q) = %q, want %q", alias, got, want)
		}
	}

	// The bare pre-command position intentionally keeps the global table.
	global = longOnly(global)
	sort.Strings(global)
	if got := complete([]string{"--"}); !reflect.DeepEqual(got, global) {
		t.Errorf("complete(pre-command) = %q, want global flags %q", got, global)
	}
}
