// Shell completion: the hidden `wings __complete` command answers "what
// can come next" for the words typed so far — one candidate per line and
// nothing else on the path — and `wings completion bash|zsh` prints the
// small script that feeds the shell's tab press to that probe. The candidate
// sources are the dispatch's own tables (commandHelp for commands,
// workerActions for worker subcommands, initProfiles for init's profiles,
// flagTable for flags), completion's own shells, and — for the positions
// that take a workflow id or a labyrinth task ref — one bounded Temporal
// visibility query or one `labyrinth list` exec, so a command, action,
// flag, live id, or task slug is completed without touching this file.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	workflowservice "go.temporal.io/api/workflowservice/v1"

	"github.com/daedalus-garage/wings/internal/config"
)

// completionShells are the shells `wings completion` writes an installer
// for — also the probe's candidates at the position after "completion".
var completionShells = []string{"bash", "zsh"}

// liveWorkflowIDs and recentWorkflowIDs are the completion's workflow-id
// sources: only a running run can be woken up, appended to, chained behind,
// or attached to, while continue/log/wipe address closed sessions too and
// take the recent set. They take the config path typed so far ("" for the
// default resolution) — the offered ids must answer the queue the
// invocation would act on, not whichever config the cwd resolves to.
// Package vars so the suite can stub them (the daemonDir pattern) — the
// probe never dials a real Temporal.
var (
	liveWorkflowIDs   = func(configPath string, _ []string) []string { return listCompletionIDs(true, configPath) }
	recentWorkflowIDs = func(configPath string) []string { return listCompletionIDs(false, configPath) }
)

// completionIDFreshness bounds the recent id set — candidates age out
// instead of accumulating unbounded.
const completionIDFreshness = 12 * time.Hour

// completionIDTimeout is the visibility query's budget: a tab press must
// never wait past it on Temporal itself. The client dial in front of the
// query is not under this bound — the SDK connects eagerly (about five
// seconds worst case against an unreachable-by-drop host; a refused
// connection, the common localhost case, fails fast) — so the probe's
// worst case is the dial plus this budget. A dead Temporal answers empty
// either way (the completion scripts fall back to shell file completion
// on empty).
const completionIDTimeout = 3 * time.Second

// listCompletionIDs lists the deployment's workflow ids from Temporal
// visibility — the established first-page shape (report, tasklog,
// recapture), newest first — running-only, or started within the freshness
// bound. The queue comes from the named config (configPath, or the default
// resolution when empty). A config-resolution or query failure returns
// empty, never an error. An id that could not ride safely inside a
// visibility query — the same plain-id guard listWorkflowRuns applies —
// is never offered, and the same guard on the queue answers empty;
// repeated ids (a continued session's executions) are offered once.
func listCompletionIDs(runningOnly bool, configPath string) []string {
	given := configPath
	if given == "" {
		given = defaultConfigPath
	}
	path, err := resolveConfigPath(given)
	if err != nil {
		return nil
	}
	cfg, err := config.Load(path)
	if err != nil {
		return nil
	}
	queue := cfg.Temporal.TaskQueue
	if strings.ContainsAny(queue, "'\\") {
		return nil
	}
	query := fmt.Sprintf("TaskQueue = '%s'", queue)
	if runningOnly {
		query += " AND ExecutionStatus = 'Running'"
	} else {
		query += fmt.Sprintf(" AND StartTime >= '%s'", time.Now().Add(-completionIDFreshness).UTC().Format(time.RFC3339))
	}
	ctx, cancel := context.WithTimeout(context.Background(), completionIDTimeout)
	defer cancel()
	c, err := newClient(cfg)
	if err != nil {
		return nil
	}
	defer c.Close()
	resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: "default",
		PageSize:  100,
		Query:     query,
	})
	if err != nil {
		return nil
	}
	seen := make(map[string]bool, len(resp.GetExecutions()))
	var ids []string
	for _, e := range resp.GetExecutions() {
		id := e.GetExecution().GetWorkflowId()
		if seen[id] || strings.ContainsAny(id, "'\\") {
			continue
		}
		seen[id] = true
		ids = append(ids, id)
	}
	return ids
}

// runCompletionIDs lists one workflow id's run uuids from Temporal
// visibility — the `log <wf>/<run>` candidates, each spelled with its
// workflow prefix so the shell's prefix filter sees the whole word. A
// guard or query failure returns empty, never an error (the completion
// scripts fall back to shell file completion on empty). Package var so
// the suite can stub it, like the id sources above.
var runCompletionIDs = func(configPath, workflowID string) []string {
	if strings.ContainsAny(workflowID, "'\\") {
		return nil
	}
	given := configPath
	if given == "" {
		given = defaultConfigPath
	}
	path, err := resolveConfigPath(given)
	if err != nil {
		return nil
	}
	cfg, err := config.Load(path)
	if err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), completionIDTimeout)
	defer cancel()
	c, err := newClient(cfg)
	if err != nil {
		return nil
	}
	defer c.Close()
	resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: "default",
		PageSize:  100,
		Query:     fmt.Sprintf("WorkflowId = '%s'", workflowID),
	})
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range resp.GetExecutions() {
		out = append(out, workflowID+"/"+e.GetExecution().GetRunId())
	}
	return out
}

// labyrinthTaskRow is one row of `labyrinth list --json`: only the fields
// the completion consumes (the resolveLabyrinthTask precedent names only
// consumed fields).
type labyrinthTaskRow struct {
	Slug   string `json:"slug"`
	Status string `json:"status"`
}

// labyrinthTaskRows is the completion's labyrinth probe: one
// `labyrinth list --json -p <project>` exec, parsed into its rows. Bounded
// by completionIDTimeout like the other probes: the scripts run this
// synchronously on every tab press, so a hung labyrinth must not hold the
// shell past the budget. Every failure — a missing binary, a nonzero
// exit, an overrun budget, unparseable JSON — returns empty, never an
// error: the completion scripts fall back to shell file completion on
// empty, so a dead labyrinth degrades to the status quo. Package var so
// the suite can stub it, like the id sources above — the suite never
// execs a real labyrinth.
var labyrinthTaskRows = func(project string) []labyrinthTaskRow {
	ctx, cancel := context.WithTimeout(context.Background(), completionIDTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "labyrinth", "list", "--json", "-p", project).Output()
	if err != nil {
		return nil
	}
	var rows []labyrinthTaskRow
	if err := json.Unmarshal(out, &rows); err != nil {
		return nil
	}
	return rows
}

// labyrinthCompletionCandidates is -l/--labyrinth's value source: the
// filed and failed task slugs of the project the submit-time resolution
// will address, mirroring resolveLabyrinthTask's precedence — the
// config's labyrinth.project override when set, else the repo positional
// typed before the cursor (the first positional word after the command
// word, made absolute and basenamed), else nothing: with no override and
// no repo typed, a cwd-derived project would silently list the wrong
// project's tasks and complete into a ref `labyrinth show` refuses at
// submit — misleading candidates are worse than none, the principle the
// id sources' queue matching already follows. Only those two states are
// offered: filed is execution-ready, failed is the retry path (a fresh
// run being the new attempt); started is held by a live run and a second
// would double-claim the stamps, implemented is accepted work awaiting
// landing, undefined carries open QNAs, and deferred and
// merged/indexed/deleted are parked or closed.
func labyrinthCompletionCandidates(configPath string, typed []string) []string {
	given := configPath
	if given == "" {
		given = defaultConfigPath
	}
	path, err := resolveConfigPath(given)
	if err != nil {
		return nil
	}
	cfg, err := config.Load(path)
	if err != nil {
		return nil
	}
	project := cfg.Labyrinth.Project
	if project == "" {
		words := positionalWords(typed)
		if len(words) < 2 {
			return nil
		}
		abs, err := filepath.Abs(words[1])
		if err != nil {
			return nil
		}
		project = filepath.Base(abs)
	}
	var slugs []string
	for _, r := range labyrinthTaskRows(project) {
		if r.Status == "filed" || r.Status == "failed" {
			slugs = append(slugs, r.Slug)
		}
	}
	return slugs
}

// complete returns the completion candidates for the word being completed.
// words is the command line so far with the partial word last ("" when only
// tab was pressed). Depth follows the CLI's own grammar: top-level commands;
// worker actions; worker restart targets (the record-driven `all`, --all,
// and every worker on record); flag names at any position; and the
// workflow-id positions — a bounded visibility query per tab press
// (listCompletionIDs), running ids where only a running run can be
// addressed, recent ones where a closed session still means something,
// degrading to an empty reply on a dead Temporal — and -l/--labyrinth's
// value, the filed and failed task slugs of the project the line
// addresses (labyrinthCompletionCandidates), silent-empty on any
// failure. Paths and -f/--file values stay served by the shell's default
// file completion.
func complete(words []string) []string {
	var typed []string
	toComplete := ""
	if len(words) > 0 {
		typed, toComplete = words[:len(words)-1], words[len(words)-1]
	}
	// The id sources resolve the config the typed line itself selects —
	// -c/--config wherever it sits — so the offered ids answer the queue
	// the invocation would act on.
	cfgPath := typedConfigPath(typed)
	// A value-taking flag as the previous word is consuming this word: its
	// own candidates when it has one — -a and -dep offer live ids, -l the
	// labyrinth task slugs, run/fly being the only commands that parse
	// them — else none (file completion covers -f/--file's value). -f in
	// the restart scope is boolean force: it consumes nothing, so the line
	// falls through to the positional machinery below.
	if n := len(typed); n > 0 {
		prev := typed[n-1]
		if s, ok := flagTable[prev]; ok && s.value && !(prev == "-f" && n-1 >= restartForceFrom(typed)) {
			if s.candidates != nil && (commandWord(typed) == "" || inScope(s, commandWord(typed))) && (s.name != "type" || commandWord(typed) == "" || slices.Contains([]string{"worker", "worker start", "worker foreground"}, completionFlagSetKey(typed)) || (completionFlagSetKey(typed) == "worker restart" && len(positionalWords(stripRestartForce(typed))) == 2)) && !(s.name == "depends" && hasFlagName(typed, "append")) && !(s.name == "labyrinth" && hasFlagName(typed, "file")) {
				return prefixed(s.candidates(cfgPath, typed), toComplete)
			}
			return nil
		}
		if s, ok := localFlagFor(typed, prev); ok && s.value {
			if s.candidates != nil {
				return prefixed(s.candidates(), toComplete)
			}
			return nil
		}
	}
	// The command is the first word that is not a flag; global flags are
	// accepted anywhere, so they are skipped wherever they sit (the
	// "--name=value" form too — a lone "-" word with an "=" in it).
	pos := 0
	for pos < len(typed) {
		if s, ok := flagTable[typed[pos]]; ok {
			pos++
			if s.value && pos < len(typed) {
				pos++
			}
			continue
		}
		if strings.HasPrefix(typed[pos], "-") && strings.Contains(typed[pos], "=") {
			pos++
			continue
		}
		break
	}
	if strings.HasPrefix(toComplete, "-") {
		// The restart-target position's only offered flag is --all: the
		// record-driven restarts (`restart all`, `restart <worker>`)
		// reject the global flags outright, so offering them there would
		// complete an invocation parseFlags hard-errors on. (The scope's
		// -f/--force parse there too but stay unoffered — the pinned
		// surface keeps this position's answer at --all.)
		if pos+2 == len(typed) && typed[pos] == "worker" && typed[pos+1] == "restart" {
			return prefixed([]string{"--all"}, toComplete)
		}
		return flagCandidates(typed, toComplete)
	}
	if pos >= len(typed) {
		return prefixed(commandCandidates(), toComplete)
	}
	if typed[pos] == "worker" {
		// Global flags parse from anywhere, so only the positional tail
		// reaches the action/target positions (same skip as init below):
		// `worker -c cfg.yaml restart <tab>` is a valid restart, not a
		// saturated one. The tail keeps its `worker` head through
		// stripRestartForce — that helper anchors the force scope on the
		// command position — and the head is dropped after, with the
		// scope's -f/--force gone too: both force spellings leave the
		// restart target reachable, the words parseFlags would consume
		// as force never saturating the position.
		rest := positionalWords(stripRestartForce(typed[pos:])[1:])
		switch {
		case len(rest) == 0:
			return prefixed(workerActions, toComplete)
		case len(rest) == 1 && rest[0] == "restart":
			// The restart targets: the record-driven "all" spelling
			// plus every worker on record, running or not.
			targets := []string{"all"}
			if names, err := recordedWorkers(); err == nil {
				targets = append(targets, names...)
			}
			return prefixed(targets, toComplete)
		case len(rest) == 1 && rest[0] == "wakeup":
			// The workflow id: only a running run can be woken.
			return prefixed(liveWorkflowIDs(cfgPath, nil), toComplete)
		}
	}
	switch typed[pos] {
	case "guide", "steer", "attach", "witness":
		// The workflow id, running-only: guidance lands on a live round
		// and attach reconnects to a live run (a finished one reports its
		// outcome, but a running one is what reattaching means). A second
		// positional completes nothing.
		rest := positionalWords(typed[pos+1:])
		if len(rest) == 0 {
			return prefixed(liveWorkflowIDs(cfgPath, nil), toComplete)
		}
	case "continue", "mend", "log", "wipe", "melt", "grade":
		// The workflow id from the recent set: all of these address closed
		// sessions as readily as running ones (grade's target is usually
		// a finished run), and the freshness bound keeps the listing from
		// aging into noise. `log -cot` also addresses one execution —
		// after a `wf/` prefix the word completes to that workflow id's
		// run uuids.
		rest := positionalWords(typed[pos+1:])
		if len(rest) == 0 {
			if typed[pos] == "log" {
				if wf, _, hasSlash := strings.Cut(toComplete, "/"); hasSlash && wf != "" {
					return prefixed(runCompletionIDs(cfgPath, wf), toComplete)
				}
			}
			return prefixed(recentWorkflowIDs(cfgPath), toComplete)
		}
	case "init":
		// The profile arguments. They compose, so a line already carrying
		// one profile still offers the other. Global flags parse from
		// anywhere, so only the positional tail counts toward the
		// saturation: a flag word (or the value a value-taking flag
		// consumes) is never a profile argument — the same skip the
		// command scan at the top does.
		rest := positionalWords(typed[pos+1:])
		if len(rest) < len(initProfiles) {
			var left []string
			for _, p := range initProfiles {
				if !slices.Contains(rest, p) {
					left = append(left, p)
				}
			}
			return prefixed(left, toComplete)
		}
	case "metrics", "dash", "tower":
		// The action argument; the actions take no further positionals
		// (list's flags complete no differently than worker's — not at
		// all). Every spelling completes identically — metrics is the
		// dash command's hidden compatibility alias, tower its themed
		// one.
		rest := positionalWords(typed[pos+1:])
		if len(rest) == 0 {
			return prefixed(metricsActions, toComplete)
		}
	case "completion":
		// Exactly one argument — install, or a shell whose script prints.
		// A second is a usage failure.
		if pos+1 == len(typed) {
			return prefixed(slices.Concat([]string{"install"}, completionShells), toComplete)
		}
	}
	return nil
}

// commandWord returns the subcommand word of a typed line — the position
// commandPos finds — or "" when none: the scope check behind the
// flag-value id sources, which only `run` parses (-a, -dep).
func commandWord(typed []string) string {
	if p := commandPos(typed); p >= 0 {
		return typed[p]
	}
	return ""
}

// typedConfigPath returns the -c/--config value typed so far — separate
// word or --config= spelling, either — or "" when none. First occurrence
// wins; a dangling -c at the line's end never reaches here (the
// value-position check answers nil first).
func typedConfigPath(typed []string) string {
	for i, w := range typed {
		if name, val, hasEq := strings.Cut(w, "="); hasEq {
			if s, ok := flagTable[name]; ok && s.name == "config" {
				return val
			}
			continue
		}
		if s, ok := flagTable[w]; ok && s.name == "config" && s.value && i+1 < len(typed) {
			return typed[i+1]
		}
	}
	return ""
}

// commandCandidates lists the completable top-level commands: commandHelp
// holds a detailed help screen for every dispatch command and doubles as
// the completion's command list (the __complete probe stays hidden — it is
// the one command with neither). The metrics key is the dash command's
// hidden compatibility alias — accepted everywhere, offered nowhere.
func commandCandidates() []string {
	names := make([]string, 0, len(commandHelp))
	for name := range commandHelp {
		if name == "metrics" {
			continue
		}
		names = append(names, name)
	}
	return names
}

// positionalWords filters a typed tail down to its positional words: flag
// words drop out, a value-taking flag also drops the word it consumes, and
// the "--name=value" form is one word. parseFlags strips the global flags
// from anywhere, so none of them can be an argument of the command.
func positionalWords(words []string) []string {
	var out []string
	for i := 0; i < len(words); i++ {
		if s, ok := flagTable[words[i]]; ok {
			if s.value {
				i++
			}
			continue
		}
		if strings.HasPrefix(words[i], "-") && strings.Contains(words[i], "=") {
			continue
		}
		out = append(out, words[i])
	}
	return out
}

// flagCandidates lists every flag spelling matching the prefix, each once:
// a flag already used — by either of its spellings — is suppressed, so a
// repeated flag is never offered twice.
type localFlagSpec struct {
	name       string
	value      bool
	candidates func() []string
}

var localFlagSpecs = map[string]localFlagSpec{
	"--json":        {name: "json"},
	"--table":       {name: "table"},
	"--worker":      {name: "worker", value: true, candidates: func() []string { names, _ := recordedWorkers(); return names }},
	"--page":        {name: "page", value: true},
	"--no-auth":     {name: "no-auth"},
	"--reset-pw":    {name: "reset-pw"},
	"--rotate-keys": {name: "rotate-keys"},
	"--all":         {name: "all"},
	"--force":       {name: "force"},
}

var commandFlagSets = map[string][]string{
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
	"init":              {}, "config": {}, "version": {}, "completion": {},
}

func inScope(s flagSpec, command string) bool {
	return slices.Contains(s.scope, command)
}

func hasFlagName(typed []string, name string) bool {
	for _, spelling := range typed {
		if strings.HasPrefix(spelling, "--") {
			spelling, _, _ = strings.Cut(spelling, "=")
		}
		if s, ok := flagTable[spelling]; ok && s.name == name {
			return true
		}
	}
	return false
}

func localFlagFor(typed []string, spelling string) (localFlagSpec, bool) {
	key := completionFlagSetKey(typed)
	if !slices.Contains(commandFlagSets[key], spelling) {
		return localFlagSpec{}, false
	}
	s, ok := localFlagSpecs[spelling]
	return s, ok
}

func completionFlagSetKey(typed []string) string {
	words := positionalWords(typed)
	if len(words) == 0 {
		return ""
	}
	switch words[0] {
	case "fly":
		words[0] = "run"
	case "mend":
		words[0] = "continue"
	case "steer":
		words[0] = "guide"
	case "witness":
		words[0] = "attach"
	case "threads":
		words[0] = "list"
	case "vigil":
		words[0] = "status"
	case "melt":
		words[0] = "wipe"
	case "tower", "metrics":
		words[0] = "dash"
	}
	if (words[0] == "worker" || words[0] == "dash") && len(words) > 1 {
		command := words[0]
		return command + " " + words[1]
	}
	return words[0]
}

func flagCandidates(typed []string, prefix string) []string {
	used := map[string]bool{}
	for _, w := range typed {
		if s, ok := flagTable[w]; ok {
			used[s.name] = true
		}
		if s, ok := localFlagSpecs[w]; ok {
			used[s.name] = true
		}
	}
	spellings := make([]string, 0, len(flagTable))
	if key := completionFlagSetKey(typed); key != "" {
		spellings = append(spellings, commandFlagSets[key]...)
		spellings = append(spellings, "-h", "--help")
	} else {
		for spelling := range flagTable {
			spellings = append(spellings, spelling)
		}
	}
	var out []string
	seen := map[string]bool{}
	for _, spelling := range spellings {
		if seen[spelling] {
			continue
		}
		seen[spelling] = true
		name := spelling
		if global, ok := flagTable[spelling]; ok {
			name = global.name
		} else if local, ok := localFlagSpecs[spelling]; ok {
			name = local.name
		}
		if !used[name] && strings.HasPrefix(spelling, prefix) {
			out = append(out, spelling)
		}
	}
	sort.Strings(out)
	return out
}

// prefixed filters candidates to those starting with the word being
// completed, sorted for a deterministic listing.
func prefixed(candidates []string, prefix string) []string {
	var out []string
	for _, c := range candidates {
		if strings.HasPrefix(c, prefix) {
			out = append(out, c)
		}
	}
	sort.Strings(out)
	return out
}

// completionScript returns the tab-completion installer for the named shell
// (bash or zsh): on every tab it calls the __complete probe with the words
// typed so far and offers the reply, falling back to the shell's file
// completion when the probe answers nothing.
func completionScript(shell string) string {
	switch shell {
	case "bash":
		return `# bash completion for wings — install with: eval "$(wings completion bash)"
__wings_complete() {
    local IFS=$'\n'
    COMPREPLY=($(wings __complete "${COMP_WORDS[@]:1}" 2>/dev/null))
}
complete -o default -F __wings_complete wings
`
	case "zsh":
		return `# zsh completion for wings — install with: eval "$(wings completion zsh)"
__wings_complete() {
    local -a candidates
    candidates=(${(f)"$(wings __complete "${words[@]:1}" 2>/dev/null)"})
    if ((${#candidates})); then
        compadd -a candidates
    else
        _files
    fi
}
compdef __wings_complete wings
`
	}
	return ""
}

// completionZshFile is the file name zsh's compinit autoloads: the name
// itself is the registration, so an install is one file on the fpath and
// nothing in a shell rc — the package-manager-style install most CLIs ship.
const completionZshFile = "_wings"

// completionZshBody runs the same __complete probe the eval script does, so
// the installed completion self-updates with the binary.
const completionZshBody = `#compdef wings
__wings_complete() {
    local -a candidates
    candidates=(${(f)"$(wings __complete "${words[@]:1}" 2>/dev/null)"})
    if ((${#candidates})); then
        compadd -a candidates
    else
        _files
    fi
}
__wings_complete "$@"
`

// installCompletionTo writes the completion into the first directory of
// fpath that accepts the file, returning its path; nonexistent and
// unwritable directories are skipped in order.
func installCompletionTo(fpath []string) (string, error) {
	for _, dir := range fpath {
		path := filepath.Join(dir, completionZshFile)
		if err := os.WriteFile(path, []byte(completionZshBody), 0o644); err != nil {
			continue // not ours to write — try the next fpath entry
		}
		return path, nil
	}
	return "", fmt.Errorf("no writable fpath directory found (the eval form still works: eval \"$(wings completion zsh)\")")
}

// completionFpath returns the user's real zsh fpath by asking an interactive
// zsh — the rc (oh-my-zsh and friends) is what puts completion directories on
// it, so there is no knowing them without asking. Bounded like the other
// probes; lines that are not absolute paths (rc chatter on stdout) are
// dropped. FPATH is cleared for the probe: an exported FPATH (brew shellenv
// exports one) lists rc additions that compinit never saw, since it runs
// before the rc's later fpath edits. The omz custom completions directory
// leads the list when present: omz puts it on fpath before compinit runs,
// making it the one location every omz shell registers. Empty means the
// install has no home to write into.
func completionFpath() []string {
	ctx, cancel := context.WithTimeout(context.Background(), completionIDTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "env", "-u", "FPATH", "zsh", "-ic", "print -r -l -- $fpath").Output()
	if err != nil {
		return nil
	}
	var dirs []string
	for _, line := range strings.Split(string(out), "\n") {
		if line = strings.TrimSpace(line); strings.HasPrefix(line, "/") {
			dirs = append(dirs, line)
		}
	}
	omz := filepath.Join(homeDirOrEmpty(), ".oh-my-zsh", "custom", "completions")
	if slices.Contains(dirs, omz) {
		os.MkdirAll(omz, 0o755) // omz fpath-lists it even before it exists
		dirs = append([]string{omz}, dirs...)
	}
	return dirs
}

// homeDirOrEmpty returns the user's home directory or "" when it cannot be
// determined.
func homeDirOrEmpty() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return home
}

// installCompletion installs the zsh completion on the fpath and prints
// where it landed. The compinit dumps are cleared afterwards: compinit
// trusts an existing dump without rescanning fpath, so a newly written
// completion file would stay invisible to fresh shells until the cache is
// dropped (the omz cache dump included — the ~/.zcompdump* files it used
// to write are cleared too, for older omz layouts).
func installCompletion() error {
	dirs := completionFpath()
	path, err := installCompletionTo(dirs)
	if err != nil {
		return err
	}
	// Retire stale copies from earlier installs (e.g. a directory that sits
	// on fpath only after compinit has run — the file there never loads and
	// shadows nothing, but it rots).
	for _, dir := range dirs {
		if other := filepath.Join(dir, completionZshFile); other != path {
			os.Remove(other)
		}
	}
	clearCompletionDumps()
	fmt.Printf("installed %s — open a new shell to pick it up\n", path)
	return nil
}

// stdoutIsTerminal gates the silent self-heal to human invocations: worker
// daemons and pipelines run detached or redirected, and completion placement
// is a human-shell concern.
// ponytail: ModeCharDevice also matches /dev/null — a wasted stat-and-skip
// there is harmless.
func stdoutIsTerminal() bool {
	fi, err := os.Stdout.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

// clearCompletionDumps drops the compinit caches so the next shell rescans
// fpath: compinit trusts an existing dump without rescanning, so a newly
// written completion file stays invisible to fresh shells until the cache is
// dropped (the omz cache dump included — the ~/.zcompdump* files it used to
// write are cleared too, for older omz layouts). Best effort: the next shell
// regenerates whatever is missing.
func clearCompletionDumps() {
	home := homeDirOrEmpty()
	for _, pattern := range []string{
		filepath.Join(home, ".zcompdump*"),
		filepath.Join(home, ".oh-my-zsh", "cache", ".zcompdump*"),
	} {
		stale, _ := filepath.Glob(pattern)
		for _, f := range stale {
			os.Remove(f)
		}
	}
}

// ensureCompletion keeps the zsh completion file current on every startup —
// the placement wings gets for free from no package manager: nothing to run
// post-install, completion is simply there on the next shell after the
// first run. Best effort and silent: an omz layout is required and any
// failure is dropped — `wings completion install` remains the explicit path
// with diagnostics. Returns whether a NEW file was created: a content
// refresh needs no dump clearing (the dump registers by file name, so the
// next shell autoloads the fresh body), a new file does.
func ensureCompletion() bool {
	home := homeDirOrEmpty()
	if home == "" {
		return false
	}
	return ensureCompletionIn(filepath.Join(home, ".oh-my-zsh", "custom", "completions"))
}

// ensureCompletionIn is ensureCompletion's work against one completions
// directory (test seam).
func ensureCompletionIn(omz string) bool {
	path := filepath.Join(omz, completionZshFile)
	if body, err := os.ReadFile(path); err == nil {
		if string(body) != completionZshBody {
			os.WriteFile(path, []byte(completionZshBody), 0o644) // refresh the body
		}
		return false
	}
	if os.MkdirAll(omz, 0o755) != nil {
		return false
	}
	if os.WriteFile(path, []byte(completionZshBody), 0o644) != nil {
		return false
	}
	return true
}
