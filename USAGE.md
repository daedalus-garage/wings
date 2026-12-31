# Usage

The full CLI surface is answerable from the binary itself: `wings -h`
lists every command with a one-line flag hint, `wings <command>
--help` prints that command's detail, and `wings worker <action>
--help` prints a sub-action's flag rules (which flags it accepts, which
it rejects). The tables below carry the same surface — this section and
the help text are kept in agreement.

| Command | Arguments | Flags | Purpose |
|---|---|---|---|
| `run` | `<repo-path> <issue-id> "<prompt>"` | `-w -d -p -cli -folder -dep -f -l -a` | Start an implementation pipeline for an issue |
| `run -a <workflow-id>` | `<workflow-id> ["<prompt>"]` | `-f --wait` | Append a prompt to an already-running pipeline (same as `guide`: the next agent round by default, the next fix round with `--wait`) |
| `continue` | `<workflow-id> "<prompt>"` | `-d` | Resume a closed, failed, or parked session |
| `guide` | `<workflow-id> "<message>"` | `--wait` | Send operator instructions to a running pipeline — they land in the next agent round's prompt (with `--wait`, the next reviewer-triggered fix round) |
| `attach` | `<workflow-id>` | — | Reconnect to an in-flight or completed pipeline |
| `list` | `[max]` | — | Display past and current sessions on the task queue (newest first; `max` defaults to 10) |
| `status` | — | `-v` | At-a-glance activity on this task queue: active runs (running + queued at the dependency gate, queued count broken out) and live workers, or a single `idle` line when neither — read-only (`worker status` is the roster with the stuck-work recapture). `-v` adds the overall picture: task queue and config path, the runs by id with their stamps, sleeping runs (starved/waiting), per-worker name/state rows, and live managed-key counts from the host relay |
| `log` | `<workflow-id>` | `--status -cot -cot-n` | Show a session's captured task log (raw, status brief, or chain-of-thought — raw and `--status` read the task log file by name alone, no config and no Temporal; `-cot` dials Temporal at the resolved config's host) |
| `wipe` | `<workflow-id>` | `--yes` | Stop the run if it is still executing, then erase everything wings put on disk for it (worktree, branches, session record, task log) |
| `worker start` | — | `-c -t` | Run the worker daemon detached (the default worker action) |
| `worker stop` | — | `-c` | Drain the daemon gracefully (SIGTERM) |
| `worker status` | — | — | List every worker on record (plus live strays) with live probes; the stuck-work recapture point |
| `worker restart` | — | `-c -t` | Stop + start this config's worker with the config re-read from disk |
| `worker restart <worker>` | `<worker>` | — | Restart one worker from its recorded config, from any directory |
| `worker restart all` | — | — | Restart every worker on record, each from its own record — host-global: every worker on record in ~/.local/state/wings regardless of the invoking directory |
| `worker foreground` | — | `-c -t` | Run the worker attached to this terminal |
| `worker wakeup` | `<workflow-id>` | `-c` | Interrupt a RUNNING session's quota heartbeat so the round resumes |
| `worker report` | — | `--json --table` | Summarize AI provider usage (cost, tokens, time) for this config's worker, plus worker slots |
| `metrics start` | — | `-c --no-auth|--reset-pw` | Run the host metrics daemon detached (the default metrics action): usage relay, ledger, dashboard. Prompts hidden for the dash key (password) first — blank on a fresh store boots plaintext, on a password-protected store it unlocks; `--reset-pw` prompts a new password twice and seals fresh (managed keys wiped, seats and assignments untouched) |
| `metrics stop` / `metrics status` | — | — | Terminate the daemon / report its pid, ports, and version (record-driven, no config) |
| `metrics restart` | — | `-c --no-auth|--reset-pw` | Stop + start the daemon with the config re-read from disk. The dash key prompt runs on the fresh start; `--reset-pw` replaces the password without asking for the old one |
| `metrics list` | — | `--worker --page --json` | Query the live usage ledger, newest first |
| `metrics foreground` | — | `-c` | Run the metrics daemon attached to this terminal |
| `init` | `[prompt] [tiny]` | — | Generate a fully commented `config-example.yaml` — see command notes below for the profile arguments |
| `config` | — | — | Print the active configuration (resolved path + every field, the file's pre-defaults view: set values verbatim, absent ones empty) |
| `version` | — | — | Print the version and exit |
| `completion` | `install\|bash\|zsh` | — | `install` writes the zsh completion onto your fpath (one-time, no rc edits, self-updates with the binary); `bash\|zsh` print the eval script for inspection instead — both call the hidden `__complete` probe |

Global flags: `-c/--config <path>`, `-v/--version`, `-h/--help`. `-c` is
accepted by every command except `log`, the record-driven worker commands
(`worker status`, `worker restart <worker>`, `worker restart all`), and
the record-driven metrics commands (`metrics status`, `metrics stop`,
`metrics list`), which act from the recorded daemon files alone.

Flag reference:

| Flag | Accepted by | Meaning |
|---|---|---|
| `-w, --workflow <name>` | `run` (fresh runs) | Flow to run: `feature-dev` (default), `dev-only`, `tiny`, `investigate`, `test-only`, `refactor`, `bug-fix`. Rejected on every other command — including `run -a`, where the pipeline keeps the flow it started with |
| `-d, --detach` | `run`, `continue` | Start the pipeline and return immediately; `wings attach` (alias `witness`) reconnects |
| `-p, --prefix <prefix>` | fresh `run` | Name the preserved branch `<prefix>/issue-<id>-<timestamp>`, overriding the config's `branch_prefix` |
| `-cli, --cli <agent>` | fresh `run` | Jailed agent for this run: `claude`, `opencode`, `amp`, `pi`, `aider` (deprecated), `codex` |
| `-folder, --folder <path>` | fresh `run` (repeatable) | Grant the run read-write access to a host folder, mounted at `.wings-folders/<basename>` |
| `-dep, --depends <workflow-id>` | fresh `run` | Chain the run behind another; it starts from the dependency's preserved branch once that finishes approved. When the dependency stops without approval — parked, failed, timed out, canceled, terminated — the run releases onto `dependency.fallback_branch` by default; `--dep-skip=false` (or the config's own posture) refuses into a canceled stop at the gate |
| `-dep-skip[=true\|=false], --dep-skip` | fresh `run` (with `-dep`) | Tri-state release knob: bare or `=true` releases past a stopped dependency — the default the config's skip flags carry too — while `=false` refuses every stopped state (parked, failed, timed out, canceled, terminated), overriding the config's per-state skip keys while present; the refusing run stops canceled at its gate. A vanished dependency id still refuses, and the flag is rejected without `-dep/--depends` or on append mode |
| `-f, --file <path>` | `run` (fresh and `-a`) | Read the task description from a file (glob-expandable); replaces the `"<prompt>"` argument |
| `-l, --labyrinth <task-ref>` | fresh `run` | Feed a labyrinth-managed task as the run's task description: `labyrinth show <task-ref> --json` is resolved once at submit and the task's title, brief, and full description compose into the prompt exactly like `-f` content — later labyrinth edits or pruning never touch the running pipeline. Requires `labyrinth.enabled: true` in the config (`labyrinth.project` names the `-p` project, else the repo root's basename). The run's workflow stamps the task worker-side as it progresses — `started` at the opening round, `implemented` at the implementation review's approval, `failed` on a park; on a real landing the finalize seam re-attaches the run's preserved branch with its tip commit hash, merge evidence that survives the landing so `labyrinth grade` can verify it and stamp `merged` (never wings itself), and every status write fails open (a task-log note, never a failed run). Mutually exclusive with `-f` and the `"<prompt>"` argument; no folder is auto-granted (`--folder` works independently) |
| `-a, --append <id>` | `run` | Append mode: the same operator surface as `guide` — the prompt lands in the next agent round's prompt; with `--wait` it is held for the next reviewer-triggered fix round |
| `--wait` | `guide`, `run -a` | Delayed guidance: hold the message for the next reviewer-triggered fix round specifically instead of the default next-agent-round delivery — a run that approves or parks before another fix never consumes it. Rejected on a fresh run and every other command |
| `--status` | `log` | Print a maintainer-facing status brief instead of the raw log |
| `-cot` | `log` | Print the run's chain-of-thought logs from Temporal history |
| `-cot-n <N>` | `log -cot` | Tail the CoT view to the last N completed rounds (whole sections only) |
| `-t, --type dev\|test` | `worker start`, bare `worker restart`, `worker foreground` | Which pollers the daemon starts (`dev` or `test`; omit for both). Rejected everywhere else — `run`, `worker status`, the record-driven restarts, `worker stop`/`wakeup`, and every non-worker command |
| `--all` | `worker restart` | Restart every worker on record (same as the `all` argument; host-global — every worker on record in ~/.local/state/wings, any invoking directory) |
| `--force` (`-f`) | `worker restart` | Immediate swap: SIGTERM the old daemon and start the replacement at once instead of scheduling a drain. The drain restart keeps the old daemon serving until it has drained, then re-executes in place, so only a failure at or after the re-exec takes it down; a forced replacement is a fresh start — a failure after the old daemon was signaled (a relay dying mid-swap, a config deleted after it was loaded, a spawn or boot failure) leaves that worker down |
| `--no-auth` | `dash start`, `dash restart` | Skip the hidden dash-key (password) prompt: a fresh store boots plaintext; a password-protected one boots locked — keys cannot be read, saved, or served until the Keys screen unlocks it (or the daemon restarts prompted). The password itself never takes a flag: it is prompted hidden so nothing lands on argv or in shell history |
| `--reset-pw` | `dash start`, `dash restart` | Replace the dash password: prompt the new password twice (never the old one), wipe the stored managed keys, and seal the store fresh under it. Seats and assignments survive whole; re-enter keys through the dashboard. Contradictory with `--no-auth`. Creates the store sealed on a fresh host; migrates a store still wearing a legacy `<db>.masterkey`/`<db>.masterbox` sidecar (removed by the reset) |
| `--yes` | `wipe` | Skip the interactive confirmation (scripted use) |
| `--json` / `--table` | `worker report`, `metrics list` | JSON vs table output (table is the default; `--table` is accepted for explicitness) |
| `--worker <name>` / `--page <n>` | `metrics list` | Filter the ledger page to one worker / pick the page (50 entries per page, newest first) |
| `-v, --verbose` | `status` | The detailed face: task queue and config path, active runs by id with their status stamps (queued marked), the sleeping (`starved`/`waiting`) runs, per-worker name/state rows, and live managed-key counts per wire from the host relay's count-only `/status`. Rejected on every other command — a bare `-v` before any command word stays the version flag |

Command notes the table compresses:

- **Themed verb aliases.** Eight commands carry a second, themed spelling
  that dispatches identically to its original — `run|fly`,
  `attach|witness`, `continue|mend`, `list|threads`, `status|vigil`,
  `wipe|melt`, `dash|tower`, `guide|steer` — same handler, same
  arguments, same flags, originals kept. As with the kept `metrics`
  spelling of `dash`, diagnostics print the canonical command word: a
  failure through an alias names the original (`wings melt` with no id
  fails with the `wipe takes <workflow-id>` diagnostic). And the
  repo-local config preference carries over: `fly` prefers
  `<repo-path>/.wings/config.yaml` exactly like `run`.
- **`dash` is the metrics commands' current spelling.** Every `metrics`
  row above is also spelled `dash start|stop|restart|status|list|foreground`
  — `metrics …` is the kept pre-`dash` alias for the same actions. The
  record-driven ones (`dash status`, `dash stop`, `dash list`) read the
  daemon's recorded files alone, no config, like their `metrics`
  spellings. The dash key (password): `dash start`/`restart` prompt for
  it hidden by default — blank on a fresh store boots plaintext, a typed
  password seals the keys under it (sha256(password) is the AES-256 key;
  no salt, no KDF, no master key, no sidecar files — the sealed state is
  two rows in a store_meta table inside the db), and a password-protected
  store unlocks with it; `--no-auth` skips the ask (locked boot), and
  `--reset-pw` replaces the password without asking for the old one
  (managed keys wiped, seats and assignments survive). It gates the Keys
  screen and, once set, workers spend keys only while the daemon runs
  unlocked. `dash foreground` takes the password through
  `WINGS_DASH_KEY` in its environment.
- **`init` profiles.** Bare `init` writes the full example and refuses to
  overwrite an existing file. With profile arguments — `init tiny`,
  `init prompt`, or both — it *regenerates* `./config-example.yaml` as the
  base configuration plus the requested feature's blocks (the one form
  that overwrites: a profiled file is a sample of the example, not an
  addition to whatever an earlier init left, and there is no merging
  across invocations; unknown or repeated profiles are a usage error).
  `init prompt <dir>` is the three-word form: instead of a profile, it
  scaffolds a prompt-override directory at `<dir>` (sample prompts plus a
  README) for the `prompt` config field to point at.
- **`run -a` needs a live worker.** Append mode runs the same worker
  preflight a fresh run does — the guidance signal is consumed by a
  round's poller — so a `run -a` with no serving worker fails before the
  signal is sent. The repo path check does not apply: an append targets
  an already-running pipeline and never touches the repo.

1. **Install** the CLI:

   ```sh
   go install github.com/daedalus-garage/wings/cmd/wings@latest
   ```

2. **Start a Temporal server** (first terminal — skip if one is already
   running):

   ```sh
   temporal server start-dev
   ```

3. **Create your config and start a worker** (second terminal):

   ```sh
   wings init                  # writes config-example.yaml
   mkdir -p ~/.config/wings && cp config-example.yaml ~/.config/wings/config.yaml   # then edit as needed
   wings worker
   ```

   A config in `~/.config/wings/config.yaml` is found from any
   directory, so `worker`, `run`, and the other commands work wherever you
   invoke them (`./config.yaml` in the working directory wins when present,
   then `./.wings/config.yaml` — the repo-local config of the repo your
   shell sits in). `wings run <repo-path>` additionally prefers the
   target repo's `.wings/config.yaml` over all of the above, so running
   against another repo configures the run for that repo, not the shell's
   cwd: that file replaces the default config outright for the run — no
   field merging — while an explicit `-c` still wins over it.

   `wings worker` runs the worker as a detached daemon: one per task
   queue, logs appending to `~/.local/state/wings/worker-<queue>.log` (pruned
   to the past week), pid in `~/.local/state/wings/worker-<queue>.pid`. Manage it with
   `wings worker stop|status|restart`, or `wings worker foreground` to
   run it attached to a terminal (the way to debug a worker that will not
   start). Each worker records the config it was started with (in
   `~/.local/state/wings/worker-<queue>.conf`), so `restart` reuses the recorded
   settings wherever it's invoked, as long as some config resolves to name
   the queue (pass `-c` or keep a user-level config) — stop then
   `start -c <new>` to move a worker to a different config.
   `wings worker restart all` restarts every worker on record, each
   with its own config, in one call — records alone, no config needed
   (an explicit `-c` is rejected there; it would have no effect). "all" is
   host-global: it signals every worker on record in `~/.local/state/wings`
   regardless of the invoking directory, and `--force` trades the drain —
   which keeps the old daemon serving until it has drained and re-executes
   in place, so only a failure at or after the re-exec takes it down — for
   an instant kill whose replacement is a fresh start: a failure after the
   old daemon was signaled (a relay dying mid-swap, a config deleted after
   it was loaded, a spawn or boot failure) leaves that worker down.
   `wings worker status` lists every worker on record — plus any live
   stray running without one, shown as "(no config record)" — queue,
   running pid, a live provider API probe, the repo path each worker's
   queue is currently executing ("idle" when none), config record, and log
   path. Status is also the recapture point for stuck work: a running
   workflow whose outstanding activity attempt is held by a worker
   identity with no live poller (a worker that died mid-round) is
   recovered automatically — the stuck attempt is failed so the workflow
   reschedules it, and a worker is restarted (or started from the queue's
   most recent config record) only when the attempt's queue has no live
   poller left. Each action prints a `[WINGS-ALERT]` line to the
   status output and the worker log. With nothing stuck, status is a
   read-only no-op.

4. **Trigger a pipeline** (third terminal):

   ```sh
   wings run /path/to/repo 42 "Add a /health endpoint that returns 200."
   ```

   The third argument is the **task description** — the full issue text the
   implementing agent works from. Wings has no issue-tracker integration:
   it never fetches the description from anywhere, so paste or write the
   entire task (context, requirements, acceptance criteria) into that quoted
   string. Use `--` first if the text itself starts with a `-`:

   ```sh
   wings run /path/to/repo 42 -- "-c flag parsing must survive --config= in prompts"
   ```

   For long descriptions, pass a file instead — either the argument or the
   file, never both:

   ```sh
   wings run -f issue-42.md /path/to/repo 42
   ```

   The path may also be a glob (`notes/*.md`, `/path/to/specs/*`): every
   matching file is read in lexical order and joined into the prompt. A glob
   whose *directory* part carries metachars (`*?[\`) is rejected, because
   that directory is granted to the run read-write (below) and is taken
   literally, never globbed.

   `-folder/--folder <path>` (repeatable) grants the run read-write access
   to a host folder: each is mounted into the jailed rounds' sandbox at
   `.wings-folders/<basename>` and named in the agent's opening prompt,
   so the run can do bookkeeping outside the repo — update a shared
   done-index, retire its own task file. Passing `-f` grants the task file's
   containing folder automatically, so the run above can remove
   `issue-42.md` itself. Grants are fresh-run only (rejected in append
   mode), validated at submit, and are the same accepted operator trade as
   the bug-filing mirror: a read-write window onto a host path you chose.

   ```sh
   wings run -folder ~/Projects/tasks/wings /path/to/repo 42 -f issue-42.md
   ```

   `-cli/--cli <agent>` overrides the config's jailed agent (`claude`,
   `opencode`, `amp`, `pi`, `aider`, `codex`) for this run — the selection
   travels
   with the run, so
   it applies on whichever worker serves the task queue:

   ```sh
   wings run -cli amp /path/to/repo 42 "Add a /health endpoint."
   ```

`run` prints the Workflow ID (`wings-42`) and Run ID, then blocks
until the pipeline finishes (up to 12 h; the workflow keeps running past
that). On success it prints the preserved branch holding the committed,
approved work, e.g. `wings/issue-42-1726320000`; a parked run prints a
`wings continue` resume hint instead. Follow along in the
Temporal UI at http://127.0.0.1:8233, or with `temporal workflow show`.

Prefer fire-and-forget? `wings run -d` starts the pipeline and returns
immediately; `wings attach <workflow-id>` reconnects later, blocks until
it finishes, and reports the outcome (also works after a run has ended).
`wings list` shows the most recent sessions on this task queue —
session id, status, and last interaction time.

### Systemd supervision of the worker

A worker that dies mid-run (crash, OOM, reboot) stalls every run it was
carrying: Temporal retries the lapsed round, but a retry needs a live
worker polling the queue. `deploy/wings-worker.service` ships a systemd
unit that owns the worker's crashes and boots: `Restart=on-failure`
revives it with backoff, the start rate limit caps a crash loop (a broken
config surfaces in `journalctl -u wings-worker` and the worker log),
and `WantedBy=multi-user.target` brings it back at boot so queued runs
resume. Copy the unit to `/etc/systemd/system/`, edit the `ExecStart`
binary/config paths and the `User`/`Group` for the host, then
`systemctl daemon-reload && systemctl enable --now wings-worker`.

The lifecycle contract keeps one owner per job. Systemd owns crashes and
boots. The CLI keeps stop and restart: `worker stop` drains gracefully and
exits 0, which `Restart=on-failure` leaves alone; `worker restart`
SIGHUP-drains and re-execs in place, invisible to systemd. The unit sets
`WINGS_WORKER_DAEMON=1`, so the supervised worker writes and clears its
own pid file and every pid-file gate (`worker start`'s double-start
refusal, `worker stop`/`restart`/`status`/`report`) treats it exactly like
a spawned daemon. What stays unsupervised-mode only: `worker start` while
the unit is active (it would double-start — the pid-file refusal catches
the live one) and `worker restart --force` (its replacement spawns outside
the unit); use systemctl for those on a supervised host. An auto-revived
worker boots from the unit's `ExecStart`, not through `worker start`: no
config record is written (the unit is the boot definition) and a drain
restart re-execs the service's own command line; a supervised boot also
opens no worker log — output lives in journald (`journalctl -u
wings-worker`). At boot the worker registers the pipeline's search
attributes itself (no `make custom-columns` step needed on a fresh
namespace).

### Steering and resuming

- **Steer a running pipeline**: `wings guide <workflow-id> "<message>"`
  delivers operator guidance at the next agent round's prompt — whichever
  round the run dispatches next. A round already in progress finishes
  first (nothing interrupts a running agent), and a run that finishes
  before another round starts never consumes the message; reviewer rounds
  are not steered. `wings guide --wait <workflow-id> "<message>"` selects
  the delayed form: the message is held for the next reviewer-triggered
  fix round specifically. `wings run -a <workflow-id> "<prompt>"` is the
  same operator surface as `guide` with a fuller prompt (`-f/--file`
  works there too, and `--wait` selects the delayed form).
- **Resume a closed one**: `wings continue <workflow-id> "<prompt>"`
  restarts a canceled, failed, or parked session under a new prompt.
  The aborted attempt's preserved work (its `aborted/<issue>` branch)
  becomes the new run's starting point, and that attempt's last review
  feedback is folded into the opening prompt. A run that exhausts the
  provider quota first heartbeats — sleeping an hour and retrying the same
  round, up to five times — and then parks itself: it completes with a `run
  parked awaiting maintainer restart` result (the reason visible in the
  workflow history, and the run shows green in the orchestrator — a park
  is a designed outcome, not a failure) so you can tell
  "continue later" apart from a code failure. A reviewer that judges the
  task impossible ends with NEEDS_MAINTAINER and parks the run the same
  way, with its comments carried in the result.
- **Wake a sleeping one**: `wings worker wakeup <workflow-id>` ends a
  RUNNING session's quota-heartbeat sleep immediately, so the round retries
  right away instead of at the top of the hour — the lever for when you have
  verified the provider recovered but the run is still waiting out its
  hourly retry. It takes no prompt (that is `guide`/`continue`); the run
  keeps its id and worktree. Closed sessions still resume with `continue`.

### Managed keys and seats

The metrics daemon can own a wire's provider credential instead of the
worker's config: a pool of enrolled keys, edited on the dash's Keys
screen, with the relay picking the serving key per request —
redirecting around dry entries, holding at saturated ones, and stamping
each ledger row with the alias that served it. Key material rests
AES-256-GCM in the daemon's store under a master keyfile beside it (a
dash password seals the box — see the `dash` notes above). The pool
requires `metrics.enabled: true`: config.yaml declares only the
enrollment, never key material.

**Enroll a worker through config** — set `managed_key` on the
`provider:` section (or a legacy `anthropic:`/`openai:` section), and
optionally the top-level `priority`:

- `managed_key: ""` (the default) is off — the section's own `url` and
  `key` serve every round as before.
- `managed_key: "pool"` rides the pool's assignments: the relay picks
  the serving key per request.
- any other non-empty value pins the wire to the pool entry of that
  alias — that entry always, never rerouted; its failures are the
  round's failures.

Rules the config load enforces: a managed section carries no endpoint
of its own (`url`/`key` beside `managed_key` is a load error — the pool
entries own both), and an out-of-range `priority` fails the load.
`priority: 1`–`3` (default 3) orders this deployment's waits wherever
the pool arbitrates — the hold queue at a saturated key, and revival
admissions when a dried key comes back — never the routing: a lower
priority waits longer at the same key, it is not served by a different
one. A role override (`dev:`/`reviewer:`/`final_reviewer:`) or
`fallback:` with its own `key`/`url` bypasses the pool; without, it
inherits managed mode.

At worker boot the enrolled wires register with the relay (the
enrollment marker and priority ride the registration; `worker_id` names
the worker) and stage no local real key: rounds dial the relay's
loopback path with a synthetic attribution key, and the relay
substitutes the serving entry's credential per request. Set
`worker_id` when several workers share one pool, so placement and the
usage ledger tell them apart.

**Add managed keys** on the dash's Keys screen (`metrics.port`,
default 7777; a dash password gates it when one is set). Each entry:
`alias` (the name a config pins and ledger rows stamp), `wire`
(anthropic/openai), `url` (bare origin — the request path rides each
round's staged path), the `key` material, `models` (empty serves
everything), `tier` 1–3 with optional `max_workers`/`max_runs`
overrides (0 = tier default: tier 1 = 4, tier 2 = 2, tier 3 = 1 —
the placement budget and the per-key in-flight cap respectively), an
optional expiry (past = ineligible everywhere; revival by edit only),
and the optional quota face (provider format, declared window, anchor —
set on the entry, not in config). **Test** runs a one-shot probe. The
relay owns dry state: a 429-class response stands the entry down
(minutes for a rate-limit blip, the stated or declared boundary for
quota exhaustion, a billing face permanently and disabled), and a probe
loop re-admits entries at their revival boundary. Deleting an entry
with assigned workers or bound seats names them in the confirmation
(the assignments cascade; in-flight rounds die loud at the next
request).

**Add a seat** (the same screen's Seats fold) when a non-worker
consumer — a local tool, an editor integration — should spend a pool
key through the same relay. A seat is a named static binding: optional
Bearer secret, one bound key (picked from the eligible entries),
priority 1–3, enabled flag. Its endpoint is
`http://127.0.0.1:7778/seat/<name>/<wire>/…` (`metrics.relay_port`,
loopback-only); the bound key resolves through the same per-request
pipeline, redirecting when it is dry, expired, disabled, or not
serving the model. Ledger attribution is the `seat:<name>`
pseudo-worker; a seat holds no assignment and never enters the pool's
stopped list. Deleting a seat makes its endpoint answer not-found from
the next request.

**How a worker gets its key.** The config never names a serving key
(unless pinned): the pool orchestrator places each registered
pool-mode worker with work onto the eligible key with the most free
slots — tier 1 first, strict fill, soft-overflow onto the least-loaded
beyond every cap — and the placement is sticky until the worker
deregisters or goes idle. The placement is a locality hint, never a
reservation: per request the relay's scan (tier ascending, then
least-recently-used) picks the serving entry and may redirect away
from the hint; a full key holds the request up to ten seconds before
redirecting. When nothing eligible serves a request, the relay answers
loudly and the run behaves by the refusal's face: `pool_config` (no
entries for the wire, none serving the model, a pinned alias not
enrolled) parks the run fast — a maintainer decision; `pool_dry`
(every eligible entry dry, disabled, expired, or at cap) is a waiting
state — the run holds for revival the way a quota heartbeat does.

### Per-project ai-jail customization

A project can customize the jail every one of its rounds runs in through
the config's `ai_jail:` section, or through a repo-staged
`.wings/aijail.yaml` — the file wins outright whenever it exists, resolved
once at submit and frozen into the run input. Neither present means no
overrides: every jailed round rides the jail's defaults plus the per-round
provider, metrics, and loopback egress derived from the round env.

The `ai_jail:` section (every field optional):

- `allow_hosts`: plain egress grants (`--allow-host`) — bare host names,
  no scheme, port, path, or userinfo; a literal link-local/metadata
  address is rejected at load (ai-jail denies it under both flags).
  Plain `--allow-host` denies private-resolving targets; use
  `allow_private_hosts` for those.
- `allow_private_hosts`: egress to literal-IP targets that resolve
  private/CGNAT (`--allow-private-host`), the same bare-host shape.
- `forward_ports`: host loopback ports forwarded into the jail
  (`--forward-port`) — a metrics relay, an operator's local gateway, or a
  package relay the round must dial. Each a valid port 1-65535.
- `mounts`: host directories mounted read-write into the round's sandbox
  (`--rw-map <source>:<dest>`) — source is a host path (absolute or
  `~/…`, never the filesystem root) that must exist at submit and lie
  outside the repo (an in-repo mount would hand the rounds a write window
  on the host checkout — its own `.wings/aijail.yaml` included — so
  in-repo write scope extends through folder grants, never a mount);
  dest is a worktree-relative folder.
- `deny_paths`: worktree-relative paths the jail must not expose
  (`--deny-path`) — secrets or credentials a round must never read. Each
  entry a clean worktree-relative path or glob: no `..`, no leading `/`,
  no colon.
- `package_relay`: the http(s) URL of a package relay (no userinfo) that
  dev and test-dev jailed rounds stage their per-ecosystem proxy env
  against; the relay's host joins the same filtered-egress derivation as
  the round env (loopback rides the forwarded port, private/CGNAT gets
  `--allow-private-host`, anything else plain `--allow-host`). Empty
  stages no relay and grants no relay egress. Reviewer and hands rounds
  never stage it. A configured-but-unreachable relay fails fast.
- `env`: environment variables staged into every jailed round's env (a
  `name: value` map) before the filtered-egress derivation runs — a
  staged value rides the `--env` passthrough into the sandbox and yields
  its egress grants through the same derivation the round env rides. A
  staged value never clobbers: it applies only when the round env lacks
  that name, so an operator's own ambient (a private `GOPROXY` mirror)
  wins over config. Hands rounds stage nothing. Blocked at load — names
  prefixed `WINGS_`, the provider-derived names, `PATH`, `HOME` (wings
  control knobs and the round env's curated passthrough; staging cannot
  bypass the scrub lists), empty names, and values containing newlines.

The repo-staged `.wings/aijail.yaml` carries these same fields at the top
level — no `ai_jail:` nesting, and not a full wings config:

```yaml
deny_paths:
  - .env
  - credentials/**
package_relay: http://127.0.0.1:3128
```

Decoding is strict (an unknown key fails the load) and every grant is
validated at config load, so a malformed grant fails at submit instead of
partway into a round. The grants ride every jailed round of the run —
implementation, fix, rebuild, reviewer, and hands alike — on top of the
per-round egress. A jailed round's death-face failure reason — the
generic death wrap, its exhaustion twin, and the clean-exit api-error
face — is only the ANSI-stripped final output line, whole whatever its
length: no multi-line tail, no access-report banner, no escape bytes,
and no cap (the 2026-12-31 no-cropping ruling removed the byte caps).
The input-denied face keeps its own redacted whole-output diagnostic
instead (credential values masked).

**Package fetch through the relay.** `package_relay` stages
`HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY` into the round, so the project's
package manager fetches dependencies through the relay. Go needs no extra
grant: ai-jail already mounts the module cache (`$HOME/go/pkg/mod`), so
modules fetched through the relay persist across rounds on the host, and
`go mod vendor` keeps a copy under `vendor/` in the worktree so later
rounds build with no network at all:

```yaml
ai_jail:
  package_relay: http://127.0.0.1:3128
```

Flutter's pub cache is not among the jail's default mounts, so map the
host cache in and point dart at the mounted path, keeping fetched
packages across rounds (`.dart_tool` and `pubspec.lock` ride the worktree
as usual):

```yaml
ai_jail:
  package_relay: http://127.0.0.1:3128
  mounts:
    - source: ~/.pub-cache
      dest: .wings-pub-cache
```

The sandbox sees the host cache at `.wings-pub-cache` inside the
worktree; run `PUB_CACHE="$PWD/.wings-pub-cache" flutter pub get` (pin it
in the repo's build scripts or the run's brief) so fetches go through the
relay and land in the mounted cache.

**Staged env.** `env` stages variables into every jailed round before
the egress derivation runs, so a cold in-jail module fetch works even
when the worker's own environment carries no `GOPROXY` (an unset
variable yields no grant — Go's built-in default stays invisible to the
derivation):

```yaml
ai_jail:
  env:
    GOPROXY: https://proxy.golang.org,direct
```

Every parseable URL in the staged `GOPROXY` CSV joins the round's
grants (`--allow-host proxy.golang.org` here) through the existing
derivation — no separate `allow_hosts` entry needed. `.wings/aijail.yaml`
carries `env` the same way at the top level and wins over this section
whenever the file exists.

`wings` or `wings --help` prints full usage.
