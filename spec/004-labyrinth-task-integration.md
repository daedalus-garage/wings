# Spec 004: labyrinth task integration

Status: decided; execution-ready.

## Overview

Wings runs can consume labyrinth-managed task briefs and keep the labyrinth task status in step with the run lifecycle, without breaking the jail boundary.

- Read path: a new run flag `-l/--labyrinth <task-ref>` feeds the task id at submit; the task's brief and full description become the prompt exactly as `-f` file content does today.
- Status path: worker-side activities stamp the labyrinth task as the run progresses — `started` when the first agent round dispatches, `implemented` when the run's implementation work is approved, `failed` when the run fails or parks. Wings never stamps `merged`: that state belongs to the landing, where the project's CI merges the branch to develop/master and labyrinth's grade flips the task.

## Integration contract (labyrinth)

One SQLite database per `$HOME` serves all projects (`~/.local/share/labyrinth/labyrinth.db`); a task is project-based, the project being the repo-root basename unless named explicitly. WAL plus a 5s busy timeout makes concurrent invocations safe.

- Every wings→labyrinth call passes the project explicitly via `-p` and parses only the machine face (`--json`); tables are never parsed.
- `state <task> <state>` sets a lifecycle state and stamps the change time; any transition is legal and idempotent. Lifecycle: `filed → implemented → merged → indexed`, side states `deferred` and `deleted`.
- `attach <task> <branch>` binds a local branch by ref name — rebase-transparent, requiring the branch to exist in the registered repo's `refs/heads`.
- Both writes are silent on success. Errors are `labyrinth: `-prefixed stderr lines with exit code 1; other stderr on exit 0 is the retention sweep and is ignored.

## Read path

- `-l/--labyrinth <task-ref>` on `wings run`. The project is the `labyrinth.project` config when set, else the repo-root basename.
- Resolution at submit: `labyrinth show <ref> --json -p <project>`; title, brief, and full description compose into the prompt text. Every downstream mechanism is untouched — workflow history, prompt templates, stdin delivery, the tiny shrink gate, the context window gate.
- Snapshot semantics: the prompt is fixed at submit; later labyrinth edits or retention pruning never affect a running pipeline.
- Exactly one content source, same contract as `-f`: `-l` is mutually exclusive with `-f` and the positional prompt, and replaces it.
- `-l` requires `labyrinth.enabled`. No auto folder grant exists (a labyrinth task has no folder); `--folder` keeps working independently.

## Status write path

- The jailed agent never touches labyrinth — no jail mounts, no agent-observable surface. One worker activity performs all writes; the database is written only from worker-process activities.
- Fail-open: any failure (binary missing, database locked, unknown task, unknown state, branch not found) appends a task-log note and never fails the run. Status bookkeeping is derived decoration, not a gate.

## State mapping

| Wings event | labyrinth write |
|---|---|
| First agent round dispatched (work starts) | `attach <ref> <branch>`, then `state <ref> started` |
| Implementation approved — the flow's review loop exits green | `state <ref> implemented` |
| Run fails or parks | `state <ref> failed` |

- `merged` is never a wings stamp. It is set out-of-band by the landing: the operator or project CI merges the preserved branch to the target (`develop`/`master`), and `labyrinth grade` flips the task. Wings' approve gates mean the work is ready to land, not landed.
- The implemented stamp rides each flow's implementation-loop exit site — the code-review APPROVED that ends the impl↔review loop (in `dev-only`, whose loop exit is the run's finish, it is that exit). A later test-phase rebuild that re-enters and re-exits the loop re-stamps the same value — idempotent, no guard state.
- The failed stamp rides the park site: any run that stops without completing its implementation stamps `failed`, including a run that fails before any agent round dispatched (`filed → failed` is legal in labyrinth's any-transition machine).
- Wings never stamps `merged`, `deferred`, or `indexed`; they remain landing-side/operator-side states.
- The started stamp rides the flow's opening agent-round dispatch site — structurally once per attempt; review and fix re-dispatches never re-enter it. The attach happens there because worktree and branch creation precede all rounds.
- A resumed run (`wings continue`) carries the ref into the new attempt; its opening dispatch re-stamps `started` (idempotent). Re-entry is operator-initiated and finite.
- A `started` write against an installed labyrinth that lacks the state fails open per the fail-open rule.

## Task reference

- `Request.LabyrinthTask` carries the ref from the CLI; `PipelineInput.LabyrinthTask` carries it into the workflow; the activity reads it from the input. `continuePipeline` forwards the previous attempt's ref beside `TaskFile`.
- `PipelineInput.LabyrinthProject` carries the config override; when empty the activity derives the repo-root basename from `input.RepoPath`.
- Transitions fire only when the ref is non-empty — ref presence is the per-run write gate; no extra flag rides the input.
- Worktree directory and branch naming keep using the issue id, unchanged.

## Configuration

```yaml
labyrinth:
  enabled: false   # master switch; -l refused when off
  project: ""      # -p override; empty → repo-root basename
```

No environment names exist for this feature (nothing secret; the values ride `PipelineInput` like `ReviewerSelfTest(cfg)` does). Database path, baseline, and integration targets stay in labyrinth's own `$HOME/.config/labyrinth/config.yaml`, resolved natively by the worker's HOME.

## Dependencies

- A labyrinth release whose lifecycle includes `started` and `failed`: both accepted by `state`, counted in `projects` accounting (`started` open, `failed` closed — labyrinth-side decisions to make there), and filterable via `-s started` / `-s failed`. Until the worker's installed labyrinth supports them, those writes fail open with a task-log note.

## Non-goals

- **No landing verdict from wings.** `merged` is the landing's state: the project's CI merges the branch to `develop`/`master` and `labyrinth grade` (content-based, squash-aware) sets it. Wings runs end at `implemented`; no grade call, no merge detection, no landing-verdict mechanism in the pipeline.
- **No polling or watch surface.** Status transitions are pushed by the write path, never polled.
- **No second task-brief carrier.** The prompt stays the single task text channel to agents; `-l` feeds it at submit like `-f` does.
- **No jailed labyrinth access.** The agent never runs labyrinth.

## File map (before/after)

1. **`internal/config/config.go`** — before: no labyrinth section. After: `LabyrinthConfig{Enabled bool, Project string}` in schema, defaults (`enabled: false`), validation; `config_test.go` covers defaults and round-trip.
2. **`config-example.yaml`** — before: absent. After: commented `labyrinth:` block in the example file's comment style.
3. **`cmd/wings/flags.go`** — before: the flag table holds `-f/--file`; `runPrompt` arbitrates `-f` vs the positional prompt. After: `-l/--labyrinth` registered; `runPrompt` arbitrates exactly one of `-f` / `-l` / positional with the mutual-exclusion error and the same replaces-the-prompt contract; `flags_test.go` covers the matrix.
4. **`cmd/wings/main.go`** — before: run dispatch resolves the prompt from `-f`/positional only. After: when `-l` is set, refuse unless `cfg.Labyrinth.Enabled`, then resolve via a new `resolveLabyrinthTask` helper — exec `labyrinth show <ref> --json -p <project>`, compose title/brief/full_desc into the prompt, project from the config override or `filepath.Base(abs repo)`; error face mirrors `read task file:` (`read labyrinth task: …`); `main_test.go` covers the disabled refusal, the failure face, and the compose shape.
5. **`internal/runstart/runstart.go`** — before: `Request`/`PipelineInput` carry no labyrinth fields. After: `Request.LabyrinthTask`, `PipelineInput.LabyrinthTask`, `PipelineInput.LabyrinthProject`; `runstart_test.go` pins the fields riding the input verbatim and the empty-ref no-op.
6. **`cmd/wings/pipeline.go`** — before: `continuePipeline` forwards `TaskFile` from the previous attempt. After: it forwards `LabyrinthTask` the same way; `pipeline_test.go` pins the forward.
7. **`internal/activities/labyrinth.go`** (new) — before: absent. After: one activity `LabyrinthStatusActivity{TaskRef, Project, Branch, State}` — when `Branch` is non-empty it runs `labyrinth attach <ref> <branch> -p <project>` first, then `labyrinth state <ref> <state> -p <project>`; both writes are silent, `labyrinth: `-prefixed stderr is the error channel, and failures fail open (caller logs the note). Hermetic tests via the subprocess-stub pattern: a stub `labyrinth` on a temp PATH recording argv.
8. **`internal/workflows/run.go`** — before: lifecycle sites write only the task log. After: three call sites when `input.LabyrinthTask != ""`, gated by a fresh GetVersion change id `labyrinthStatusChangeID`: a shared opener helper the flows call at their opening agent-round dispatch (attach + `started`, branch = the run's preserved branch name), a shared implemented helper at each flow's implementation-loop exit (`implemented`), and the park site (`failed`). Sequence tests: the opener fires exactly once per attempt and never on review/fix rounds; implemented fires on the loop exit and re-stamps idempotently on a test-phase rebuild re-entry; park fires `failed` once; the continue re-entry re-stamps `started` exactly once (convergence pin on that edge).
9. **`USAGE.md` + `README.md`** — `-l/--labyrinth` row in the run-flag table; the `labyrinth:` config block.

## Implementation order

1. `internal/config/config.go`: `LabyrinthConfig{Enabled, Project}` + defaults + validation; extend `config-example.yaml`; `config_test.go`.
2. `cmd/wings/flags.go`: register `-l/--labyrinth`; extend `runPrompt` arbitration; `flags_test.go` matrix (both flags, neither, `-l`+prompt, `-f`+`-l`).
3. `cmd/wings/main.go`: enabled gate + `resolveLabyrinthTask` + project derivation; thread `LabyrinthTask` into `startPipelineFolders` → `runstart.Request`; `main_test.go`.
4. `internal/runstart/runstart.go`: the three fields; `runstart_test.go`.
5. `cmd/wings/pipeline.go`: `continuePipeline` forwards the ref; `pipeline_test.go`.
6. `internal/activities/labyrinth.go`: the status activity + hermetic stub tests (argv pinning for attach/state/`-p`, stderr error face, fail-open contract).
7. `internal/workflows/run.go`: `labyrinthStatusChangeID`; shared opener + implemented-loop-exit + park call sites; sequence tests per flow opener (feature-dev and tiny minimum, one per flow body) including the rebuild re-entry idempotency pin, the park `failed` pin, and the continue re-entry convergence pin.
8. `USAGE.md` + `README.md` rows.

## Verification

```bash
go build -o /dev/null ./...
go test ./cmd/wings/... ./internal/config/... ./internal/runstart/... ./internal/activities/... ./internal/workflows/...
```

## Execution record: dev-only round (2026-12-20)

All eight dev-only items implemented; working tree left uncommitted for the pipeline. In-round `go build`/`go test` were impossible in this sandbox: the HTTP proxy answers `403 Forbidden` for proxy.golang.org and the module cache is empty, so nothing compiles here — verification available in-round was gofmt parse-cleanliness on every touched file, a full manual caller/symbol audit, and the greps below (all passing). The gates remain the pipeline's.

Decisions taken where the doc left a seam (none contradict a ruling):

- **`runPrompt` signature** gained the `-l` ref: `runPrompt(taskFile, labyrinthRef string, args []string)`; `("", nil)` with a ref means the dispatch resolves the prompt. **Breaks `cmd/wings/main_test.go:555`** (`runPrompt(tt.taskFile, tt.args)` — compile error in package cmd/wings); the test phase rewrites the arbitration matrix (item 2's acceptance anticipated this).
- **`-l` run-scoping** refuses outside `run` AND in append mode (`-l/--labyrinth only applies to a fresh run`) — `-f`'s exact wording ("only applies to run") would let `run -a … -l ref` parse and silently drop the ref. Same error shape family as `-folder`/`-task`.
- **Workflow test environments**: runs whose input carries no `LabyrinthTask` never issue the `labyrinthStatusChangeID` GetVersion (the memoization short-circuits on the ref first), so every existing workflow test replays without new `OnGetVersion` mocks; only labyrinth-carrying test inputs need the mock.
- **Activity shape**: `LabyrinthStatusInput{TaskRef, Project, Branch, State}` as pinned; the project string is derived by the shared workflow helper (`LabyrinthProject` override, else `filepath.Base(input.RepoPath)`) since the pinned input carries no RepoPath — the `-p` value on the wire is exactly as specified. On failure the activity itself appends the task-log note (`appendTaskLog` only works inside an activity context) and returns the error; the workflow caller logs and continues.
- **Implemented-stamp sites**: the shared `codeReviewLoop` exit (feature-dev + test-only's post-rebuild review), dev-only's run-finish approval, investigate/refactor/bug-fix loop approvals, every tiny sub-task acceptance, and feature-dev's test-only hand-off approval (that run's only impl↔review exit). The failed stamp rides `parkRaw` — one site covering `park` and the tiny freshness parks.
- **`continuePipeline`** forwards `prev.LabyrinthTask` beside `TaskFile`, plus `prev.LabyrinthProject` (frozen-at-start family, so a continue cannot retarget stamps at another project).
- **Files beyond the file map** (required for the feature to work end to end): `cmd/wings/worker_run.go` (activity registration — without it every stamp fails "activity not registered"), `cmd/wings/help.go` (run screen synopsis, flags list, `-l` FLAGS entry — the CLI's own doc surface, same spirit as item 8).
- **`cmd/wings/USAGE.md` does not exist at tree 7994544**; the run-flag table lives in the repo-root `USAGE.md` — item 8 delivered there.
- Maintainer-owned item (labyrinth release with `started`/`failed`) skipped per the round rules: host-side/cross-project; the shipped code fails those writes open with a task-log note until the release lands.
