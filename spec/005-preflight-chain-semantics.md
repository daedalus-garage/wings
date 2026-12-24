# Spec 005: preflight failure stop + dependency chain release semantics

Status: decided; execution-ready. Companion task: labyrinth #272 `fix-preflight-chain-semantics` (filed). Rulings stamped by the maintainer 2026-12-23 across the filing session and this design session; the stamp log at the bottom is the sequence, and the latest stamp wins where earlier text disagrees.

## Overview

Two run stop faces change shape, and the dependency chain's release knob becomes one uniform tri-state verb:

- A red preflight baseline stops the run immediately instead of parking it: Temporal ExecutionStatus Canceled, WingsStatus `canceled`.
- A chained child whose parent stops without approval continues onto `dependency.fallback_branch` by default (skip=true), and an explicit `skip=false` — per state in config, globally on the CLI — refuses the release and breaks the chain into the canceled stop face.
- One verb everywhere: `skip`. Config keys keep their names (`skip_parked`/`skip_failed`/`skip_stuck`/`skip_canceled`); the CLI arg is renamed `--dep-force` → `--dep-skip`.

Temporal note (why Canceled): `WorkflowExecutionStatusUnspecified` is the enum's zero value, derived from how an execution ends — never assignable. The maintainer ruled Canceled for both stop faces.

## The knob (single source of truth)

| Setting | Meaning |
|---|---|
| unset | skip=true — release past every stopped parent state (parked, failed, timed out, canceled, terminated) onto `fallback_branch` |
| explicit true (config key or `--dep-skip`) | same as unset — release |
| explicit false (`skip_<state>: false`, or `--dep-skip=false`) | refuse that state (config, per state) / refuse all stopped states (CLI, global) — the chain breaks into the canceled stop face |
| always refused regardless | paused (not stopped), "not found" (a vanished id is a broken submit, `run.go:2120-2130`), empty `fallback_branch` |

Precedence: the CLI arg, when present, overrides the config's per-state keys (the `--dep-force`-overrides-everything posture, renamed). The existing `*bool` config fields already carry the tri-state (nil = unset).

## Stamped rulings (2026-12-23, final shape)

1. Preflight red baseline (no `--skip-preflight`, non-test-only) stops the run: cancel error → Temporal Canceled, WingsStatus `canceled`, reason text naming the preflight failure. The suite-runner-missing park (`pipeline.go:1427`) is a resolution failure, not a failed test — it stays a park. `--skip-preflight` and the test-only flow's red-baseline openings unchanged.
2. Child stop face: the gate's break paths (`run.go:2253-2263`) become the canceled stop — Temporal Canceled, WingsStatus `canceled` — instead of the raw "chain is broken" workflow failure. They fire for an explicit skip=false refusal, a vanished dependency id, and an empty fallback branch. Infrastructure errors (`maxConsecutiveTimeouts`, `run.go:2275`) stay raw failures.
3. One shared WingsStatus value `canceled` for both faces (`StatusCanceled RunStatus = "canceled"`, `pipeline.go:494-513`); the reason text tells the faces apart, not the vocabulary.
4. Release defaults true (skip=true by default): every stopped parent state releases onto `fallback_branch` with no flag required. Explicit false is allowed and is the only refusal path besides the structural ones.
5. Uniform verb `skip` across arg and config: config keys unchanged; the CLI arg renames `--dep-force` → `--dep-skip` (clean-break, no alias). Setting true anywhere is identical to the default.
6. Superseded (filing session): the parent-side `--dep-continue` mechanism (flag, `WingsDependsRelease` search attribute, probe allowance read) is not built — the release decision lives entirely in `dependencyReleases` over the tri-state knob; no probe change, no new search attribute.

## File map — before/after

- `internal/workflows/pipeline.go` — `preFlightGate` (:1414-1478): before, the red-baseline path parks (:1476) and CompleteGreen turns it into green COMPLETED + `PARKED: ` marker; after, it stamps WingsStatus `canceled` and returns a cancel error → Temporal Canceled, behind a fresh GetVersion change id so recorded park histories replay byte-identically. RunStatus vocabulary (:494-513) gains `StatusCanceled`. No input-shape change beyond the arg rename below.
- `internal/workflows/run.go` — `dependencyReleases` (:2120-2141): before, release needs the force set or a state's skip flag plus release posture; after, the tri-state knob — unset/explicit-true releases the stopped-state set, explicit false refuses that state (config) or all stopped states (CLI), paused and "not found" refuse structurally. `awaitDependency` (:2199+) break paths: before, raw "chain is broken" `fmt.Errorf` (:2262) → workflow Failed; after, canceled stop + WingsStatus `canceled`. The release keeps its loud log and `WingsStartedAt` stamp (:2239-2242).
- `internal/workflows/pipeline.go` `PipelineInput` (:231 area) — `DepForce bool` becomes the tri-state `DepSkip` (nil = unset / true / false), threaded unchanged otherwise.
- `cmd/wings/flags.go`, `main.go`, `internal/runstart/runstart.go` — `--dep-force` parses as `--dep-skip` with the `=value` form (unset / `true` / `false`), still fresh-runs-only alongside `-dep` (the `flags_test.go:436-437` posture); `DepForce`'s threading becomes `DepSkip`.
- `cmd/wings/help.go` (:254-299), `cmd/wings/completion.go` (:415), `config-example.yaml` — text updated: one verb, default release, explicit false refuses; the `dependency:` skip keys documented as tri-state.
- Display readers (reader map, sequence test each): `cmd/wings/pipeline.go` `runDisplayStatus` (:455-507 — before, a Canceled close renders "paused"; after, WingsStatus `canceled` renders `canceled` distinctly), `cmd/wings/ui.go` `runStatuses` (:770) + status colors (:374-385), `cmd/wings/pool.go` (:782), `cmd/wings/report.go` (:184), `cmd/wings/status.go` (:30, :64).
- `wings continue` — verify the continue classification accepts the canceled stop faces (`help.go:292` lists the stopped faces continue releases past; a preflight stop has no work to preserve — it fires before any worktree/branch/round) and extend if needed.
- `internal/activities/depends.go` — unchanged (no probe change).
- Labyrinth stamping (`run.go:708`, fail-open): the round reports what the canceled faces stamp in its reply; no new labyrinth state, no new stamps without a ruling.

## Stamp log

1. Filing session (task #272): preflight stop + parent-break canceled faces; parent-side `--dep-continue` arg; open question on the child-side args' fate.
2. Maintainer: true default — release defaults on, args set true, no opt-out. Parent-side mechanism dropped as moot; Q1 dissolved.
3. Maintainer (this stamp): uniform verb `skip`; explicit `skip=false` allowed as the opt-out (updates stamp 2's "no opt-out"); CLI arg renames to `--dep-skip`; config keys keep their skip verb. Q2 resolved: none of its A/B/C — the verb conflict dissolves by adopting one verb with both faces exposed.

## Execution handoff

Dev-only session (application code only; record test breakage for the test phase):

1. `internal/workflows/pipeline.go`: add `StatusCanceled` to the vocabulary; convert the preflight red-baseline path to the canceled stop behind a fresh GetVersion change id; `PipelineInput.DepForce` → tri-state `DepSkip`.
2. `internal/workflows/run.go`: rewrite `dependencyReleases` to the tri-state knob; convert `awaitDependency` break paths to the canceled stop.
3. Display readers per the reader map, each with a sequence test.
4. `cmd/wings/flags.go` + `help.go` + `completion.go` + `main.go` + `internal/runstart/runstart.go`: `--dep-skip` rename and `=value` tri-state parsing; `config-example.yaml` wording.

Test-only session (owns every test edit):

5. Rewrite the pinned preflight-park tests (`internal/workflows/flows_test.go:1035-1146`, `pipeline_test.go` preflight rows) to the canceled stop, with a replay pin that pre-marker history still parks.
6. Rewrite the release/break matrix (`internal/workflows/depends_test.go:358-907`): default release past every stopped state; explicit false refuses (per-state config and global CLI); explicit true identical to default; paused and "not found" structural refusals; canceled stop faces; arg-overrides-config precedence pins.
7. Flag-surface pins (`flags_test.go:423-460`, `completion_test.go:620-631`) for `--dep-skip`; display-reader pins for the new status; a continue-resumes-the-canceled-stop pin; full suite green.

Verification: `go build -o /dev/null ./...`, then `TMPDIR=/tmp go test ./...` (hermetic runner: `.run.sh`); targeted: `go test ./internal/workflows/... ./internal/activities/... ./cmd/wings/... ./internal/config/... ./internal/runstart/...`.
