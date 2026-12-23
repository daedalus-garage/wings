# Spec 005: preflight failure stop + dependency chain release semantics

Status: in design — one gap open (Q1). Companion task: labyrinth #272 `fix-preflight-chain-semantics` (state `undefined` until Q1 closes). Rulings below were stamped by the maintainer 2026-12-23 in the filing session; this doc is the design record, the task desc is the round's running brief.

## Overview

Two run stop faces change shape. A red preflight baseline stops the run immediately instead of parking it, and a chained child whose parent stops without approval stops immediately instead of failing with a raw "chain is broken" workflow error. Both faces record Temporal ExecutionStatus Canceled and stamp WingsStatus `canceled`; the reason text (not the vocabulary) tells the two faces apart. Continuation past a stopped parent moves to the parent's own submission arg — a child continues onto `dependency.fallback_branch` only when the parent declared "my dependents may continue past my failure".

Temporal note (why Canceled): `WorkflowExecutionStatusUnspecified` is the enum's zero value, derived from how an execution ends — it is never assignable. The maintainer ruled Canceled for both stop faces ("use it for temporal status given the 2 new WingsStatus").

## Stamped rulings (2026-12-23)

1. Preflight red baseline (no `--skip-preflight`, non-test-only) stops the run: cancel error → Temporal Canceled, WingsStatus `canceled`. The suite-runner-missing park (`pipeline.go:1427`) is a resolution failure, not a failed test — it stays a park.
2. Parent-break child stop face: the gate's break path (`run.go:2262`) and the forced-release-nowhere-to-land error (`run.go:2253`) become the same canceled stop. Infrastructure errors (`maxConsecutiveTimeouts`, `run.go:2275`) stay raw workflow failures.
3. One shared WingsStatus value `canceled` for both faces; the reason text carries the distinction.
4. Continuation past a stopped parent requires the parent's arg: new parent-side `wings run` flag `--dep-continue`, threaded like `--dep-force`, upserted as a search attribute, read by the dependency probe, releasing onto `fallback_branch`. Mechanical naming decided directly here: search attribute `WingsDependsReleaseAttr = "WingsDependsRelease"` (follows the `WingsDependsOn` pattern), registered via `make custom-columns` in `internal/workflows/searchattrs.go`; RunStatus value `StatusCanceled RunStatus = "canceled"`; display name `canceled` in the UI/list vocabularies.
5. Fate of the child-side release mechanisms — open, Q1 below.

## File map — before/after

- `internal/workflows/pipeline.go` — `preFlightGate` (:1414-1478): before, the red-baseline path parks (`r.park`, :1476) and CompleteGreen turns it into a green COMPLETED + `PARKED: ` marker; after, it stamps WingsStatus `canceled` and returns a cancel error → Temporal Canceled, behind a fresh GetVersion change id so recorded park histories replay byte-identically. Also: `RunStatus` vocabulary (:494-513) gains `StatusCanceled`, and the `PipelineInput` gains the `DepContinue` frozen-at-start field beside `DepForce` (:231).
- `internal/workflows/run.go` — `awaitDependency` (:2199+): before, a terminal non-approving face with no release returns the raw "chain is broken" `fmt.Errorf` (:2262) → workflow Failed; after, the break paths (including the empty-fallback forced release, :2253) stamp WingsStatus `canceled` and return a cancel error. The gate additionally releases onto `FallbackBranch` when the probe reports the stopped parent's allowance (an OR beside `dependencyReleases`, per ruling 4). The gate upserts `WingsDependsRelease` beside `WingsDependsOnAttr` (:2202) when the input carries the flag. `setStatus` (:838) untouched — the new value rides the existing vocabulary.
- `internal/workflows/searchattrs.go` — before: five run-visibility columns; after: plus `WingsDependsRelease` (keyword), registered by `make custom-columns`.
- `internal/activities/depends.go` — `CheckDependencyActivity` (:182-243): before, it classifies the parent's execution status only; after, it reads the parent's search attributes from the same `DescribeWorkflowExecution` response (no extra call) and reports the allowance on `DependencyProbe` (new field, default false). The (Canceled, WingsStatus `canceled`) pair distinguishes a ruled stop from a wipe cancel (Canceled with a stale live-state stamp, `pipeline.go:471-472`) — the allowance reads the declared attribute, the stop-face classification reads the pair.
- `cmd/wings/flags.go`, `main.go`, `internal/runstart/runstart.go`, `cmd/wings/help.go`, `cmd/wings/completion.go` — before: no parent-side release arg; after: `--dep-continue` parses fresh-runs-only (the `--dep-force` posture, `flags_test.go:436-437`), help text beside `-dep` (:254-299), completion flag set (:415), threading flags → main → RunStartInput → PipelineInput.
- Display readers (reader map, sequence test each): `cmd/wings/pipeline.go` `runDisplayStatus` (:455-507 — before, a Canceled close renders "paused"; after, WingsStatus `canceled` renders `canceled` distinctly), `cmd/wings/ui.go` `runStatuses` (:770) + status colors (:374-385), `cmd/wings/pool.go` (:782), `cmd/wings/report.go` (:184), `cmd/wings/status.go` (:30, :64).
- `wings continue` — before: releases past parked/failed/timed-out faces (`help.go:292`); after: also releases past the two canceled stop faces (a preflight stop has no work to preserve — it fires before any worktree/branch/round; a canceled chain-break is likewise pre-work). Verify the current Canceled handling in the continue classification and extend if needed.
- Labyrinth stamping (`run.go:708`, fail-open): the round reports what the canceled faces stamp in its reply; no new labyrinth state, no new stamps without a ruling.
- Pending Q1: `cmd/wings/flags.go` (`--dep-force`) and `internal/config/config.go` `DependencyConfig` skip flags (`SkipParked/SkipFailed/SkipStuck/SkipCanceled`, `ReleasePosture` :1092-1097) — removal scope decided by Q1.

## Q1: fate of the child-side release mechanisms

Today a child releases past a stopped parent via two child-side channels: the `--dep-force` CLI arg and the `DependencyConfig` skip flags (`skip_parked`/`skip_failed`/`skip_stuck`/`skip_canceled`). The maintainer's ruling says continuation happens only when the failed parent's arg allows it — the child-side channels contradict that literally, and keeping them alongside the parent arg creates a second release mechanism. Options:

- A: Keep both — `--dep-force` and the skip flags keep releasing exactly as today; the parent arg is an additional gate (the natural one for preflight failures). Zero breakage, but two permanent release mechanisms that can drift — taxes the trio's stability axis forever, and the "only if the parent allows it" ruling stays untrue.
- B: Retire `--dep-force` only — one CLI mechanism gone, but the config skip flags remain a second child-side channel that still releases without the parent's blessing. Half-measure; the same stability tax survives in the config surface.
- C: Retire both — the child-side channels go (`--dep-force` starts erroring like other misplaced flags per the `flags.go:436` pattern; the skip flags are removed from `DependencyConfig`, validation, and config-example.yaml; `fallback_branch` and `enabled` stay). Release past a stopped parent has exactly one source: the parent's `--dep-continue`. Matches the ruling literally and the clean-break rename precedent (`eb2ff7a`, no compatibility shims). Trade-off: a larger removal diff (config schema, validation, tests), and chains whose parents predate the flag break at the gate — children cancel-stop and are resumable/re-submittable.

Recommendation: C — trio: stability (one release mechanism, no drift), quality (the allowance signal has one source, the parent's declaration — a reader never wonders which channel released a chain), experience (forensics read one search attribute to know why a chain released or broke). The cost is one removal pass, paid once.

- Answer:

## Execution handoff (sealed when Q1 closes)

Ordered steps (dev-only session, then test-only session — per labyrinth #272's phases):

1. `internal/workflows/pipeline.go`: add `StatusCanceled` to the vocabulary; add `DepContinue` to `PipelineInput`; convert the preflight red-baseline path to the canceled stop behind a fresh GetVersion change id.
2. `internal/workflows/run.go`: convert `awaitDependency` break paths to the canceled stop; add the allowance release path (probe-driven OR beside `dependencyReleases`); upsert `WingsDependsRelease` at gate engage.
3. `internal/workflows/searchattrs.go`: register the new column (`make custom-columns`).
4. `internal/activities/depends.go`: read the parent's search attributes in `CheckDependencyActivity`; extend `DependencyProbe` with the allowance field.
5. `cmd/wings/flags.go` + `help.go` + `completion.go` + `main.go` + `internal/runstart/runstart.go`: `--dep-continue` surface; Q1 removals if C.
6. Display readers per the reader map, each with a sequence test.
7. Test-only session: rewrite the pinned park-path tests (`flows_test.go:1035-1146`, `pipeline_test.go` preflight rows) and the chain-break matrix (`depends_test.go:358-907`) to the canceled stop with pre-marker replay pins; probe-allowance tests (`internal/activities/depends_test.go`); flag-surface pins; display-reader pins; a continue-resumes-the-canceled-stop pin; full suite green.

Verification: `go build -o /dev/null ./...`, then `TMPDIR=/tmp go test ./...` (hermetic runner: `.run.sh`); targeted: `go test ./internal/workflows/... ./internal/activities/... ./cmd/wings/... ./internal/config/... ./internal/runstart/...`.
