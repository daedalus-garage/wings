# Spec 006: package relay for jailed dev rounds

Status: design complete — Q1–Q3 answered by the maintainer. Companion task: labyrinth #254 `relay-dependencies` (state `filed`). This doc is the design record; the task desc is the round's running brief.

## Overview

Jailed dev rounds need a bounded, config-driven path to fetch dependencies (Go modules, Python wheels, npm packages, Rust crates, Flutter/Dart packages) without adding unrestricted `--network` to the jail. The relay is staged as standard per-ecosystem proxy environment variables for dev and test-dev jailed rounds only — reviewer and hands rounds carry no relay grant. A configured-but-unreachable relay fails fast with a named error; malformed config fails closed.

## Stamped rulings (from Q&A session)

Q1: relay config key → `ai_jail.package_relay`, nested under the existing `ai_jail` model (task #2 surface), typed and validated.
Q2: relay-unreachable behavior → fail fast with a named error (`errPackageRelayUnreachable`) surfaced in round stderr/review comments; no silent degradation.
Q3: relay scope → dev rounds + test-dev rounds only; reviewer rounds carry no grants by design; hands rounds out of scope.

## Trio lens justification

- Stability: one relay setting under `ai_jail`, one egress derivation path reused, no per-language branches — no second mechanism, no duplicated logic.
- Quality: fail-fast named error on relay-down; relay-deployment controls destination allowlisting; credentials never enter history/argv/logs/config.
- Experience: forensics read one config key and one relay URL to know why a package fetch failed; no mysterious silent hangs.

## File map — before/after

- `internal/config/config.go` — before: no package-relay setting; after: typed, validated `ai_jail.package_relay` setting under the existing `ai_jail` model, validated URL, fail-closed default.
- `config-example.yaml` — before: no relay docs; after: documents `ai_jail.package_relay` security posture for Go (`GOPROXY`), Python (`PIP_INDEX_URL`), JS/TS (npm registry), Rust (`CARGO_REGISTRY`), Flutter/Dart (`PUB_HOSTED_URL`), plus the warning that host-side relay deployment is an operational prerequisite.
- `internal/activities/jailed.go` — before: no relay staging in jail composers; after: derive and stage per-ecosystem proxy env vars from `ai_jail.package_relay` for dev and test-dev jailed rounds only; reviewer jailed rounds unchanged (no grants); relay-down fail-fast error before launch.
- `internal/activities/handsserve.go` — before: no relay; after: **no change** — hands rounds out of scope per Q3.
- `USAGE.md` — before: no package-relay docs; after: config docs plus working Go and Flutter examples showing package fetching from inside ai-jail through the relay, vendored/cached paths, and the bounded-network posture.
- Tests — before: no relay tests; after: config parsing/validation, secret non-propagation (credentials never in history/argv/logs/config), normal-round and dev-round relay argv/environment composition, no-relay behavior, malformed relay behavior (fails closed), explicit relay ports, preservation of existing provider/metrics egress, relay-down fail-fast.

## Q&A record (decided, no residue)

### Q1: Relay config key shape → A

Nested under `ai_jail.package_relay` — typed, validated setting under the existing model. Reuses task #2's per-project jail customization surface; no competing egress config.

- Answer: A

### Q2: Relay-unreachable behavior → A

Fail fast with a named error (`errPackageRelayUnreachable`), surfaced in the round's stderr and review comments. No silent degradation.

- Answer: A

### Q3: Relay scope → dev rounds + test-dev rounds only

Relayer staged for dev and test-dev jailed rounds; reviewer rounds carry no grants by design; hands rounds out of scope.

- Answer: dev rounds + test-dev rounds only; reviewer and hands rounds unchanged

## Execution handoff

Ordered steps (dev-only session, then test-only session):

1. `internal/config/config.go`: add typed, validated `ai_jail.package_relay` setting; validate URL; fail-closed default (disabled when unset).
2. `config-example.yaml`: document `ai_jail.package_relay` with security posture for Go, Python, JS/TS, Rust, Flutter/Dart; note host-side relay deployment is an operational prerequisite.
3. `internal/activities/jailed.go`: derive and stage per-ecosystem proxy env vars (`GOPROXY`, `PIP_INDEX_URL`, npm registry config, `CARGO_REGISTRY`, `PUB_HOSTED_URL`) from the relay setting for dev + test-dev jailed rounds only; add relay-down fail-fast error before launch.
4. Tests: config parsing/validation, secret non-propagation, argv/env composition for dev-round relay, no-relay behavior, malformed relay fails closed, explicit relay ports, preservation of existing provider/metrics egress, relay-down fail-fast.
5. `USAGE.md`: working Go and Flutter examples; vendored/cached paths; bounded-network posture.
6. `go build -o /dev/null ./...` then `TMPDIR=/tmp go test ./...` (targeted: `./internal/config/... ./internal/activities/...`).

## Immediate parallel action (operational, zero code)

Status: continuation — the code fix for the parked run `wings-eyes-metric` has landed on branch `aborted/issue-eyes-metric` (type conversions: `DashboardSection.Items` is `[]DashboardSectionItem`, not `[]string`; `go build -o /dev/null ./...` and `go test ./...` are green). Recheck: host-side `go get github.com/daedalus-garage/eyes@v0.0.2` (or `go mod tidy`) at the repo root where egress is granted, touching nothing else, then `TMPDIR=/tmp go test ./...`, then re-run the pipeline. This is separate from spec 006 and does not depend on the relay being built.
