# Spec 006: package relay for jailed dev rounds

Status: design complete — decided. This doc is the feature description.

## Overview

Jailed dev rounds need a bounded, config-driven path to fetch dependencies (Go modules, Python wheels, npm packages, Rust crates, Flutter/Dart packages) without adding unrestricted `--network` to the jail. The relay is staged as standard per-ecosystem proxy environment variables for dev and test-dev jailed rounds only — reviewer and hands rounds carry no relay grant. A configured-but-unreachable relay fails fast with a named error; malformed config fails closed.

Alongside the relay, dependency provisioning is run-local: the jailed agent may create or update the repository's native vendor tree or dependency cache inside the worktree, and later jailed, reviewer, and test activities observe that state for free (same worktree). Wings never silently commits generated dependency artifacts and never rewrites dependency manifests — project-specific vendoring commands stay the project's native commands, and the wings mechanism stays package-manager agnostic.

## Decisions

- Relay config key: `ai_jail.package_relay`, nested under the existing `ai_jail` model, typed and validated. Hard prerequisite: the `ai_jail:` section lands first — it does not exist in the tree until that landing.
- Relay-unreachable behavior: fail fast with a named error (`errPackageRelayUnreachable`) surfaced in round stderr/review comments; no silent degradation.
- Relay scope: dev rounds + test-dev rounds only; reviewer rounds carry no grants by design; hands rounds out of scope. The relay stages through its own role-scoped path under `ai_jail.package_relay`, structurally separate from the `JailOverrides` grant increment — the uniform-increment ruling (every jailed round, no role checks) stays intact for grants; the relay's narrower scope is inherent to its own staging path, not a role check in the grant mapping. Least privilege: reviewer and hands rounds never carry package-registry egress (confirmed 2026-12-29 against the uniform-grant posture; market practice backs role-scoped egress — build stages fetch dependencies, review stages do not).
- Sequencing (2026-12-29): the `ai_jail:` section lands first; the relay builds strictly on the landed section and reuses its submit-time fail-fast validation machinery. No relay-side bootstrapping of the section.

## Rationale

- Stability: one relay setting under `ai_jail`, one egress derivation path reused, no per-language branches — no second mechanism, no duplicated logic.
- Quality: fail-fast named error on relay-down; relay-deployment controls destination allowlisting; credentials never enter history/argv/logs/config. The relay host/port joins the same filtered-egress derivation used for dev and test-dev rounds — explicit port preserved where the installed ai-jail contract supports it, no second ad-hoc host allowlist; provider, metrics, loopback, and operator grants unchanged.
- Experience: forensics read one config key and one relay URL to know why a package fetch failed; no mysterious silent hangs.

## Default ecosystem support

Go, Flutter/Dart, JavaScript/TypeScript, Python, and Rust. Acceptance demonstrates the native offline dependency path for each — Go vendoring, Flutter/Dart package-cache offline use, npm-compatible cache/offline use, Python wheelhouse or cache offline use, Cargo vendoring/cache offline use. These are default support examples and compatibility pins, not permission to add a separate hard-coded implementation branch per package manager; the shared mechanism remains language-agnostic.

## File map — before/after

- `internal/config/config.go` — before: no package-relay setting; after: typed, validated `ai_jail.package_relay` setting under the landed `ai_jail` model (prerequisite), validated URL, fail-closed default.
- `config-example.yaml` — before: no relay docs; after: documents `ai_jail.package_relay` security posture for Go (`GOPROXY`), Python (`PIP_INDEX_URL`), JS/TS (npm registry), Rust (`CARGO_REGISTRY`), Flutter/Dart (`PUB_HOSTED_URL`), plus the warning that host-side relay deployment is an operational prerequisite.
- `internal/activities/jailed.go` — before: no relay staging in jail composers; after: derive and stage per-ecosystem proxy env vars from `ai_jail.package_relay` for dev and test-dev jailed rounds only; the relay host/port joins the same filtered-egress derivation (no second allowlist); reviewer jailed rounds unchanged (no grants); relay-down fail-fast error before launch.
- `internal/activities/handsserve.go` — before: no relay; after: **no change** — hands rounds out of scope.
- `USAGE.md` — before: no package-relay docs; after: config docs plus working Go and Flutter examples showing package fetching from inside ai-jail through the relay, vendored/cached paths, and the bounded-network posture.
- Tests — before: no relay tests; after: config parsing/validation, secret non-propagation (credentials never in history/argv/logs/config), normal-round and dev-round relay argv/environment composition, no-relay behavior, malformed relay behavior (fails closed), explicit relay ports, preservation of existing provider/metrics egress, relay-down fail-fast.

## Execution handoff

Dispatch order: the `ai_jail:` section lands first, then the relay. Ordered steps (dev-only session, then test-only session):

1. `internal/config/config.go`: add typed, validated `ai_jail.package_relay` setting; validate URL; fail-closed default (disabled when unset).
2. `config-example.yaml`: document `ai_jail.package_relay` with security posture for Go, Python, JS/TS, Rust, Flutter/Dart; note host-side relay deployment is an operational prerequisite.
3. `internal/activities/jailed.go`: derive and stage per-ecosystem proxy env vars (`GOPROXY`, `PIP_INDEX_URL`, npm registry config, `CARGO_REGISTRY`, `PUB_HOSTED_URL`) from the relay setting for dev + test-dev jailed rounds only; add relay-down fail-fast error before launch.
4. Tests: config parsing/validation, secret non-propagation, argv/env composition for dev-round relay, no-relay behavior, malformed relay fails closed, explicit relay ports, preservation of existing provider/metrics egress, relay-down fail-fast.
5. `USAGE.md`: working Go and Flutter examples; vendored/cached paths; bounded-network posture.
6. `go build -o /dev/null ./...` then `TMPDIR=/tmp go test ./...` (targeted: `./internal/config/... ./internal/activities/...`).
