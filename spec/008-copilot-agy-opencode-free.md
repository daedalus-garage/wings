# Spec 008: copilot and agy agents, opencode free mode

Status: execution-ready — decisions final (2026-12-30).

This doc is the design record for adding `copilot` and `agy` as jailed wings agents, collapsing opencode's free/unauthed mode, and the reviewer different-auth scope: a reviewer that uses a different auth than the dev agent, so a run can pair a custom-URL provider (keyed dev) with a CLI-auth-based reviewer. No code is touched in this session.

## Baseline: the reviewer different-auth scope is already implemented

`provider.reviewer.agent` and `provider.reviewer.auth` are already in the tree, landed by intervening work. Baseline that this spec builds on, not re-designs:

- `ProviderReviewerConfig` (`internal/config/config.go:796`): nested `provider.reviewer.{agent, auth, url, key, model}`; `validate()` rules at `config.go:834` — `auth: cli` refuses url/key/model (the CLI runs its own host login), `auth: unkeyed` refuses a key, `auth: cli` + agent `hands` refused (hands reads its provider only from staged config).
- Auth postures (`config.go:785-787`): `keyed` (default; per-field reviewer → serving fallback), `unkeyed` (endpoint/model override, credentials stripped), `cli` (whole serving wire stripped — `stripReviewerWire`, the reviewer CLI rides its own host config and login).
- Round application (`internal/activities/provider_failover.go:301-349`): `reviewerEnv` rewrites the round env per posture; `reviewerAgent` retargets the reviewer round's CLI via `WINGS_PROVIDER_REVIEWER_AGENT` — staging, host-state mounts, resume tracking, metrics selection, and the hands serve path all follow the reviewer's own CLI.
- Submit-time gates (`internal/runstart/runstart.go:294-303`): `AgentWireConflict` for the dev agent, `ReviewerWireConflict` for the reviewer chain's own agent-vs-wire ruling.
- `auth: cli` static egress (`jailed.go:1477-1484`): `cliReviewer` adds per-agent static hosts (codex → chatgpt.com, pi → api.anthropic.com).

The scope's target scenario already works for shipped CLIs: `agent: codex` + `provider.url` (keyed dev) with `provider.reviewer: {agent: claude, auth: cli}` (reviewer on host Claude login). This spec's job is to widen it: copilot and agy are ambient-login CLIs, so once admitted as agents they become valid `reviewer.agent` values under `auth: cli` — GitHub-login copilot or Google-login agy reviewing a keyed dev agent with zero new reviewer machinery.

## Problem statement

1. **copilot & agy**: `internal/config/config.go:2552` `agents` slice lists `claude, opencode, pi, aider, codex, hands`. Every layer switches on the agent name: `jailedAgentCLI`, `agentServingChannel`, `agentResumeFlag`/`agentResumeArgs`, per-agent jail mounts, `metricsRoundEnv`, `otelVersionFloors`, `jailEgressHosts` static sets, stream parsing, `ProviderReviewerConfig.validate` / `ReviewerWireConflict`. Neither `copilot` nor `agy` is wired in.
2. **opencode free/unauthed**: mostly landed already — `stageOpencodeProvider` returns `("", nil, nil)` when no `OPENAI_*` vars are exported (`internal/activities/opencodeprovider.go:112-114`), `AgentEnv` exports no `OPENAI_*` when unset, and `models.opencode.ai` is granted (`jailed.go:1512-1514`). The one remaining gap: `AgentWireConflict` (`config.go:2730`) still groups opencode with pi/codex/aider, so an anthropic-only config + `agent: opencode` fires a launch conflict even though free opencode dials `models.opencode.ai` natively and needs no serving channel.

## Design decisions (decided)

### 1. Agent admission — `internal/config/config.go`

- Before: `var agents = []string{"claude", "opencode", "pi", "aider", "codex", "hands"}`.
- After: append `"copilot"`, `"agy"`.

### 2. copilot (authed + keyed, mirroring codex's shape)

- **CLI** (`jailedAgentCLI`): `copilot -p <prompt> --silent --stream off --allow-all-tools` plus the output mode decided below. Prompt travels as the `-p` argument, not piped stdin (probe-derived) — the round builder needs a copilot branch alongside aider's `--message-file` precedent.
- **Auth**: `~/.copilot` (override `COPILOT_HOME`) mounted read-write via a new `copilotJailMounts()`, following `codexJailMounts`'s shape. Authed (default, no `OPENAI_*` in round env): no `COPILOT_PROVIDER_*` exports — host GitHub login stands. Keyed (round env carries `OPENAI_*`): a new `stageCopilotProvider(env)` maps `OPENAI_BASE_URL/OPENAI_API_KEY/OPENAI_MODEL` → `COPILOT_PROVIDER_BASE_URL`/`COPILOT_PROVIDER_API_KEY`/`COPILOT_MODEL` round-env exports. Env-only bridging (no staged file, no argv) — copilot's provider surface is env vars, unlike codex's `-c` overrides.
- **Serving channel**: `agentServingChannel("copilot")` → `"openai"` — `AgentWireConflict` covers copilot in the existing openai-wire branch; `ReviewerWireConflict` needs no new rule.
- **Resume**: `agentResumeFlag` → `-r` (alias `--resume <id>`); session id captured from the stream mode's session field.
- **Metrics**: native OTLP — `metricsRoundEnv` exports `COPILOT_OTEL_ENABLED=true` + `OTEL_EXPORTER_OTLP_ENDPOINT`; `otelVersionFloors["copilot"] = {1, 0, 129}` (`internal/activities/metricsrelay.go:246`).
- **Egress**: `cliReviewer` static set gains `copilot: api.github.com, api.githubcopilot.com` (dial-evidence set, probe-owed like codex's token-refresh note); keyed rounds derive their host from the staged `COPILOT_PROVIDER_BASE_URL` through the existing env-URL derivation.

### 3. agy (ambient-auth only, no wire)

- **CLI** (`jailedAgentCLI`): `agy -p <prompt> --output-format stream-json --dangerously-skip-permissions --no-server`, plus `--model <model>` only when a model is configured. Prompt as `-p` argument (same argv-transport branch as copilot). `--no-server` keeps the embedded language server inside the jail instead of attaching to a host-shared one — required for isolation.
- **Auth**: host Google login (`agy login`). `agyJailMounts()` mounts `~/.gemini/antigravity-cli` (override `ANTIGRAVITY_APP_DATA_DIR`) read-write. No CLI flags exist for provider URL or key: wings stages nothing, ever. agy is ambient-only — the codex-style keyed staging does not apply.
- **Serving channel**: `agentServingChannel("agy")` → `""` (falls through the switch like hands' default) — the launch gate never conflicts for agy; its round env may carry `OPENAI_*`/`ANTHROPIC_*` exports and agy ignores them.
- **Resume**: `agentResumeFlag` → `-r` / `--conversation <id>`; `-c`/`--continue` not wired (id-addressable resume only, matching every other agent).
- **Metrics**: none known — no OTLP floor, no `metricsRoundEnv` branch (probe-owed; agy's stream-json may carry usage events).
- **Egress**: `cliReviewer` static set gains `agy` with its dial inventory — unknown at design time; initial set probe-owed (antigravity/Google endpoints), same posture as the codex note at `jailed.go:1470-1476`.

### 4. opencode free mode — the one remaining change

- Before: `AgentWireConflict` `case "pi", "codex", "opencode", "aider"` fires when `open.URL == "" && anth.URL != ""` — an anthropic-only config refuses `agent: opencode`.
- After: opencode gets its own case returning `nil` when `open.URL == ""` (free mode: dials `models.opencode.ai` on its own auth, no serving channel to conflict with). With `open.URL` set, the existing branch stands unchanged (half-specified refusal included). `ReviewerWireConflict` inherits the same resolution through the shared channel logic.

### 5. Reviewer chain admission

- `ProviderReviewerConfig.validate` gains an agy ruling mirroring the hands one: `reviewer.agent: agy` together with `auth: keyed`/`unkeyed` (or any reviewer url/key/model) is refused — agy reads no staged endpoint, so a keyed-posture agy reviewer would silently review on its own ambient login while the config claims otherwise (misdirection ruling). copilot needs no special ruling: it is serveable keyed (env bridge) and ambient (`auth: cli`).
- No other reviewer machinery changes: `reviewerAgent` retargeting, posture stripping, and `ReviewerWireConflict` are agent-agnostic once the agents list and per-agent layers above exist.

### 6. Stream parsing — `internal/activities/agentstream.go`

A copilot branch extracting final assistant text, usage, and session id (probe inventory: `session.start.data.sessionId`, `assistant.turn_start`, `model.call_start`); an agy branch for claude-style `stream-json` NDJSON. Session id feeds the existing resume chain (`SessionTranscriptFor`/`WindowTranscriptFor` follow automatically).

## Decisions (2026-12-30)

- copilot output mode: `--output-format stream-json`. The parser branch mirrors `parsePiStream` (the repo's one JSONL parser shape — stability: a single parser family across agents, no second parse-after-exit mechanism), per-event usage keeps the metrics ledger honest for copilot rounds (quality), and the session id arrives from `session.start.data.sessionId` feeding the existing resume chain unchanged (experience). Market practice confirms it — headless-agent integrations (Claude Code's `--output-format stream-json` standard, pi, hands) wrap streaming JSONL, not final-object scraping; the probe's own event inventory was stream-derived. Trade: a modest parser branch a single-final-JSON mode wouldn't need. The first live copilot round probes the installed binary's exact stream schema (the source brief carried both spellings).
- copilot wire scope: openai-wire only. `agentServingChannel("copilot")` returns `"openai"`; an anthropic-only config + `agent: copilot` trips the launch gate exactly like codex/pi; anthropic-only operators pair copilot as the `auth: cli` reviewer instead. No `COPILOT_PROVIDER_TYPE` mapping — one staging path, one wire, one `AgentWireConflict` branch. Market practice confirms it: custom-URL providers in the wild overwhelmingly speak the openai wire (LiteLLM/OpenRouter-shaped gateways are the lingua franca), and dual-wire would double the staging surface and probe debt (hands remains the sanctioned exception, not a pattern to copy). Trade: an anthropic-only operator cannot run copilot as the dev agent — the documented remedy is claude for dev or a copilot reviewer.
- agy is ambient-auth only: no keyed staging, `agentServingChannel` → `""`, keyed/unkeyed reviewer postures refused for agy (mirror of the hands ruling).
- opencode free mode: only remaining change is the `AgentWireConflict` exemption when `open.URL` is empty; staging/env/egress pieces already landed.
- copilot keyed staging is env-only (`stageCopilotProvider` mapping `OPENAI_*` → `COPILOT_PROVIDER_*`), no staged file, no argv overrides.
- copilot/agy prompt transport is `-p` argv (probe-derived), not piped stdin; round builder gains branches alongside aider's precedent.

## Execution handoff

Ordered steps:

1. `internal/config/config.go` — append `"copilot"`, `"agy"` to `agents` (line 2552); give opencode its own `AgentWireConflict` case returning `nil` when `open.URL == ""` (free mode) while keeping the existing openai-branch behavior when set; add copilot to the openai-wire coverage so `AgentWireConflict` and `ReviewerWireConflict` classify it; add the `ProviderReviewerConfig.validate` agy ruling (refuse `reviewer.agent: agy` with `auth: keyed`/`unkeyed` or any reviewer url/key/model, naming the `auth: cli` remedy — mirror of the hands ruling at `config.go:853`).
2. `internal/activities/jailed.go` — `jailedAgentCLI` cases: copilot (`-p` argv prompt, `--silent --allow-all-tools`, stream-json output flags) and agy (`-p` argv prompt, `--output-format stream-json --dangerously-skip-permissions --no-server`, `--model` only when configured); `agentResumeFlag`/`agentResumeArgs` for copilot (`-r`) and agy (`-r`/`--conversation`); prompt-transport branches for both `-p`-argv CLIs alongside aider's `--message-file` precedent; `copilotJailMounts` (`~/.copilot`, `COPILOT_HOME` override, rw) and `agyJailMounts` (`~/.gemini/antigravity-cli`, `ANTIGRAVITY_APP_DATA_DIR` override, rw); `agentServingChannel`: copilot → `"openai"`, agy → `""`; `stageCopilotProvider(env)` mapping `OPENAI_BASE_URL/OPENAI_API_KEY/OPENAI_MODEL` → `COPILOT_PROVIDER_BASE_URL/COPILOT_PROVIDER_API_KEY/COPILOT_MODEL` (env-only, no staged file); `metricsRoundEnv` copilot OTLP branch (`COPILOT_OTEL_ENABLED=true` + `OTEL_EXPORTER_OTLP_ENDPOINT`); `jailEgressHosts`: `cliReviewer` static sets copilot → `api.github.com`, `api.githubcopilot.com` and agy → probe-owed initial inventory.
3. `internal/activities/metricsrelay.go` — `otelVersionFloors["copilot"] = {1, 0, 129}`.
4. `internal/activities/agentstream.go` — copilot stream-json parser branch (final text, per-event usage, session id from `session.start.data.sessionId`) mirroring `parsePiStream`; agy claude-style stream-json branch.
5. Docs: `cmd/wings/help.go`, `config-example.yaml`, `README.md`, `USAGE.md` — both agents; the keyed-dev + `reviewer.agent: copilot/agy` with `auth: cli` pairing; unkeyed opencode posture and its no-conflict ruling.
6. Tests: `internal/config/config_test.go` (agents list, conflict exemptions, agy reviewer ruling), `internal/activities/jailed_test.go` (CLI shapes, mounts, staging, transport branches, egress sets), `internal/activities/provider_failover_test.go` (reviewer chain under the new agents), `internal/activities/agentstream` tests (copilot/agy parsing, session capture), `internal/runstart/runstart_test.go` (reviewer gate with copilot/agy).
7. Verification: `go build -o /dev/null ./...` then `go test ./internal/config/... ./internal/activities/... ./internal/runstart/...` then `go test ./...`; probe notes owed on the first live copilot and agy rounds (stream schema, agy egress inventory, copilot token-refresh hosts).
