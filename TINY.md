# Tiny mode (`tiny`)

Tiny mode serves a deployment from small self-hosted models — small context windows, low output ceilings, the openai wire — through a flow shaped for them: the micro-stepped atomic loop. The target agent is `pi`; one jailed-agent round runs at a time (no two provider requests in flight). It is config-gated under the `tiny:` section, and with `tiny.enabled: true` a `wings run` without an explicit `-w` starts the tiny flow (an explicit `-w` always wins). Tiny and `mid` are mutually exclusive — one model tier per deployment; setting both fails the config load naming both keys. Both also require `verdict_repair.url` and `verdict_repair.model` at load, since a small model is the marker-less-verdict generator; the shared repair path is documented in [MID.md](MID.md).

## Configuration

```yaml
tiny:
  enabled: true
  parser:
    url: ""
    key: ""
    model: qwen2.5-coder:3b   # optional; enables the tool-call relay
  planner:
    url: ""
    key: ""
    model: ""
  final_review: true           # optional; unset/true = provider.reviewer → serving chain; false = serving only
  max_input_tokens: 4098       # optional; 0/unset = the 4098 default (DefaultTinyMaxInputTokens), negative fails the load
  provider_switch_delay: "0s"    # optional; unset/0s = disabled (immediate switch, no pre-heat), e.g. "5s", "30s"
```

- **Flow gating:** `tiny.enabled: true` reroutes a defaulted `-w` to the tiny flow; `max_concurrent_agent_runs` is clamped to 1 under tiny (a cold repo cannot be explored concurrently by a small window).
- **Aider under tiny:** aider's weak/editor models are pinned via `AIDER_MODEL` under `WINGS_TINY`.
- **Sampler knob:** the deployment's `temperature` (and the other sampler fields) stage into pi rounds; the planner prompt is written for `temperature: 0.2`.
- **Breaking reshape (2026-10-02):** the former top-level `tiny: true` boolean moved into this section — migrate by renaming it `tiny.enabled`; the historical boolean still loads (it decodes into `enabled`), so an un-migrated config keeps working.

## The tiny flow (`internal/workflows/tiny.go`)

Tiny requires a discoverable native test suite before anything runs: every sub-task round is gated on the suite's output, so a repository whose preflight finds no suite command parks at the gate — before any agent budget is spent — instead of failing opaquely on the first empty suite command mid-run.

### Planner: TINY-PLAN.md plan, parse, repairs, salvage

A planner round writes the plan **to TINY-PLAN.md at the worktree root** (the file is the plan's only delivery — the workflow reads it from disk and its contents ride review and parsing unchanged; the round's terminal prose is narration), and a separate parse round in a fresh session of its own transcribes it into the ordered queue of `TinySubtask` entries (`id`, `type`, `target_files`, `description`, `acceptance_criteria`) — 1–2-file sub-tasks, each verifiable against its own acceptance criteria. The parse round's validation rejects a subtask without target files.

A malformed parse gets two deterministic repairs first — a trailing-comma strip (`stripTrailingCommas` — string-aware, escape-correct, only commas directly before `}`/`]` outside string literals) and a bracket closure of a reply carrying at least one complete element whose final closers were dropped; the run memo is stamped `ParseQueueRepaired` when either fires — and then exactly one strict re-ask (`tiny_parse_reask`, quoted wording pinned by tests, resumed in the parse round's own conversation so the model sees and corrects its previous reply); a still-unparseable second reply parks the run naming the failing stage.

Before that park, a parse round killed on the deliver contract gets one automatic transcription pass by the parsing AI — the tool-parse salvage (`tiny.parser.model`, one `TinyParseSalvageActivity` call, never retried): the kill's captured stranded prose rides the same transcription prompt, the reply is validated by exactly the parse machinery, a recovered queue continues the pipeline with the run memo stamped `ParseSalvaged`, and a not-recovered kill parks exactly as the unarmed path would have. The salvage is fail-open by contract — an unconfigured, unreachable, or timed-out parsing seat parks the run — and the salvage is the parse stage's tool-parse seat alone. The reviewer stage arms its own separate no-delivery handling (a deliver-contract-killed review's captured prose rides the verdict parse → repair into a synthetic verdict, fail-open the same way), but no generalized auto-parse exists.

### Atomic loops: implement ↔ suite ↔ review, write-fenced

Each sub-task then runs its own implement ↔ review loop: the worker conversation chains across the run (progressive context) while every review round is a completely fresh reviewer session (no WORKER context leaks into REVIEW), the native suite runs every round as terminal ground truth (a red suite blocks approval — never self-confirmation), and a sub-task parks after `maxTinyStepRounds` (8) non-converging rounds, the counter resetting per sub-task. A red round's suite logs travel to the fix prompt; green logs stay out of the review prompt — the reviewer can run the suite itself, and a context-limited model should not carry a full green log it does not need.

The structural half of the fencing sits at the acceptance point: a sub-task is accepted only when the suite is green **and** the fresh reviewer approves, and at exactly that point a write-scope gate diffs the worktree against the sub-task's declared target files plus every earlier accepted sub-task's (plus the run's own allowed paths) — a diff that leaves the scope parks the run for the maintainer rather than stripping files silently. A red suite blocks first, whatever the diff touches; the gate is version-marker-gated like the other pipeline gates, so replays of older runs keep their recorded behavior.

A run's flow is fixed at start; `continue` resumes it under the same flow, keeping tiny's per-round command and no-suite park on resume.

## Per-role provider overrides

Every tiny round resolves to one of four roles, and each role can carry its own provider values — model, endpoint url, key, context window, and wire-level thinking toggle — independently of the serving `provider` section. The resolution is by round, not by flow position: the plan and re-plan rounds (session role `planner`) resolve as **planner**; the parse, step, and fix rounds (the coding model's rounds, session role `dev`) resolve as **dev**; every sub-task's review loop resolves as **reviewer**; and the last sub-task's review loop resolves as **final-reviewer** — that loop is the run's terminal review, and it is the only review whose worktree diff carries every earlier sub-task's accepted work, i.e. the cumulative diff of the whole plan (the motivating case: a larger window or a different brain for exactly that review, where shared-window runs get context-tight).

### Planner: tiny.planner

The tiny-plan step (session role `planner`, the `--skip-tool-check` round, its own conversation separate from the coding model's) consults `tiny.planner` first: `url`/`key`/`model` under `tiny.planner`, with `url`/`key` falling back to the serving `provider` values, and `key` may be omitted. An unset `tiny.planner` means the planner inherits the serving `provider` values byte-identically — one model covering planner and coder, the collapse a configured `tiny.planner` exists to break. The planner's output reaches the coding rounds only as prompt text (the approved plan rides the first tiny-step prompt), never as shared session state.

### Dev: dev section

The coding model's rounds — parse, step, and fix (session role `dev`) — resolve the `dev` section (`url`/`key`/`model`/`context_tokens`/`disable_thinking`), each unset field falling back to the serving `provider` value. The planner stage never inherits this group: the coding model stages only coding rounds.

### Reviewer: provider.reviewer

Reviewer rounds (every sub-task's review loop) consult `provider.reviewer` first: `url`/`key`/`model` under `provider.reviewer`, with each unset field falling back to the serving `provider` value. An unset `provider.reviewer` group is byte-identical to serving-only behavior.

Two more fields live beside them, and both reach every reviewer role of any flow the worker serves, not just tiny's loops:

- `provider.reviewer.agent` runs the reviewer rounds on a different jailed CLI than the serving agent — claude, opencode, pi, aider (deprecated), codex, or hands. Unset keeps every reviewer round on the top-level `agent`, exactly as before. Set, implementation/test/planner rounds keep the top-level agent while the review roles (dev-review, test-review, the terminal review, triage, judge) launch this one; the staging, host-state mounts (`~/.pi`, `~/.codex`, the opencode data home, the hands scratch config), resume tracking, metrics selection, and jail egress grants all follow the resolved CLI. The reviewer agent must be servable by the wire the config stages for it — a reviewer url stages both wire families' endpoint vars, so any CLI sees a channel (its own staging refuses an incomplete one at round start); without a reviewer url the serving wire must serve the reviewer agent, refused at `wings run` submit otherwise.
- `provider.reviewer.auth` states the reviewer's credential posture explicitly instead of implying it from key presence: unset (or `keyed`) is the historical keyed-by-fallback — a configured `key` rides the wire, an unset one inherits the serving credential. `unkeyed` dials an endpoint that takes no credential: no key is exported (`key` beside it is a load error) and the metrics relay is stripped from the round too — the relay would substitute the serving entry's credential right back, the exact inheritance this posture refuses. `cli` runs the reviewer on the agent CLI's own host config and login state (the mounted `~/.claude`, `~/.codex`, `~/.pi`, opencode auth) — wings stages no endpoint, key, or model at all (url/key/model beside it are load errors), and the jail grants the agent's own public API host. `cli` is not servable by `agent: hands` (hands reads its provider only from the staged config) and is rejected at load beside it. Known limit: the jail grants the agent's serving-channel public API host (`api.anthropic.com` for claude, `api.openai.com` for the openai-wire agents) plus the recorded per-CLI ambient login hosts on `cli` rounds — codex's ChatGPT-account backend `chatgpt.com` and pi's anthropic provider `api.anthropic.com` — so an ambient login that dials any other provider endpoint (opencode's and aider's own configured providers, or a pi config pointing elsewhere) still has no grant and the round dies on the jail's DNS (backlog/bugs/reviewer-cli-posture-ambient-login-hosts-ungranted.md); keyed and unkeyed rounds stage their own URL and are unaffected.

### Terminal review: tiny.final_review

The terminal review (the last sub-task's review loop, session role `final-reviewer`) is gated by `tiny.final_review` (`*bool`, default true): unset or `true` routes it through `provider.reviewer` → `provider` (serving); explicit `false` uses the serving `provider` values directly, with no reviewer override — the agent and auth posture included, so a gated terminal review runs the serving agent on the serving wire exactly as a pre-reviewer-config run did.

Each group is a minimal struct of three optional fields: `url`, `key`, `model` — `provider.reviewer` alone carries two more, the `agent`/`auth` posture pair described above. Any subset is legal (model without url is the same-endpoint-different-brain split; a window alone resizes just that role's budget arithmetic). There is no per-role `context_tokens` or `disable_thinking` anymore — those live on the serving `provider` section only. "Serving value" means what the round stages today — for url/key/model the serving endpoint's. An all-unset set of groups stages every tiny round byte-identically to the single-provider behavior — unset means unchanged, with no field introducing a default. Negative `context_tokens` fails the config load; nothing else is constrained.

### Provider switch delay: tiny.provider_switch_delay

Self-hosted models can take seconds to load a new model into a serving slot, and a tiny run that flows between role rounds (planner → dev → review → final-reviewer, any direction) may land each round on a different host:port. `tiny.provider_switch_delay` (`*time.Duration`, e.g. `"5s"`, `"30s"`) stalls such a switch before the round spawns — the sleep burns the round's activity budget — then pre-heats the new model with a single-character generation probe, polling until HTTP 2xx is observed. Up to 3 attempts; each attempt waits unboundedly for a response (no ProbeTimeout cap) so a cold model's first generation can complete instead of dying to a short deadline. If none of the 3 attempts returns 2xx, the round parks fail-closed naming the host:port and the last probe detail.

The comparison is on resolved provider host:port (includes port, path ignored) after all per-role overrides resolve (tiny.planner → tiny.dev → dev → provider.reviewer → serving), so a round whose target host:port matches the previous round's skips both delay and pre-heat. The first tiny round of a worker process establishes the baseline without delay. The last-served host:port lives in worker-process memory only and resets on worker restart. Non-tiny runs are untouched — no `provider.switch_delay`, no chaining.

`tiny.provider_switch_delay` is exported as `WINGS_TINY_PROVIDER_SWITCH_DELAY` at worker start (unset = disabled) and scrubbed from the daemon spawn like every other provider-derived value, so a stale shell export cannot arm a config that says nothing.

The values travel the env-only channel — `WINGS_DEV_BASE_URL` / `WINGS_DEV_API_KEY` / `WINGS_DEV_MODEL` / `WINGS_DEV_CONTEXT_TOKENS` / `WINGS_DEV_THINKING`, `WINGS_REVIEWER_CONTEXT_TOKENS`, and the `WINGS_FINAL_REVIEWER_*` five — exported only when set (the absence is load-bearing), unset symmetrically, and scrubbed from the daemon spawn like every other provider-derived value. The jailed-round builder applies the resolved override onto the round env before any staging reads it (both wire families' endpoint/key/model vars plus `CLAUDE_CODE_MAX_CONTEXT_TOKENS`, the var pi's staged `ContextWindow`, aider's staged metadata, opencode's `limit.context`, and claude itself read), so a role's window changes only that role's clamp arithmetic. An endpoint or key override removes the relay vars (the tiny tool relay and the metrics relay stage only the primary's upstream — a model-only or window-only override keeps them). The dev group keys on the implementing agent's rounds of any flow the worker serves (they share the one builder); tiny is the deployment shape it is documented for.

```yaml
dev:
  model: qwen2.5-coder:7b
final_reviewer:
  model: qwen3:32b
  context_tokens: 131072
  disable_thinking: true
```

With this snippet the plan/parse/step/fix rounds request `qwen2.5-coder:7b` from the serving endpoint and keep the serving window; every sub-task review stages the reviewer chain unchanged (here: the serving values); the last sub-task's review loop requests `qwen3:32b` non-thinking with a 131072-token window, from the serving endpoint (no `final_reviewer.url`, so the reviewer/serving endpoint stands). Size role windows by the same pi clamp rule as the serving `context_tokens` — `contextWindow − prompt − 4096`, floored at 1 — with the terminal review's cumulative diff in mind.

## The input diet (`internal/shrink`)

Tiny prompts pass through a pure three-pass composition — collapse structural noise, minify prose (backtick-split code spans, path/flag protection), trim extracts (keep-whitelist veto) — accepted only if the o200k_base token count strictly decreases **and** every reply-contract line survives (the `contractRe` markers: "reply with", "raw json", "no prose", and kin); anything else ships byte-identical. `shrink.Task` is deterministic (same input always re-shrinks to itself), which keeps prompts byte-stable across a chain's rounds. The gate (`tinyInputGate`, `cmd/wings/pipeline.go`) is estimate-first: a raw `shrink.Estimate` over the `tiny.max_input_tokens` ceiling refuses before any work — o200k `bytePairMerge` is O(n²) on one unbroken word (measured 4m01s on 512KB; the estimate-first guard bounds the worst admitted case to hundreds of milliseconds). It fires on both the run path and the continue path. The tiktoken BPE (`o200k_base.tiktoken`) is go:embedded and hash-checked against OpenAI's `expected_hash`, so no runtime download ever happens.

## The tool-call relay (`internal/toolrelay`)

Small coder models often emit tool calls as text — fenced JSON in the message content — which pi only executes in its native `tool_calls` form, so tiny rounds would otherwise complete with zero file changes. When `tiny.enabled`, `tiny.parser.model` and the provider's serving `url` are all set, the worker boots a loopback reverse proxy (stdlib only) that buffers each `POST …/chat/completions`, reassembles the answer across SSE delta fragments, and — when it is exactly one JSON object naming a tool from the request's own `tools` list — asks the parser model (ollama structured output, `format` = the tool's own parameters schema, 60s bound) to normalize the arguments into a synthetic single-delta `tool_calls` stream. Everything else — prose, multi-block, unknown tool, parser failure, any non-200 — replays the upstream bytes verbatim (fail-open, no new workflow failure path), and every inspected response gets one structured worker-log line (lifted/passthrough + reason, tool name only). The relay's URL is staged into pi rounds via the env-only `WINGS_TOOL_RELAY_URL` (symmetric unset + daemon-spawn scrub). The schema conformance holds on ollama and other format-honoring parser upstreams; an upstream that silently ignores `format` leaves arguments checked only as a JSON object.

### Relay rate cap (`max_requests_per_minute`)

A positive value paces the deployment's provider traffic through the same relay: pi rounds' chat-completions requests — agent and reviewer alike — forward only up to this many per sliding one-minute window, a request beyond the cap waiting inside the relay until the window frees. The point is a provider whose API tier rate-limits by request count: staying under the cap avoids the 429 quota-heartbeat crawl instead of absorbing it. Enforcement rides the relay's staging, so it covers exactly the rounds the relay serves (a `provider.reviewer` override bypasses it); Load rejects the key with any other agent or without a provider url, where it would be silently inert. Zero (unset) means unthrottled.

## Operating a tiny deployment

The self-hosted readiness checklist:

- **Size `context_tokens` / `max_output_tokens` honestly** on the serving `provider` section — pi clamps its request to `contextWindow − prompt − 4096` (floored at 1), so a window that does not cover the bootstrap prompt plus reserve silently degrades rounds to 1-token replies that park much later as a parse error that looks like a model failure. The staged numbers are checkable before submitting — size for prompt + bootstrap + reserve + output budget.
- **Pi's request timeouts are staged, not ambient**: pi reads no timeout env var, so wings upserts both keys into the host's `~/.pi/agent/settings.json` (`retry.provider.timeoutMs` — the openai SDK's time-to-headers abort — and top-level `httpIdleTimeoutMs`, which feeds undici's dispatcher `headersTimeout`/`bodyTimeout`). At slow-model pace a legitimate long turn must survive both ceilings; a short ambient setting otherwise folds real rounds first.
- **Keys in the environment, never as disk literals** in config.yaml — a literal key lands in the file and every copy of it.
- **One decision model beside the chat model**: tev1-class decision models reject the OpenAI-compat chat paths and score `output_tokens: 0`, so they can never be the tiny parser/serving model — `verdict_repair` points at them separately (Ollama serving tev1: `http://localhost:11434/v1`, model `tev1:latest`), on a separate server from the chat model so ollama never weight-swaps mid-round. See [MID.md](MID.md) for the repair contract.

## Prompt surface

Tiny owns five embedded templates — `tiny_plan` (the TINY-PLAN.md plan), `tiny_step` (implement a sub-task), `tiny_fix` (fix round), `tiny_parse` (transcribe the plan to the raw JSON array), `tiny_parse_reask` (the single re-ask) — all written telegraphic per the tiny diet, with wording pins in `internal/template` and `internal/workflows` tests. Project overrides follow the general `prompt` rules (see the README row): a `tiny_parse` replacement must keep instructing the parse round to emit the raw `TinySubtask` JSON array, while a `tiny_plan` replacement must keep instructing the planner round to write the plan to TINY-PLAN.md at the worktree root — that file is the plan's only delivery and the workflow reads it from disk, the round's prose being narration (unvalidated — check it by hand; a replacement that drops the TINY-PLAN.md delivery parks every run).

## History

| Date | Round | Outcome |
| --- | --- | --- |
| 2026-10-01 | Tiny flow | The micro-stepped atomic loop: prose plan → parse → per-subtask implement↔review, config-gated reroute, `temperature` knob |
| 2026-10-02 | Tool-call relay (#16) | `internal/toolrelay` + `tiny:` section reshape + `WINGS_TOOL_RELAY_URL` staging |
| 2026-10-09 | Parse repair | Deterministic trailing-comma repair before the single AI re-ask; bug-policy prompt rework |
| 2026-10-10 | Tiny diet (#27) | Telegraphic templates, `internal/shrink` o200k gate, embedded tiktoken, `max_input_tokens` estimate-first gate on run + continue |
| 2026-10-13 | Verdict repair (#30) | Marker-less review verdicts route through the `/v1/systemone` decision wire; `verdict_repair` required under tiny (shared with mid — see [MID.md](MID.md)) |
| 2026-10-15 | Relay rate cap + pi timeouts (#32) | `max_requests_per_minute` sliding-window pacing in the relay; pi retry/idle timeout staging |
| 2026-10-15 | Tiny prompt trim | Shrink diet applied to each round's final stdin prompt, not only the submit-time input (branch pending merge) |
| 2026-10-16 | Per-role provider overrides | `dev` / `provider.reviewer` / `tiny.planner` / `tiny.final_review` — per-round model/url/key staging with the provider.reviewer → serving chain; tiny.final_review gates the terminal review (branch pending merge) |
| 2026-11-04 | Tiny scope narrowing (#51) | Sub-task target-files contract — the parse rejects target-less subtasks, and the cumulative write-scope gate at acceptance parks a diff that leaves the declared scope instead of stripping |
| 2026-11-11 | Parse salvage (#58) | One parser-AI transcription pass on a deliver-contract-killed parse round (`ParseSalvaged` memo stamp) plus the bracket-closure repair (`ParseQueueRepaired`); parse ownership stays parse-only — no generalized auto-parse |
| 2026-12-22 | Plan artifact contract | The planner's delivery becomes PLAN.md at the worktree root — one re-ask for a missing file, then park; plan-review re-plan laps resolve through the same artifact face |
| 2026-12-29 | Plan artifact rename | The artifact path moves from PLAN.md to TINY-PLAN.md — a target repo tracking its own PLAN.md at the root no longer has that file read as (or overwritten by) the planner's delivery; the tiny_plan override contract now names TINY-PLAN.md |
| 2026-12-29 | Provider switch delay | `tiny.provider_switch_delay` — tiny-only per-role host:port switch delay with model pre-heat: sleep before spawn (burns activity budget), single-char gen probe polling to HTTP 2xx (3 attempts, unbounded wait per attempt), fail-closed if never ready; `WINGS_TINY_PROVIDER_SWITCH_DELAY` exported at worker start, scrubbed from daemon spawn |
