# Spec 007: MCP server and custom CLI support in jailed rounds

Status: design session open — Q1–Q6 below are undecided. Companion tasks: labyrinth #2 `per-project-ai-jail-customization` (the `ai_jail:` section surface this design reuses), labyrinth #254 `relay-dependencies` (nests `ai_jail.package_relay` under task #2's surface).

This doc is the design record for how Wings could let a jailed agent reach an MCP server (e.g. Playwright's `@playwright/mcp`, stdio or HTTP/SSE) and how a custom CLI could be admitted to the jail. No code is touched in this session.

## Problem statement

Today Wings's jail egress and mounting machinery already has the primitives MCP needs:

- `jailEgressHosts` (`internal/activities/jailed.go:1274`) classifies a URL into `--allow-host` (public), `--allow-private-host` (LAN/CGNAT), or `--forward-port` (loopback `localhost`/`127.0.0.1`). An MCP server at a loopback or private host already yields a usable grant.
- Task #2's `ai_jail:` surface (once implemented) adds `forward_ports`, `mounts`, `allow_hosts`, `allow_private_hosts`, `deny_paths` as a per-project increment applied by every jail composer.
- `codexMCPPorts` (`jailed.go:440`) already derives loopback MCP ports from codex's own `[mcp_servers.*] config.toml` and forwards them — but only for codex, and only from codex's native config file.

What does not exist:

- An agent-agnostic MCP server declaration surface (anything outside codex's `config.toml`).
- Generic worker-start port derivation that any jailed round can consume (the codex derivation is codex-scoped and exported as `WINGS_CODEX_MCP_PORTS`).
- Mounting of an MCP runtime (e.g. `node` + the `@playwright/mcp` npm tree) into the jail — without it, execve fails inside the sandbox (this is exactly the pi `env: 'node': No such file or directory` failure mode).
- Per-agent MCP staging (codex reads its mounted `config.toml` natively; other agents need wings to stage MCP config in their native form).
- A custom CLI path — `jailedAgentCLI` (`jailed.go:64`) is a closed switch over `claude`, `opencode`, `pi`, `codex`, `hands`, `aider` (deprecated). `amp` is removed (hard error). There is no arbitrary-command option.

## Design scope (YAGNI lens)

In scope:

- A typed MCP server declaration surface (agent-agnostic), read once at worker start, producing jail grants (ports, mounts, egress hosts) that reuse task #2's primitives.
- Generic loopback/private-host port derivation reused from `jailEgressHosts` (no second egress mechanism).
- Runtime mount of an MCP toolchain via task #2's `mounts` surface (rw-map), no new mount logic.
- Clear statement that MCP server ≠ agent CLI: Playwright MCP is a tool server the *agent* talks to; it is not a replacement for the jailed agent CLI.

Out of scope (decline, do not build):

- Arbitrary operator-supplied command as the jailed agent (`agent: custom` + `agent.command`) — an arbitrary CLI may not honor Wings's pre-approved headless flags (`--dangerously-skip-permissions`, etc.), breaking the jail's permission model. A new agent CLI is its own task per CLI.
- Per-agent native MCP staging for every agent — that's agent-specific surface that should be added one agent at a time as separate tasks.
- ai-jail's own repository-policy machinery (`--init`) — Wings keeps `--no-save-config` and composes grants on argv (task #2 decision).

## Before / after file map

| File | Before | After |
|------|--------|-------|
| `internal/config/config.go` | No MCP surface. `ai_jail:` section does not exist (task #2). | Add typed, validated `mcp:` section (servers, url/command, stdio vs http). Reuses task #2's `ai_jail` model as the grant sink. |
| `internal/activities/jailed.go` | `codexMCPPorts` derives codex-only ports; `jailEgressHosts` classifies URLs. | Generalize port derivation so any `mcp.servers[*]` loopback URL yields `--forward-port`; `jailEgressHosts` already handles the classification — reuse, don't duplicate. |
| `internal/activities/handsserve.go` | `handsServeGrants` unions provider egress + active env + hands state + ai-memory + folders. | MCP grants join the same union (deduped, covered by the grant key) — same pattern as folders. |
| `internal/activities/jailed.go` (`runJailedRoundFolders`) | Appends `--allow-host`/`--allow-private-host`/`--forward-port` per derived egress, then mounts, then `--` + agent argv. | MCP grants flow through the same derivation — no new argv block; MCP servers are just egress hosts/ports/mounts. |
| `cmd/wings/help.go` + `USAGE.md` + `config-example.yaml` | Document `agent` options, `ai_jail` (planned, task #2). | Document `mcp:` section, Playwright example, MCP ≠ agent CLI. |
| Task #2 (labyrinth) | Defines `ai_jail:` egress/mount/deny surface. | Clarify that `ai_jail:` is the *generic grant sink* MCP ports/mounts flow into; no semantic change, just documentation of the layering. |

## Trio lens justification

- Stability: no new egress mechanism — MCP grants reuse `jailEgressHosts` (loopback→`--forward-port`, private→`--allow-private-host`, public→`--allow-host`) and task #2's `mounts`. One declaration surface (`mcp:`), one grant path.
- Quality: ports/mounts validated at worker start; a malformed MCP URL fails worker start (fail closed), not a silent mid-round degradation. Credentials never enter argv/logs/history (MCP servers typically carry no secret; if they do, the operator passes it via existing secret channels, not the `mcp:` section).
- Experience: forensics read one config key (`mcp.servers.<name>`) and one grant to know why an MCP call failed; no per-agent branching in the shared mechanism.

## Open gaps (Q&A)

### Q1: MCP declaration surface — where do MCP servers get declared?

The config needs a place to name MCP servers so Wings can derive their ports/mounts/hosts as jail grants.

Options:

- A: New top-level `mcp:` config section — `mcp.servers.<name>.url` (HTTP/SSE) or `.command` (stdio), typed and validated, read once at worker start. Reuses `jailEgressHosts` for classification and task #2's `forward_ports`/`mounts`/`allow_*` as the grant sink.
- B: Extend task #2's `ai_jail:` section with an `mcp_servers` sub-surface — but `ai_jail` is egress/fs only (hosts, ports, mounts, denies); MCP also carries stdio-vs-http semantics and a runtime identity, which overloads an egress-only model.
- C: Per-agent native only — codex already declares MCP in its mounted `config.toml`; Wings does nothing new for other agents. Status quo plus nothing.

Recommendation: A — a dedicated `mcp:` section keeps MCP as its own concern, reuses the existing port/egress/mount pipeline without overloading `ai_jail`, and is one place to declare any MCP server regardless of agent. Trio: stability (one surface, no duplicated logic), quality (typed, validated at start), experience (single declaration point).

- Answer:

### Q2: Which jailed agents get MCP support?

MCP support could be universal or incremental.

Options:

- A: codex only — status quo; codex reads its own mounted `config.toml`, Wings forwards its ports. No change for any other agent.
- B: All jailed agents universally — generic port forwarding + runtime mount + per-agent native MCP staging for claude, opencode, pi, hands, codex. Large, agent-specific surface; speculative.
- C: Generic mechanism first, codex already works — add worker-start port derivation + generic `--forward-port`/`--rw-map` grants so *any* jailed round whose agent knows how to reach a loopback MCP server can reach it; per-agent native staging (e.g. claude's MCP config file) added later as separate per-agent tasks.

Recommendation: C — don't boil the ocean. codex already works via its own config. The shared piece (ports, mounts, egress) is agent-agnostic and benefits every agent that can natively speak MCP; per-agent staging follows one agent at a time. Trio: stability (no per-agent surface added speculatively), quality (ports work for all agents equally), experience (bounded, incremental).

- Answer:

### Q3: Mounting the MCP runtime (e.g. node for Playwright) into jail

`@playwright/mcp` needs `node` + the npm package tree inside the sandbox; without it the jailed process dies with `env: 'node': No such file or directory` (the pi failure mode, `jailed.go:343`).

Options:

- A: Operator mounts the runtime via task #2's `ai_jail.mounts` (rw-map of the node/npx tree into the jail). Reuses existing increment machinery, zero new Wings logic.
- B: Wings auto-resolves and mounts the MCP runtime (LookPath node, EvalSymlinks, walk up to a managed root) — mirrors `piJailMounts` / `aiderJailMounts` resolution logic, agent/toolchain-specific.
- C: Not Wings's job — the agent brings its own runtime; the jail's blank-slated PATH means it won't be found unless mounted, so this fails in practice without (A) or (B).

Recommendation: A — reuse task #2's `mounts` surface. The operator knows what runtime their MCP server needs; Wings already mounts runtimes (pi's node tree, aider's venv). Zero new resolution logic. Trio: stability (reuses #2), quality (typed, source+dest identical), experience (operator controls, no magic).

- Answer:

### Q4: Custom CLI — is there an "arbitrary command as the jailed agent" path?

Playwright MCP is a tool *server*, not an agent. But the broader question: can Wings run an arbitrary operator-supplied CLI inside the jail?

Options:

- A: Not supported — `jailedAgentCLI` stays a closed switch. Adding a new agent CLI is its own task per CLI (flags, output mode, resume, mounts). MCP server ≠ agent CLI, clearly separated.
- B: `agent: custom` + `agent.command` — Wings runs the operator's command inside the jail, pre-approving via headless flags. Breaks the trust model: an arbitrary CLI need not honor `--dangerously-skip-permissions`, so the jail's permission boundary is not actually enforced.
- C: Support only CLI's that have been probed and added as cases (the current model, extended case-by-case).

Recommendation: A — keep MCP and agent-CLI concerns separate. MCP is a server the agent dials; the agent stays one of the closed set. An arbitrary-command surface is a trust-boundary decision that belongs to its own task, not this one. Trio: stability (no arbitrary-command surface to maintain), quality (jail permission model intact), experience (clear mental model: MCP server vs agent CLI).

- Answer:

### Q5: How does this design layer onto task #2 (`ai_jail`) and task #254 (`relay-dependencies`)?

Task #2's `ai_jail:` is the generic per-project jail increment (egress hosts/ports/mounts/denies). Task #254 wants `ai_jail.package_relay` nested under it. MCP grants (ports, mounts, hosts) would flow into the same `ai_jail:` sink.

Options:

- A: `mcp:` section declares MCP servers; Wings translates them into `ai_jail:`-style grants (forward_ports, mounts, allow_private_hosts/allow_hosts) applied by the existing jail composers. `ai_jail:` stays the single grant sink; `package_relay` (#254) and MCP both nest under it as separate sub-surfaces.
- B: `mcp:` section writes grants directly to the jail argv, bypassing `ai_jail:` — a second grant mechanism, duplicating `jailEgressHosts` and `FolderMounts`.
- C: `mcp:` section folds into `ai_jail:` entirely (no separate `mcp:` section); operators write MCP servers as `forward_ports`/`mounts`/`allow_hosts` entries manually.

Recommendation: A — `mcp:` is the MCP-specific declaration; `ai_jail:` is the single grant sink both #254's relay and MCP compose into. No second mechanism, no duplicated egress logic. Trio: stability (one sink), quality (typed declaration + typed grant), experience (operators declare MCP servers in `mcp:`, not raw port/mount numbers).

- Answer:

### Q6: Task #2 rename — does the broader MCP/relay layering justify a new task name?

Task #2 is currently titled "Per-project ai-jail customization (aijail.yaml + ai_jail config section)". Since it is becoming the umbrella grant sink that #254 (package relay) and this design (MCP) both nest under, its name/scope statement may deserve updating.

Options:

- A: Keep the name as-is; add a note that `ai_jail:` is the generic jail-increment surface reused by package relay and MCP.
- B: Rename to "Per-project ai-jail customization surface (ai_jail: umbrella section)" to reflect that it hosts nested sub-surfaces (`package_relay` for #254, MCP grants here).
- C: Split — keep #2 for the file/section basics, file a separate umbrella task for the layering.

Recommendation: B — the rename is cheap, accurate, and prevents future tasks from inventing competing jail surfaces. #2 stays the single source; #254 and MCP both reference it. Trio: stability (one named surface, no duplication), quality (name matches scope), experience (maintainers find the jail surface in one place).

- Answer:

## Decision record (to be filled as gaps are decided)

*None yet — all of Q1–Q6 are open.*

## Execution handoff (to be filled once Q1–Q6 are answered)

Once every gap above is answered, this doc becomes the implementation plan:

1. `internal/config/config.go` — add typed, validated `mcp:` section; validation at `Config.validate`.
2. `internal/activities/jailed.go` — generalize MCP port/egress derivation (reuse `jailEgressHosts`); no new argv block.
3. `internal/activities/handsserve.go` — MCP grants join `handsServeGrants` union (deduped, grant-key covered).
4. `cmd/wings/help.go` + `USAGE.md` + `config-example.yaml` — document `mcp:` section + Playwright example + MCP ≠ agent CLI.
5. Task #2 — update description to note `ai_jail:` is the grant sink for package relay (#254) and MCP; apply Q6 rename decision.
6. `go build -o /dev/null ./...` then `go test ./internal/config/... ./internal/activities/...` then `go test ./...`.

## Overlap with other TBD tasks (implemented/merged/indexed excluded)

Only TBD tasks are in scope per the overlap constraint; `#272 fix-preflight-chain-semantics` is `implemented` and excluded.

- **labyrinth #2 `per-project-ai-jail-customization-aijailyaml-ai-jail-config-sect` (filed/TBD):** the `ai_jail:` section this design reuses as the grant sink. MCP mounts, forward_ports, allow_hosts, allow_private_hosts, and deny_paths all flow into #2's surface via `mcp:` declarations. Not yet implemented — task #2 must land (or be implemented alongside) before MCP grants have a sink.
- **labyrinth #254 `relay-dependencies` (filed/TBD):** wants `ai_jail.package_relay` nested under task #2's `ai_jail:` model. *Depends on* task #2 — same dependency as MCP. Layers on top, does not compete with MCP (different sub-surface: proxy env vars vs egress hosts/ports/mounts). Scope note: #254's Q3 stages the relay for dev+test-dev rounds only (reviewer/hands no grants), while #2's Q5 stamp makes the `ai_jail:` increment uniform across every round including reviewer and hands. Different surfaces sharing one umbrella — can coexist, but a future implementer should not assume uniform relay coverage just because `ai_jail:` grants are uniform.
- **labyrinth #1 `add-port-aware-egress-grants-for-ai-jail-39` (filed/TBD, NOT execution-ready — Q1/Q2 open):** HARD DEPENDENCY for MCP. `jailEgressHosts` currently drops explicit URL ports from host grants (`--allow-host`/`--allow-private-host` are host-only). MCP servers on non-default TCP ports need port-qualified grants (`--allow-host HOST:PORT`) or they fail to dial. #1 targets ai-jail 3.9.0 and must resolve its port-preservation fix before MCP port grants work correctly on non-default ports. Loopback `--forward-port` behavior (used by localhost/127.0.0.1 MCP servers) is separate and already preserved — localhost MCP servers work today without #1; non-localhost MCP servers on custom ports need #1.
- **labyrinth #6 `bug-fix-11-round-11-session-record-clobber-ai-jail-worktree-map` (undefined/TBD):** contains bug 1 "ai-jail worktree map missing project files" — resolved as external to wings ("No wings code changes"; fix is in the foreign ai-jail repo). No overlap with wings MCP work.
- **labyrinth #249 `add-copilot-agent-option` (filed/TBD):** adds copilot as a new agent case in `jailedAgentCLI`. Minor overlap with Q4's "custom CLI" discussion only in the narrow sense that any new agent touches the same switch — but copilot is a specific probed CLI, not an arbitrary command. No conflict.
- **labyrinth #250 `enable-opencode-free-auth` / #287 `investigate-opencode-errors` (filed/TBD):** opencode-specific, no overlap with MCP or custom CLI.

**Implementation ordering implication:** #2 and #1 are prerequisites for MCP. #1 is not execution-ready (Q1/Q2 open, awaiting verified ai-jail 3.9.0 contract). MCP can be designed now but its port-granting half is blocked on #1's resolution for non-localhost MCP servers; localhost MCP servers (loopback `--forward-port`) are unaffected and can proceed immediately.
