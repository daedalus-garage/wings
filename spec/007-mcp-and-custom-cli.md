# Spec 007: MCP server and custom CLI support in jailed rounds

Status: design open — the decisions below are the proposed direction, not yet confirmed. This design reuses the `ai_jail:` config surface; the package relay nests `ai_jail.package_relay` under it.

This doc is the design record for how Wings could let a jailed agent reach an MCP server (e.g. Playwright's `@playwright/mcp`, stdio or HTTP/SSE) and how a custom CLI could be admitted to the jail. No code is touched in this session.

## Problem statement

Today Wings's jail egress and mounting machinery already has the primitives MCP needs:

- `jailEgressHosts` (`internal/activities/jailed.go:1274`) classifies a URL into `--allow-host` (public), `--allow-private-host` (LAN/CGNAT), or `--forward-port` (loopback `localhost`/`127.0.0.1`). An MCP server at a loopback or private host already yields a usable grant.
- The `ai_jail:` surface (once implemented) adds `forward_ports`, `mounts`, `allow_hosts`, `allow_private_hosts`, `deny_paths` as a per-project increment applied by every jail composer.
- `codexMCPPorts` (`jailed.go:440`) already derives loopback MCP ports from codex's own `[mcp_servers.*] config.toml` and forwards them — but only for codex, and only from codex's native config file.

What does not exist:

- An agent-agnostic MCP server declaration surface (anything outside codex's `config.toml`).
- Generic worker-start port derivation that any jailed round can consume (the codex derivation is codex-scoped and exported as `WINGS_CODEX_MCP_PORTS`).
- Mounting of an MCP runtime (e.g. `node` + the `@playwright/mcp` npm tree) into the jail — without it, execve fails inside the sandbox (this is exactly the pi `env: 'node': No such file or directory` failure mode).
- Per-agent MCP staging (codex reads its mounted `config.toml` natively; other agents need wings to stage MCP config in their native form).
- A custom CLI path — `jailedAgentCLI` (`jailed.go:64`) is a closed switch over `claude`, `opencode`, `pi`, `codex`, `hands`, `aider` (deprecated). `amp` is removed (hard error). There is no arbitrary-command option.

## Design scope (YAGNI lens)

In scope:

- A typed MCP server declaration surface (agent-agnostic), read once at worker start, producing jail grants (ports, mounts, egress hosts) that reuse the `ai_jail` primitives.
- Generic loopback/private-host port derivation reused from `jailEgressHosts` (no second egress mechanism).
- Runtime mount of an MCP toolchain via the `ai_jail.mounts` surface (rw-map), no new mount logic.
- Clear statement that MCP server ≠ agent CLI: Playwright MCP is a tool server the *agent* talks to; it is not a replacement for the jailed agent CLI.

Out of scope (decline, do not build):

- Arbitrary operator-supplied command as the jailed agent (`agent: custom` + `agent.command`) — an arbitrary CLI may not honor Wings's pre-approved headless flags (`--dangerously-skip-permissions`, etc.), breaking the jail's permission model. A new agent CLI is admitted as its own probed case, one CLI at a time.
- Per-agent native MCP staging for every agent — that's agent-specific surface that should be added one agent at a time as separate efforts.
- ai-jail's own repository-policy machinery (`--init`) — Wings keeps `--no-save-config` and composes grants on argv.

## Before / after file map

| File | Before | After |
|------|--------|-------|
| `internal/config/config.go` | No MCP surface. `ai_jail:` section does not exist yet. | Add typed, validated `mcp:` section (servers, url/command, stdio vs http). Reuses the `ai_jail` model as the grant sink. |
| `internal/activities/jailed.go` | `codexMCPPorts` derives codex-only ports; `jailEgressHosts` classifies URLs. | Generalize port derivation so any `mcp.servers[*]` loopback URL yields `--forward-port`; `jailEgressHosts` already handles the classification — reuse, don't duplicate. |
| `internal/activities/handsserve.go` | `handsServeGrants` unions provider egress + active env + hands state + ai-memory + folders. | MCP grants join the same union (deduped, covered by the grant key) — same pattern as folders. |
| `internal/activities/jailed.go` (`runJailedRoundFolders`) | Appends `--allow-host`/`--allow-private-host`/`--forward-port` per derived egress, then mounts, then `--` + agent argv. | MCP grants flow through the same derivation — no new argv block; MCP servers are just egress hosts/ports/mounts. |
| `cmd/wings/help.go` + `USAGE.md` + `config-example.yaml` | Document `agent` options, `ai_jail` (planned). | Document `mcp:` section, Playwright example, MCP ≠ agent CLI. |

## Rationale

- Stability: no new egress mechanism — MCP grants reuse `jailEgressHosts` (loopback→`--forward-port`, private→`--allow-private-host`, public→`--allow-host`) and the `ai_jail.mounts` surface. One declaration surface (`mcp:`), one grant path.
- Quality: ports/mounts validated at worker start; a malformed MCP URL fails worker start (fail closed), not a silent mid-round degradation. Credentials never enter argv/logs/history (MCP servers typically carry no secret; if they do, the operator passes it via existing secret channels, not the `mcp:` section).
- Experience: forensics read one config key (`mcp.servers.<name>`) and one grant to know why an MCP call failed; no per-agent branching in the shared mechanism.

## Decisions (proposed)

- Declaration surface: a dedicated top-level `mcp:` config section — `mcp.servers.<name>.url` (HTTP/SSE) or `.command` (stdio), typed, validated once at worker start; classification reuses `jailEgressHosts` and the grants flow into the `ai_jail` `forward_ports`/`mounts`/`allow_*` fields. Declined: extending `ai_jail:` with an `mcp_servers` sub-surface (overloads an egress-only model with stdio-vs-http semantics and runtime identity); per-agent native declarations only (leaves every non-codex agent unserved).
- Agent coverage: generic mechanism first — worker-start port derivation plus generic `--forward-port`/`--rw-map` grants any jailed round can consume; codex already works natively via its mounted `config.toml`; per-agent native staging (e.g. claude's MCP config file) follows one agent at a time. Declined: codex-only (status quo, no shared benefit); universal per-agent staging for all jailed agents (large, speculative, agent-specific surface).
- Runtime mounting: the operator mounts the MCP runtime (e.g. the node/npx tree for `@playwright/mcp`) via the `ai_jail.mounts` surface, rw-map — zero new wings resolution logic. Without it the jailed process dies with `env: 'node': No such file or directory` (the pi failure mode). Declined: wings auto-resolving and mounting the toolchain (LookPath/EvalSymlinks walk duplicating the `piJailMounts`/`aiderJailMounts` resolution logic, agent/toolchain-specific); relying on the agent's own runtime (the jail's blank-slated PATH means it is never found).
- Custom CLI: not supported — `jailedAgentCLI` stays a closed switch; a new agent CLI is admitted as its own probed case (flags, output mode, resume, mounts), one at a time. MCP server ≠ agent CLI: Playwright MCP is a tool server the agent dials, not a replacement for the jailed agent CLI. Declined: `agent: custom` + `agent.command` (an arbitrary CLI need not honor the pre-approved headless flags like `--dangerously-skip-permissions`, so the jail's permission boundary is not actually enforced).
- Layering: `mcp:` is the MCP-specific declaration surface; wings translates its servers into `ai_jail:`-style grants applied by the existing jail composers. `ai_jail:` stays the single grant sink — the package relay and MCP both nest under it as separate sub-surfaces. Declined: writing grants directly to jail argv, bypassing `ai_jail:` (a second grant mechanism duplicating `jailEgressHosts` and `FolderMounts`); folding `mcp:` into `ai_jail:` entirely (operators would hand-write raw port/mount/host entries instead of declaring servers).

1. `internal/config/config.go` — add typed, validated `mcp:` section; validation at `Config.validate`.
2. `internal/activities/jailed.go` — generalize MCP port/egress derivation (reuse `jailEgressHosts`); no new argv block.
3. `internal/activities/handsserve.go` — MCP grants join `handsServeGrants` union (deduped, grant-key covered).
4. `cmd/wings/help.go` + `USAGE.md` + `config-example.yaml` — document `mcp:` section + Playwright example + MCP ≠ agent CLI.
5. `go build -o /dev/null ./...` then `go test ./internal/config/... ./internal/activities/...` then `go test ./...`.

## Implementation dependencies

- The `ai_jail:` config surface (typed egress/forward-port/mount/deny grant sink, read at submit) must land before MCP grants have a sink; MCP grants are declarations that compose into it, never a second grant mechanism.
- `jailEgressHosts` currently drops explicit URL ports from host grants (`--allow-host`/`--allow-private-host` are host-only). MCP servers on non-default TCP ports need port-qualified grants or they fail to dial; the port-preserving fix must land first. Loopback `--forward-port` behavior is separate and already preserved — localhost MCP servers work today; non-localhost MCP servers on custom ports need the port-preserving fix.
