# Wings Server Automation

Status: draft — managed-key capacity layer designed; automation workflow design open
Date: 2026-11-16
Prev: `spec/001-bootstrap.md`

## Purpose

Server automation is the next step after the bootstrap baseline (001): users submit bugs and feature requests, approved work is dispatched to Wings, and reviewed GitHub pull requests come back. Round dispatch depends on reliable agent-API capacity, so this spec records the managed-key capacity layer first: how keys are quota-checked, ordered, and consumed near their window boundaries. The relay-managed-key system's parent design is amended in place by the decisions below; where the parent's open questions disagree with this section, this section wins.

## Managed-key quota monitoring (2026-11-16)

Subscription keys gain an active quota-check loop, relay-owned:

- Key entry fields: optional `quota_format` (agnostic enum, first member `plan-quota` — the coding-plan quota-monitor endpoint, per-key, key sent raw in `Authorization` without a Bearer prefix) and `subscription` bool (default false). Quota checks fire only when both are set; non-subscription entries never generate quota traffic.
- Each check returning a stated reset timestamp schedules exactly one pending recheck close to that refill boundary (newer reset replaces; no stated reset schedules none; never an interval ticker). A refilled entry re-enters the existing revival path as a probe-pass — liveness-gated, capacity-gated, priority-ordered.
- Quota-state record per entry: `window_type`, `used_percentage`, `reset_timestamp`, all nullable, never guessed. Passive source for format-less entries: response headers observed on traffic the relay already handles; no admin-key class is introduced.
- Check-firing posture: probe call, explicit operator action, refill-anchored recheck — no polling.
- Initial check on entry save (decided 2026-11-16): the check fires on save of an entry with `subscription` + `quota_format` set — save counts as the explicit-operator-action posture; re-submit-only-on-change form semantics keep no-op saves from re-firing.
- Quota state drives recheck scheduling, `dry_until` refresh (when a dry event carried no reset), and keys-screen display — it never gates redirect, revival ordering, or admission by itself.
- Out of scope: admin-usage consumption accounting, any telemetry normalization beyond the triple.
- Implementation follows the relay-managed-key landing; window budget accounting stays trigger-gated per the 2026-11-13 fence.

## Key urgency (2026-11-16)

- **Home:** this spec — decisions record here.
- **Boundary sources:** window boundaries for 5h/week window kinds are inferred from provider-stated reset timestamps observed at dry events and quota checks. Expiry stays permanent-dry. If a weekly reset passes and the quota does not refresh (observed via the quota check or probe), the key is considered expired.
- **Priority:** a boundary-imminent key has the highest selection priority, crossing tiers — a dying key outranks fresh keys of any tier; imminent means near either boundary (about to expire: consume the remainder; about to refill: brought back into service first). Non-imminent keys keep tier-then-LRU.
- **Caps:** runs and workers caps are dynamic for boundary-imminent keys — no fixed +1 constant; the caps flex to concentrate use near the boundary, bounded by provider enforcement (a 429 at the boundary dries the key into its known, cheap cooldown).
- **Concentration and redistribution:** urgency acts at assignment/selection. When an imminent-refill key refills, all workers use that same key first, then redistribute across the pool.

## Amendments to the parent design

- Observed-reset inference reads the reactive-truthful fence as: provider-observed statements (dry-event reset stamps, quota-check responses) are truthful boundaries; extrapolating the next boundary from them is allowed for 5h/week kinds.
- The parent design's lower-tier-as-reserve ruling yields for boundary-imminent keys (priority above).
- The parent design's revival FIFO/capacity gates bend for imminent-refill keys (concentrated use on the revived key, then redistribute); the FIFO and gates remain unchanged for ordinary revivals.
