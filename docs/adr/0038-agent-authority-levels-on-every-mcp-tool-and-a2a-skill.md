---
id: 0038-agent-authority-levels-on-every-mcp-tool-and-a2a-skill
slug: /adr/0038-agent-authority-levels-on-every-mcp-tool-and-a2a-skill
title: "38. Agent authority levels on every MCP tool and A2A skill (AS-1)"
sidebar_label: "38. Agent authority levels (AS-1)"
sidebar_position: 38
description: "ADR 0038: applies the fleet Agentic Standard v2 rule AS-1. Both A2A skills, network_demand_status and advertised_availability, carry the Agent Card tag authority:L1 (they read stored state and compute nothing). No skill or tool is added, removed, widened or narrowed; the MCP tools are left unchanged in this record."
---

# 38. Agent authority levels on every MCP tool and A2A skill (AS-1)

## Status

**Accepted** (2026-12-06). Applies the fleet Agentic Standard v2 rule AS-1 (warehouse-docs
`docs/architecture/agentic-standard.md` and `agentic-coordination.md`; the fleet rule
`.claude/rules/fleet/agent-authority.md`) to the read-only A2A agent of
[ADR 0030](./0030-a2a-inbound-adapter.md). The agent surface does not change: no skill is added,
removed, widened or narrowed; only a declaration is added.

## Context

The fleet capability graph (warehouse-docs `docs/architecture/agent-capability-graph.json`) lists
every agent route with the authority level it declares. Both A2A skills of this context were listed
as `unclassified` (`authority: null`): `network_demand_status` and `advertised_availability`. AS-1
asks every agent-facing route to declare exactly one level:

- **L1** inform: reads facts and changes nothing.
- **L2** recommend: a read-only recommendation or proposal (`readOnlyHint` true, raises no event).
- **L3** act on approval: changes state behind an idempotency key; the caller holds the human
  confirmation.
- **L4** act within an envelope: no ADR of this context grants it.

## Decision

Every skill on the Agent Card carries exactly one tag `authority:L<n>`, declared in
`internal/adapters/inbound/a2a/authority.go` and set where the card is built (`server.go`).

| Surface | Route | Level | Why |
| --- | --- | --- | --- |
| A2A | `network_demand_status` | L1 | reads network orders through `ports.NetworkOrderRepo.FindByRef` / `ListAll`, the same reads as `GET /network-orders` and the MCP `get_network_order` / `list_network_orders` tools; tagged `read`; the `acknowledgementOverdue` flag is a fact derived from the stored deadline and the clock, not a proposal |
| A2A | `advertised_availability` | L1 | reads the persisted `CapabilityOffer` snapshot (`ports.CapabilityOfferRepo.ListAll`), optionally narrowed by `sku` / `siteId`; the advertised quantity was computed and stored by `cmd/netfulfil`, the skill computes nothing; tagged `read` |

There is no L2 and no L3 skill. No skill computes a fresh recommendation, so none is L2. The one
write the context exposes, shipment confirmation, stays REST only (ADR 0014, ADR 0030), so none is
L3. Because only L1 is in use, `authority.go` declares only `authorityL1Tag`; a new level constant
arrives with the first skill that needs it (the `unused` and `unparam` linters refuse dead ones).

The four MCP tools (`get_network_order`, `list_network_orders`, `list_capability_offers`,
`get_acknowledgement_report`) are all `readOnlyHint: true` reads and are not touched by this
record: no `com.warehouse/authority` `_meta` is added and the tool registry golden is unchanged.

The level is a declaration for callers, reviewers and the catalogue, not access control: the
surface stays unauthenticated, as REST is.

## Consequences

- `TestEveryAgentToolDeclaresAuthority` (`internal/adapters/inbound/a2a/authority_test.go`) builds
  the real Agent Card and fails when a skill declares no level, more than one, an unknown level,
  a level other than the pinned one, a `write` skill at anything but L3, or a read skill at L3/L4.
  `TestSkillAuthoritySensorFailsOnBadSkills` proves the sensor can fail.
- A future write skill must be L3 and needs its own ADR amending ADR 0030 (whose charter is
  read-only); L4 needs an ADR that grants it.
- The fleet catalogue picks the levels up from the served Agent Card on its next refresh; the
  release bundle under `system/` is regenerated at the next release, not edited here.
