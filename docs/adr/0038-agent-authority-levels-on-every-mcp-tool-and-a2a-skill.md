---
id: 0038-agent-authority-levels-on-every-mcp-tool-and-a2a-skill
slug: /adr/0038-agent-authority-levels-on-every-mcp-tool-and-a2a-skill
title: "38. Agent authority levels on every MCP tool and A2A skill (AS-1)"
sidebar_label: "38. Agent authority levels (AS-1)"
sidebar_position: 38
description: "ADR 0038: applies the fleet Agentic Standard v2 rule AS-1. All four MCP tools carry tools/list _meta {com.warehouse/authority: L1} and both A2A skills carry the Agent Card tag authority:L1; every route reads stored state and computes nothing. No tool or skill is added, removed, widened or narrowed; only a declaration is added."
---

# 38. Agent authority levels on every MCP tool and A2A skill (AS-1)

## Status

**Accepted** (2026-12-06). Applies the fleet Agentic Standard v2 rule AS-1 (warehouse-docs
`docs/architecture/agentic-standard.md` and `agentic-coordination.md`; the fleet rule
`.claude/rules/fleet/agent-authority.md`) to the read-only MCP server of
[ADR 0002](./0002-mcp-and-analytics-data-product.md) and the read-only A2A agent of
[ADR 0030](./0030-a2a-inbound-adapter.md). Neither surface changes: no tool or skill is added,
removed, widened or narrowed; only a declaration is added.

## Context

The fleet capability graph (warehouse-docs `docs/architecture/agent-capability-graph.json`) lists
every agent route with the authority level it declares. Both A2A skills of this context were listed
as `unclassified` (`authority: null`): `network_demand_status` and `advertised_availability`. The
four MCP tools declared no level in code either (they were absent from the graph rather than
classified). AS-1 asks every agent-facing route to declare exactly one level:

- **L1** inform: reads facts and changes nothing.
- **L2** recommend: a read-only recommendation or proposal (`readOnlyHint` true, raises no event).
- **L3** act on approval: changes state behind an idempotency key; the caller holds the human
  confirmation.
- **L4** act within an envelope: no ADR of this context grants it.

## Decision

Every MCP tool carries `_meta` `{"com.warehouse/authority": "L<n>"}` on `tools/list`
(`internal/adapters/inbound/mcp/authority.go`, set on every `mcp.Tool` including the two
conditional ones), and every skill on the Agent Card carries exactly one tag `authority:L<n>`
(`internal/adapters/inbound/a2a/authority.go`, set where the card is built in `server.go`).

| Surface | Route | Level | Why |
| --- | --- | --- | --- |
| MCP | `get_network_order` | L1 | `ports.NetworkOrderRepo.FindByRef`, the same read as `GET /network-orders/{networkRef}`; `readOnlyHint` true |
| MCP | `list_network_orders` | L1 | `ports.NetworkOrderRepo.ListAll` with an optional state filter, the same read as `GET /network-orders`; `readOnlyHint` true |
| MCP | `list_capability_offers` | L1 | registered when the offer repository is wired (always in `cmd/mcp`); reads the persisted `CapabilityOffer` snapshot, computes nothing; `readOnlyHint` true |
| MCP | `get_acknowledgement_report` | L1 | registered only when `REPORTS_BASE_URL` is set; proxies `GET /reports/acknowledgement` of `netfulfil-reports`, a read of the analytics projection; `readOnlyHint` true |
| A2A | `network_demand_status` | L1 | reads network orders through `ports.NetworkOrderRepo.FindByRef` / `ListAll`, the same reads as REST and the two MCP order tools; tagged `read`; the `acknowledgementOverdue` flag is a fact derived from the stored deadline and the clock, not a proposal |
| A2A | `advertised_availability` | L1 | reads the persisted `CapabilityOffer` snapshot (`ports.CapabilityOfferRepo.ListAll`), optionally narrowed by `sku` / `siteId`; the advertised quantity was computed and stored by `cmd/netfulfil`, the skill computes nothing; tagged `read` |

There is no L2 and no L3 route. No tool or skill computes a fresh recommendation, so none is L2.
The one write the context exposes, shipment confirmation, stays REST only (ADR 0002, ADR 0014,
ADR 0030), so none is L3. Every MCP tool already declared `readOnlyHint: true`; no hint changes.
Because only L1 is in use, the MCP `authority.go` declares only `authorityMetaKey`, `authorityL1`
and a no-argument `authorityL1Meta()`, and the A2A one only `authorityL1Tag`; a new level constant
arrives with the first route that needs it (the `unused` and `unparam` linters refuse dead ones).

The level is a declaration for callers, reviewers and the catalogue, not access control: both
surfaces stay unauthenticated, as REST is.

## Consequences

- `TestEveryAgentToolDeclaresAuthority`, MCP half (`internal/adapters/inbound/mcp/authority_fitness_test.go`),
  lists the tools over the real in-memory session with every optional port wired (so the two
  conditional tools are present) and fails when a tool declares no level, an unknown level, a
  level other than the pinned one, a read level while `readOnlyHint` is false, or a non-read level
  while it is true. `TestToolAuthoritySensorFailsOnBadTools` proves the sensor can fail.
- The A2A half (`internal/adapters/inbound/a2a/authority_test.go`, same test name) builds the real
  Agent Card and fails when a skill declares no level, more than one, an unknown level, a level
  other than the pinned one, a `write` skill at anything but L3, or a read skill at L3/L4.
  `TestSkillAuthoritySensorFailsOnBadSkills` proves it can fail.
- The existing `tools/list` golden (`internal/adapters/inbound/mcp/testdata/tool_registry.golden.json`,
  `TestToolRegistryGolden`, regenerated with `-update`) now pins each tool's `_meta` block, so a
  level change is a reviewed golden diff.
- A future write tool or skill must be L3 and needs its own ADR amending ADR 0002 / ADR 0030
  (whose charters are read-only); L4 needs an ADR that grants it.
- The fleet catalogue picks the levels up from the served `tools/list` and Agent Card on its next
  refresh; the release bundle under `system/` is regenerated at the next release, not edited here.
