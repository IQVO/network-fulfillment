# Network Fulfillment

harness-template: v4

Supporting bounded context: the anti-corruption layer between the fleet and
an external retail fulfillment network. **Conformist** upstream, **ACL**
downstream. Owns **NetworkOrder** and **CapabilityOffer** (both built).
Study project, not production (see README.md banner).

Read `docs/adr/0001-network-fulfillment-bounded-context.md` (companion of
`order-management` ADR 0020) AND `docs/adr/0009-retail-network-not-a-real-network-counterpart.md`
(Accepted, amends 0001: the counterpart is the fleet's own `retail-network`,
not a real retailer's SP-API) before writing network-facing code (renumbered
from 0002, which `0002-mcp-and-analytics-data-product.md` keeps).
ADR index: `docs/adr/README.md`. ddd-crew artifact pack: `docs/docs/ddd/`.

Agent authority: every MCP tool and A2A skill declares a level (`com.warehouse/authority` _meta / `authority:L<n>` skill tag; L1 read, L2 recommend, L3 write - ADR 0038).

## Current state

Built: `NetworkOrder` aggregate, ACL boundary, use cases `ReceiveNetworkDemand` /
`SweepAcknowledgementDeadlines` / `RejectOverdueOrders` / `ReconcileSubmittedOrders` (SUBMITTED
state, ADR 0001 §5) / `ConfirmNetworkOrderShipment` (`ShipmentConfirmed` consumer; REST is the
operator fallback, ADR 0014) / `DeferShipmentConfirmation` + `ConfirmPendingShipments` (a shipment
that arrives before the acknowledgement is noted on the order and confirmed once ACKNOWLEDGED, ADR
0014 D7), in-memory and Postgres repos (`DATABASE_URL` set means Postgres or REFUSE to boot, never a
silent fallback), stub gateway (the default) and the live demand-loop gateway for the retail
network's Vendor API (ADR 0026: `NETWORK_MODE=live` with `NETWORK_BASE_URL` and `NETWORK_VENDOR_ID`;
node map, submission ledger and labels in migration 0006; the supply loop of ADR 0027 is built:
`DeclareNodeProfiles` and `FeedInventory`),
poller (inbound leg), READ-ONLY REST plus the one explicit write endpoint above, CloudEvents
Kafka publishers + outbox, analytics projector, MCP adapter, `web/` remote,
Helm chart. Also built (ADR 0001 §8): the `CapabilityOffer` aggregate and
`RecomputeCapabilityOffers`, its two Kafka-fed caches (process-path-management
paths + CPT schedule, wes-work-planning path capacity) plus a synchronous
inventory-storage REST read (see the `ports.InventoryAvailability` doc
comment for why inventory is REST, not a cache), and the
`GET /capability-offers` / `list_capability_offers` read surface, always on
(`CAPABILITY_OFFER_ENABLED=false` is refused at boot). The offer is persisted,
then `FeedInventory` sends it to the network in live mode (ADR 0027).
Not built: a real package count (labels use one
package), reconciling a shipment confirmation (a FAILURE is logged at ERROR only).
Operations: `docs/docs/operations/runbook.md` (plus configuration, observability,
troubleshooting); CI jobs and gremlins thresholds: `docs/docs/development/testing.md`;
doc map: `docs/docs/overview/introduction.md`.

Core concept: **throughput-constrained advertised availability**
= `min(physicalAvailable, throughputFeasibleBefore(nextFeasibleCutoff))` (ADR 0001;
the first cutoff, in the site schedule's own time zone, that an eligible path can still
make, ADR 0031; implemented by `CapabilityOffer.Compute()`).
`.claude/rules/*.md` describe the code as it is; never write planned
concepts into them as if they exist.

## Architecture (NON-NEGOTIABLE)

Hexagonal, enforced by `arch-go` tests in `internal/architecture/`:
**domain depends on nothing; application depends on domain; adapters
depend on application/domain.**

```
cmd/netfulfil (composition root; also cmd/mcp, cmd/netfulfil-projector, cmd/netfulfil-reports)
internal/domain/{networkorder,capabilityoffer,shared}  internal/application/{contract,ports,usecases}
internal/adapters/inbound/{http,poller,kafka,mcp}
internal/adapters/outbound/{network,ordermanagement,inventoryclient,processpathcache,pathcapacitycache,postgres,memory,kafka,events,...}
```

## Hard rules

1. **The network's vocabulary stops at `adapters/outbound/retailnetwork/`**
   (ADR 0009/0026), plus migration 0006's tables. `purchaseOrderNumber`,
   `itemSequenceNumber`, `buyerProductIdentifier` (ASIN) and other
   real-retailer field names must never appear in `internal/domain` or
   anything published to the fleet; nor may `retail-network`'s (`poNumber`,
   `listingId`, `nodeId`, reason codes) leak past that package. `arch-go`
   cannot catch a vocabulary leak: that check is human.
2. **No ship-to PII reaches this context** (ADR 0009 amending 0001): only
   a `poNumber`, lines, quantities and `requiredShipBy` come in; a label
   request returns only `{labelRef, trackingNumber, carrier}`. Hence no
   auth for PII reasons; unauthenticated like every fleet context.
3. **Never recompute promise math here.** Ask `order-management`'s
   `PromisePolicy.FeasibleBy` (its ADR 0020); a second copy drifts.
4. **Correlation is a persisted mapping, never a string convention.**
   `NetworkOrder.localOrderId` is stored explicitly (OM ADR 0018).
5. **Network demand is ship-complete.** The network confirms or rejects a
   purchase order in full; partial acknowledgements are rejected. OM ADR
   0017's per-shipment-group promising must not apply.
6. **`NETWORK_MODE=live|stub`, default `stub`** (ADR 0009 removed
   `sandbox`). The kind cluster, `e2e-tests` and CI must never need a
   credential. Log the chosen mode at startup. Live takes a base URL and a vendor
   id, no credential; the chart renders exactly the env the binary reads
   (`charts/network-fulfillment/tests/test_env_parity.py`). The cluster flip is infra.
7. **A FirstOffset-replay Kafka cache needs a consumer group id unique per
   process instance** (hostname+PID+timestamp); a shared group resumes from
   an old offset and is marked ready with an empty cache.
8. **Submissions are asynchronous.** `submitAcknowledgement` /
   `submitShipmentConfirmations` return accepted-for-processing; reconcile
   via `getTransactionStatus`. A 200 is not a commitment: model
   submitted-but-unreconciled as its own state; release work only after
   the acknowledgement reconciled to `SUCCESS` (ADR 0009 D5). Implemented via
   the `SUBMITTED` status + `ReconcileSubmittedOrders` (ADR 0001 §5).
9. **REST is read-only except the explicit shipment-confirmation endpoint**
   (`POST /network-orders/{networkRef}/shipment-confirmation`, ADR 0014 —
   demand itself still arrives by polling only, ADR 0001 §5); any further
   write endpoint needs its own new ADR.

## Events: CloudEvents 1.0 is MANDATORY

Every Kafka message produced (`warehouse.network-fulfillment.events` and
`.analytics`) or consumed (our own `.analytics`, plus
`warehouse.process-path-management.events` and
`warehouse.work-planning.events` for the always-on capability caches,
`warehouse.outbound-shipping.events` in every mode and
`warehouse.inbound-receiving.events` in live mode) is a
CloudEvents 1.0 structured-mode event: no flat
envelope, no dual-write/read, no toggle. Use `github.com/cloudevents/sdk-go/v2/event`
via `internal/adapters/kafka/cloudevents/`; header `content-type:
application/cloudevents+json; charset=UTF-8`. Required: `specversion=1.0`,
`id` (UUID, stable across outbox redelivery), `source=/warehouse/network-fulfillment`,
`type=com.warehouse.wes.network-fulfillment.<entity>.<EventName>`, `subject`
(aggregate id), `time` (UTC), `datacontenttype=application/json`,
`dataschema=urn:warehouse:network-fulfillment:<events|analytics>:<EventName>:v<N>`.
Breaking change => new `.v2` type and dataschema. Consumers dispatch on the
FULL `type`, ignore unknown types, dedupe on `id`, DLQ/skip anything that
fails validation (ADR 0008: `docs/adr/0008-cloudevents-mandatory-event-envelope.md`).

## Commands (HARNESS.md describes each sensor)

```bash
make check-fast   # fmt-check + vet + arch-test: run before saying "done"
make check-all    # check + coverage (90% gate) + arch-test + bdd (features/)
make integration  # Postgres and Kafka via testcontainers, never skip-gated
make mutation     # gremlins once per ./internal/domain/*/ package (CI: mutation-fast)
make guide-lint   # these agent guides: references resolve, context budget
```

Git: GitFlow, `feature/*` off `develop`, PR into `develop`, `develop` promotes
to `main`. Do not merge your own PR; leave it open for independent review. Fleet-wide rules: `.claude/rules/fleet/*.md` (canonical in IQVO/warehouse-docs `agents/fleet/`; never hand-edit).

<!-- harness:system-assets:start (generated by tools/migrate_v4.py in warehouse-harness-template; do not hand-edit) -->
## System assets: every contract change produces a new asset

A change to a REST API, an event (channel, type, payload), an MCP tool, an A2A skill, or a call this context makes or an event it consumes is only done when the release that carries it has its folder `system/<version>/` on develop. Order: merge the change, release, deploy, then build the folder with the `system-assets-release` skill and PR it. Update `system/interactions.overlay.yaml` in the SAME PR as the integration change. The fleet `harness-health` report flags a release without its folder.
<!-- harness:system-assets:end -->

<!-- harness:scoped-rules:start (generated by tools/migrate_v3.py in warehouse-harness-template; do not hand-edit) -->
## Scoped rules and harness

Claude Code loads each rule below automatically when you touch the matching paths. OpenCode and Codex do NOT: read the rule BEFORE editing matching files.

| When touching | Read |
|---|---|
| `internal/adapters/**/kafka/**`, `internal/adapters/outbound/events/**`, `apis/asyncapi*` | `.claude/rules/integration-events.md` |
| `internal/adapters/inbound/http/**`, `apis/openapi*.yaml`, `apis/openapi/**` | `.claude/rules/rest-api.md` |

Hooks (`scripts/harness/hook.py`, wired for Claude Code, Codex and OpenCode) block pushes to develop/main, `--no-verify`, bare `rm -rf`, and edits to generated files, and feed gofmt/vet findings back after each edit. Before saying "done" run `make check-fast`; the full gate is `make check-all`. `HARNESS_OFF=1` disables the hooks when debugging the harness itself.
<!-- harness:scoped-rules:end -->

A2A: `cmd/a2a` (port 8093) is this context's read-only Agent2Agent agent, skills `network_demand_status` (read), `advertised_availability` (read), decided in `docs/adr/0030-a2a-inbound-adapter.md`; delegation only (facts stay CloudEvents on Kafka), unauthenticated like REST and MCP; rules in `.claude/rules/fleet/a2a.md`.
