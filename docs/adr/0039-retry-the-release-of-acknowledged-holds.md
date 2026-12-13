---
id: 0039-retry-the-release-of-acknowledged-holds
slug: /adr/0039-retry-the-release-of-acknowledged-holds
title: "39. Retry the release of an acknowledged order's hold until order-management confirms it"
sidebar_label: "39. Release acknowledged holds"
sidebar_position: 39
description: "ADR 0039 (amends ADR 0024 P7 and ADR 0037 §5): the hold outcome gains RELEASED; ReconcileSubmittedOrders records it on a 2xx release and logs and counts a failed one; a new ReleaseAcknowledgedHolds pass on POLL_INTERVAL retries every ACKNOWLEDGED or CONFIRMED order whose hold is still open, at most HOLD_RELEASE_BATCH (default 100, clamped to 1000) per pass, never-attempted holds first then the least recently failed, under the same Idempotency-Key. order-not-found and order-not-held are terminal and never cancelled. Migration 0016, counter network_fulfillment.held_orders.released{outcome}. No new event."
---

# 39. Retry the release of an acknowledged order's hold until order-management confirms it

## Status

**Accepted** (2026-12-12). Amends [ADR 0024](./0024-orphaned-order-management-hold-sweep.md) P7
("a refused release is not retried") and [ADR 0037](./0037-retry-the-refusals-the-callees-release.md)
§5 ("order-management release: classified, not retried") together with its "an unknown refusal never
loops" row for the release. The release keeps the key `netful-release-<localOrderId>`. No new event,
no REST, MCP or A2A change.

## Context

`ReconcileSubmittedOrders` commits an order `ACKNOWLEDGED` (and publishes
`NetworkOrderAcknowledged`) and only then calls order-management
`POST /orders/{id}/releases`. When that call failed, the error was dropped without a log line, the
order was no longer `SUBMITTED`, and nothing looked at the hold again:

- the orphaned-hold sweep (ADR 0024) never selects a committed order, because a cancel would break
  the commitment made to the network;
- `hold_outcome` had no value for "released", so a confirmed release and a lost one looked the same.

The result was an order the network believes we will ship, whose stock order-management keeps held
and never sends to the floor. ADR 0024 accepted this as a residual; the troubleshooting guide sent an
operator to release it by hand.

## Decision

1. **A `RELEASED` hold outcome.** `HoldReleased = "RELEASED"` joins `CANCELLED` and
   `ALREADY_RELEASED`. `NetworkOrder.ReleasePending()` is true for an `ACKNOWLEDGED` or `CONFIRMED`
   order with a recorded hold id and no outcome.
2. **Reconciliation records the answer.** After the acknowledgement commits, `confirmOne` releases the
   hold. A 2xx records `RELEASED`. Any failure is logged at WARN and counted; the order stays
   `ACKNOWLEDGED` with its hold open. The acknowledgement is never undone.
3. **A release pass.** `ReleaseAcknowledgedHolds` runs on its own `POLL_INTERVAL` ticker, always on.
   It lists `ListUnreleasedHolds` and releases at most `HOLD_RELEASE_BATCH` holds per pass
   (default `100`, clamped to at most `1000` with a WARN; the first pass after the upgrade sees every
   older committed row, and the cap keeps that burst off the breaker shared with the other
   order-management calls). Candidates are ordered by `hold_release_attempted_at NULLS FIRST`, then
   `acknowledgeBy`, then the ref: every failed attempt stamps `hold_release_attempted_at` on the
   order (a fresh load and a version-retried save, like the settle), so a hold refused on every
   attempt moves to the back of the list and cannot starve the newer ones once there are
   `HOLD_RELEASE_BATCH` of them. Both callers use the same release, so the same `Idempotency-Key`
   `netful-release-<localOrderId>` replays the first answer.
4. **order-management's answer decides:**

   | Answer | Recorded outcome | Retried | Cancelled |
   | --- | --- | --- | --- |
   | 2xx | `RELEASED` | no | no |
   | `order-not-found` | `CANCELLED` (order-management no longer has it) | no | no |
   | `order-not-held` | `ALREADY_RELEASED` (its lines release at allocation) | no | no |
   | anything else (`RETRYABLE` slugs, 5xx, timeout, open breaker, no problem document) | none | next pass | no |

   Only the problem slug makes an answer terminal: a 404 without a problem document may be a proxy.
   A terminal answer is logged at ERROR: it needs a human in order-management.

   This retries more than ADR 0037 §5 did. `FINAL`-class refusals other than `order-not-found`
   (for example `empty-order-id` or an `idempotency-key-*` slug) and a 4xx without a problem slug
   are not terminal here: they are retried on every pass, logged at WARN with the `RefusalError`
   text (which already says "final"). There is no outcome to record for them, and a committed hold
   must never be cancelled, so retrying, rotated to the back of the list, is the only safe answer.
5. **Migration `0016`.** Widens the `hold_outcome_vocabulary` CHECK with `RELEASED`, adds the
   nullable `hold_release_attempted_at` column, and adds the partial index
   `network_orders_unreleased_holds` on `(hold_release_attempted_at NULLS FIRST, acknowledge_by,
   network_ref)` for the pass's candidates. The down migration drops the index and the column, maps
   `RELEASED` back to NULL and restores the old CHECK.
6. **Metric.** Counter `network_fulfillment.held_orders.released{outcome}` with `released`, `failed`
   and `terminal`, from both the reconciliation and the pass.

## Consequences

- A failed release now heals on its own within one `POLL_INTERVAL` of order-management answering.
- On the first deploy every committed order that predates migration `0016` has no outcome, so the pass
  releases them again, `HOLD_RELEASE_BATCH` at a time. Inside order-management's 24 h
  `IDEMPOTENCY_KEY_TTL` it replays the stored answer for a key it has seen. Older rows are not
  replays but fresh executions: an old held order whose release really was lost is released to the
  floor now, possibly long after the network's ship-by. That is safe (order-management answers 200
  for an order already released or cancelled, with no allocated lines, and `order-not-found` for a
  purged one, recorded and never retried) but an operator should preview the backlog before the
  upgrade; the runbook has the query.
- The orphaned-hold sweep still never touches a committed order; nothing here cancels a hold.
- Two replicas may release the same hold in one pass; the shared key makes the second a replay, and
  the outcome is written once (a fresh load skips an already-settled hold). The writer that finds the
  hold already settled recorded nothing and counts nothing, so the `released` counter is not
  inflated by replicas.
