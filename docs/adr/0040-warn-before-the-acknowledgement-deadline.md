---
id: 0040-warn-before-the-acknowledgement-deadline
slug: /adr/0040-warn-before-the-acknowledgement-deadline
title: "40. Warn before the acknowledgement deadline, not only after it"
sidebar_label: "40. Warn before the deadline"
sidebar_position: 40
description: "ADR 0040 (amends ADR 0001 §6 and its 2026-11-13 addendum): SweepAcknowledgementDeadlines raises AcknowledgementDeadlineAtRisk for a NEW order from acknowledgeBy minus ACK_DEADLINE_WARNING_LEAD (default 2h; 0 = overdue only) on, with an optional additive field phase APPROACHING or OVERDUE on both topics (dataschema stays v1). RejectOverdueOrders is unchanged. No new event, no migration."
---

# 40. Warn before the acknowledgement deadline, not only after it

## Status

Accepted (2026-12-13). Amends [ADR 0001](./0001-network-fulfillment-bounded-context.md) §6 and its
2026-11-13 addendum.

## Context

ADR 0001 §6 says the sweep finds orders *approaching* `acknowledgeBy` and raises
`AcknowledgementDeadlineAtRisk`. Its 2026-11-13 addendum records what the code did: the sweep raised the event only
for an order already past `acknowledgeBy` (`NetworkOrder.AcknowledgementOverdue`). The "at risk" warning therefore
arrived after the risk had become a miss, when nobody could act on it any more inside the 24h window.

exception-management consumes the event and opens one case per (type, `networkRef`, `siteId`): an open case is
touched by every later fire, not duplicated (its `OpenOrTouchException`). An earlier fire therefore opens the case
earlier; it does not open a second one.

## Decision

1. `NetworkOrder.AcknowledgementAtRisk(now, lead)`: true when the order is `NEW` and `now` is not before
   `acknowledgeBy - lead`. Overdue orders stay included. A zero or negative lead is exactly
   `AcknowledgementOverdue(now)`.
2. `SweepAcknowledgementDeadlines` reports every order for which `AcknowledgementAtRisk` holds, with
   `WarningLead` from `ACK_DEADLINE_WARNING_LEAD` (Go duration, default `2h`; `0` restores the overdue-only
   behaviour; a malformed or negative value logs a WARN and keeps `2h`). The chart renders it at the default.
3. `AcknowledgementDeadlineAtRisk` gains an optional field `phase`: `APPROACHING` (inside the window, within the
   lead) or `OVERDUE` (past `acknowledgeBy`), on the integration and the analytics message. It is additive: the
   `dataschema` stays `:v1`, and a payload without `phase` (published before this ADR) means OVERDUE.
4. Unchanged: the event stays level-triggered (it re-fires on every pass while the condition holds, now from the
   start of the lead), the sweep never mutates the aggregate, and `RejectOverdueOrders` still rejects only overdue
   orders.

## Consequences

- An operator sees an unanswered order up to 2h before its window closes, while acknowledging it is still possible.
- exception-management opens its case up to the lead earlier and only touches it on every later pass (occurrence
  count and last-seen time; no second case per order). The case keeps the payload it was opened with, so a case
  opened inside the lead carries `phase: APPROACHING` and exception-management does not show when the order goes
  OVERDUE. A RESOLVED case is never reopened by a later fire: if an operator resolves the APPROACHING case and the
  order then misses its window, the miss does not reach exception-management. Before this ADR the one case always
  meant "missed". Follow-up in exception-management (not in this context): refresh the payload or escalate the
  case when `phase` turns OVERDUE. Reading `phase` there needs a pin refresh of this AsyncAPI.
- More events per unanswered order: about `lead / SWEEP_INTERVAL` extra fires before the deadline, so 120 at the
  binary's 1m default and 24 at the chart's 5m, each an outbox row on both topics and an exception-management touch.
- The sweep counts `Approaching` and `Overdue` apart; the worker logs WARN `acknowledgement deadlines missed` only
  for overdue orders and INFO `acknowledgement deadlines approaching` inside the lead, so an alert on the WARN still
  means a missed SLA.
- `ACK_DEADLINE_WARNING_LEAD=0` is the rollback switch.
