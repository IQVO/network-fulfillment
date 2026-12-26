---
id: 0041-fleet-observability-standard-v2
slug: /adr/0041-fleet-observability-standard-v2
title: "41. Fleet observability standard v2"
sidebar_label: "41. Observability standard v2"
sidebar_position: 41
description: "ADR 0041 (extends ADR 0019, 0020 and 0022): every process logs trace_id/span_id, one HTTP chain that excludes the probes, otelhttp and otelpgx on every client and pool, producer and consumer spans for every Kafka message, one span per MCP tool call and A2A skill, and error text that never quotes a payload."
---

# 41. Fleet observability standard v2

## Status

Accepted (2026-12-25). Extends [ADR 0019](./0019-otlp-telemetry-export.md),
[ADR 0020](./0020-adr-0013-standard-metrics-convention-adoption.md) and
[ADR 0022](./0022-trace-context-crosses-the-outbox.md).

## Context

The processes exported traces and metrics, but log lines carried no trace id, outbound HTTP and Postgres calls and
every Kafka publish and consume were invisible in traces, and MCP calls had no span. Decode errors repeated the input
that failed (the CloudEvents `DataAs` error carries the whole payload) into logs and the `x-dlq-error` header.

## Decision

1. Every binary logs JSON through `telemetry.WithTraceContext`; request and message paths use the `*Context` calls.
2. REST, reports, MCP and A2A share `httpobs.UseObservability`: RequestID, span, duration and active-request
   metrics, request log, recovery. `/healthz` and `/readyz` are excluded from all of them.
3. Default outbound HTTP clients use `otelhttp`; every `pgxpool` uses `otelpgx` (statement text, never bound values)
   and reports pool statistics.
4. Each published message, dead letters included, gets a `kafka.publish <topic>` span that replaces its
   `traceparent`, continuing the context stored in the outbox row. Each consumer runs a `kafka.consume <topic>` span.
   Consumers that replay a topic on boot span history only when it fails.
5. One span per MCP tool call and A2A skill, named from a fixed set. Its status is a fixed text, not the error.
6. Decode, timestamp and database errors are described by kind, field, offset or SQLSTATE (`internal/adapters/safeerr`)
   before they reach a log, a span or `x-dlq-error`.
7. Business counters stay as they are (orphaned-hold sweep, node profile declarations).

## Consequences

- A dead-lettered message's `traceparent` is the dead-letter publish span, not the original producer; both are in the
  same trace.
- `x-dlq-error` no longer contains the offending value. Read it from the message body, which is unchanged.
- Calls to the retail network and sibling services now send `traceparent`.
- The poller and the tickers still open no root span, so their database and HTTP calls are not traced.
- No API, event, schema, migration or authorization change.
