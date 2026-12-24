---
paths:
  - "internal/adapters/**/kafka/**"
  - "internal/adapters/outbound/events/**"
  - "apis/asyncapi*"
---

# Cross-service integration events (Kafka)

**Envelope: CloudEvents 1.0 is MANDATORY (ADR 0008).** Every Kafka message
this service produces or consumes is a CloudEvents 1.0 event in structured
content mode. No flat envelope (`event_id`/`event_type`/`occurred_at`), no
`schema_version`, no dual-write/dual-read, no envelope toggle.

## What exists today

- **Publishers** (`internal/adapters/outbound/kafka/`), always on (ADR 0025,
  no log-only publisher):
  - `publisher.go` — integration topic `warehouse.network-fulfillment.events`.
  - `analytics_publisher.go` — analytics topic
    `warehouse.network-fulfillment.analytics`.
  - Both implement `Encoder`; they feed the
    transactional outbox (`internal/adapters/outbound/postgres/outbox_*.go`,
    ADR 0003).
- **Consumer** (`internal/adapters/inbound/kafka/analytics_consumer.go`,
  run by `cmd/netfulfil-projector`) — consumes this service's OWN analytics
  topic into the acknowledgement report. This service consumes no other
  context's events.
- Cross-context *commands* are synchronous REST to order-management
  (`internal/adapters/outbound/ordermanagement`), plus polling the
  external network through `ports.NetworkGateway`.

## The wire format

Built ONLY via `internal/adapters/kafka/cloudevents` (`New`, `Decode`,
`ContentTypeHeader`), which wraps `github.com/cloudevents/sdk-go/v2/event`.
Transport stays `segmentio/kafka-go`; never use sdk-go's protocol/client
packages and never hand-roll an envelope struct.

```json
{
  "specversion": "1.0",
  "id": "<uuid, minted once, persisted in the outbox row>",
  "source": "/warehouse/network-fulfillment",
  "type": "com.warehouse.wes.network-fulfillment.networkorder.NetworkOrderReceived",
  "subject": "<networkRef>",
  "time": "<occurred-at, UTC RFC 3339>",
  "datacontenttype": "application/json",
  "dataschema": "urn:warehouse:network-fulfillment:events:NetworkOrderReceived:v1",
  "data": { "networkRef": "po-1", "siteId": "site-1", "lineCount": 2, "at": "..." }
}
```

- Kafka header on every message:
  `content-type: application/cloudevents+json; charset=UTF-8`.
- Kafka key = `networkRef` (= `subject`), `kafkago.Hash{}` balancer (ADR 0005).
- Same `type` on both topics; the `dataschema` stream segment is `events`
  or `analytics`. Breaking payload change => new `.v2` type + new
  dataschema version, never mutate an existing one.
- Published types: `com.warehouse.wes.network-fulfillment.networkorder.`
  + `NetworkOrderReceived` | `NetworkOrderSubmitted` |
  `NetworkOrderAcknowledged.v2` | `NetworkOrderRejected` |
  `NetworkOrderShipmentConfirmed` | `AcknowledgementDeadlineAtRisk` |
  `OrphanedHoldCancelled` — seven events, all on BOTH topics (ADR 0015, 0016,
  0024). `NetworkOrderSubmitted` fires
  when the order moves to SUBMITTED (what `NetworkOrderAcknowledged` v1 used
  to announce); `NetworkOrderAcknowledged` (v2 type + `:v2` dataschema) fires
  only when reconciliation settles the order ACKNOWLEDGED. Both are raised in
  the same atomic save as the state change. The analytics projector handles
  Received/Acknowledged/Rejected, claims Submitted with no report effect, and
  still recognises the historic unsuffixed Acknowledged v1 forever (a replay
  must keep the same report numbers); it ignores the other three
  (`NetworkOrderShipmentConfirmed`, `AcknowledgementDeadlineAtRisk`,
  `OrphanedHoldCancelled`).

## Consumer rules

- Decode with `cloudevents.Decode`; a message that fails CloudEvents
  validation (incl. a legacy flat message) is dead-lettered to
  `<topic>.dlq` immediately and committed past — never retried, never
  parsed as a legacy shape, never blocks the partition.
- Dispatch on the FULL `type` string; ignore unknown types.
- Dedupe on the CloudEvents `id`; read `time`/`subject` from attributes and
  the payload via `DataAs`.
- Consumer group ids must be env-configurable or generated, never inline
  literals (`TestKafkaConsumerGroupNeverHardcodedInline`). A consumer that
  replays from FirstOffset must use a group id unique per process instance
  (hostname+PID+timestamp) — `NewUniqueConsumerGroup`.

## Contract rules

- Nothing network-shaped crosses into a published event — no purchase-order
  numbers as fleet identities, no ASINs, no network status codes, no PII.
- Every published message is documented in `apis/asyncapi.yaml` with its
  exact `type` and `dataschema`; update it in the same PR.
- A published message no service consumes by decision (the five
  external-network facts on `warehouse.network-fulfillment.events`) carries
  the native `x-no-consumer-reason` extension at `components/messages`
  level, in the same PR — the ecosystem's orphan-event sensor reads it
  from the contract (its `specs/no-consumer-reasons.yaml` allowlist is
  empty by design), so the catalog never needs an entry for it.
- Each published type has a golden exact-JSON test (all attributes + the
  content-type header) in `internal/adapters/outbound/kafka/*_test.go`.
- Kafka integration tests start their own broker via testcontainers
  (`TestKafkaIntegrationTestsUseTestcontainers`) — never skip-gated, never
  `localhost:9092`.
