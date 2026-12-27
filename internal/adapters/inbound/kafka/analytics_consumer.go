// Package kafka contains network-fulfillment's inbound Kafka adapters.
// Today that is the analytics consumer only: it consumes THIS SERVICE'S
// OWN analytics topic, replaying its own past-tense events into the
// analytical read model, mirroring facility-layout's ADR-0010 and
// process-path-management's ADR 0007 pattern.
//
// Consistent with the rest of the analytics pipeline, this consumer is
// trace-free: it opens no spans and reads no trace headers.
//
// Every message must be a CloudEvents 1.0 event (ADR 0008): it is decoded
// with internal/adapters/kafka/cloudevents.Decode, dispatched on the FULL
// `type` string, deduped on the CloudEvents `id`, and reads its occurred-at
// from the `time` attribute. Anything that fails CloudEvents validation
// (including the retired flat envelope) is a deterministic poison message:
// it is dead-lettered immediately, never retried and never parsed as a
// legacy shape.
//
// ADR 0004 (ported from order-management's ADR 0025) adds in-process
// retry and a dead-letter topic here. ADR 0023 makes the dedupe claim
// (ProcessedEvents.MarkProcessed) and the projection write commit in ONE
// analytics transaction (UnitOfWork), so the whole claim+apply step is
// retried as a unit — exactly like order-management's RepromiseConsumer —
// and a process stop between the two can no longer lose the update.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/cenkalti/backoff/v4"
	ce "github.com/cloudevents/sdk-go/v2/event"
	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/network-fulfillment/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/network-fulfillment/internal/adapters/kafka/consumespan"
	"github.com/claudioed/network-fulfillment/internal/adapters/safeerr"
	"github.com/claudioed/network-fulfillment/internal/analytics/report"
)

// AnalyticsConsumerGroupPrefix names the Kafka consumer group the
// analytics projector reads under. It is a PREFIX, not the group itself:
// NewUniqueConsumerGroup appends hostname+PID+timestamp so each process
// instance gets its own group. Sharing one fixed group id across process
// instances would let a brand-new projector inherit an EARLIER instance's
// already-advanced committed offset and be marked healthy having replayed
// nothing itself — a failure mode this fleet has been bitten by twice.
const AnalyticsConsumerGroupPrefix = "network-fulfillment-analytics"

// dlqTopicSuffix names the dead-letter topic this consumer publishes a
// poison message to, relative to its OWN source topic (never a fixed
// constant) — mirrors order-management's RepromiseConsumer convention
// exactly, so an isolated test topic gets its own isolated DLQ topic for
// free.
const dlqTopicSuffix = ".dlq"

// maxHandlerAttempts bounds the retried claim+apply step in handleMessage:
// 1 initial attempt plus up to 2 retries, matching the reference's "up to 3"
// bound.
const maxHandlerAttempts = 3

const (
	retryInitialInterval = 100 * time.Millisecond
	retryMaxInterval     = 2 * time.Second
)

// NewUniqueConsumerGroup mints a consumer group id unique to this process
// instance: prefix, hostname, PID, and a nanosecond timestamp. Call it
// once per process start, never reuse the result across restarts.
func NewUniqueConsumerGroup(prefix string) string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown-host"
	}
	return fmt.Sprintf("%s-%s-%d-%d", prefix, host, os.Getpid(), time.Now().UnixNano())
}

// ProcessedEvents is the consumer's idempotency gate: MarkProcessed
// records an event id if it has not been seen and reports whether this
// call was the first to record it. It is declared here (rather than in
// application/ports) because it is an analytics-only concern the OLTP
// layers never touch; the analyticsstore ConsumedEventsRepo implements
// it.
type ProcessedEvents interface {
	MarkProcessed(ctx context.Context, eventId string) (bool, error)
}

// UnitOfWork runs fn in ONE analytics transaction that both
// ProcessedEvents.MarkProcessed and the ProjectionStore join through ctx
// (ADR 0023): the claim and the projection write commit together or not at
// all. Declared here for the same reason as ProcessedEvents; the
// analyticsstore UnitOfWork implements it.
type UnitOfWork interface {
	Execute(ctx context.Context, fn func(ctx context.Context) error) error
}

// passthroughUnitOfWork runs fn directly. It is only the fallback for a
// consumer built without a UnitOfWork (the in-memory fakes unit tests use,
// which have no transaction to share); production wiring always passes
// analyticsstore.NewUnitOfWork.
type passthroughUnitOfWork struct{}

func (passthroughUnitOfWork) Execute(ctx context.Context, fn func(ctx context.Context) error) error {
	return fn(ctx)
}

// The full CloudEvents `type` strings this consumer's projection handles.
// Built from the shared cloudevents helper (not imported from the outbound
// publisher, so this inbound adapter never depends on an outbound adapter
// — arch-go enforced).
//
// ADR 0016: NetworkOrderAcknowledged changed meaning and is published as
// the `.v2` type (the settle). The unsuffixed type is the HISTORIC v1
// (published at SUBMITTED) that still sits on the analytics topic: it is
// recognised forever so a replay keeps producing the same report numbers.
var (
	TypeNetworkOrderReceived       = cloudevents.Type("networkorder", "NetworkOrderReceived")
	TypeNetworkOrderSubmitted      = cloudevents.Type("networkorder", "NetworkOrderSubmitted")
	TypeNetworkOrderAcknowledged   = cloudevents.TypeVersioned("networkorder", "NetworkOrderAcknowledged", 2)
	TypeNetworkOrderAcknowledgedV1 = cloudevents.Type("networkorder", "NetworkOrderAcknowledged")
	TypeNetworkOrderRejected       = cloudevents.Type("networkorder", "NetworkOrderRejected")
)

// analyticsEventData is the subset of every event's own JSON this consumer
// needs to compute the acknowledgement report: the reason for a rejection,
// and the receivedAt timestamp an acknowledgement carries so latency can
// be derived without a second lookup.
type analyticsEventData struct {
	Reason     string    `json:"reason"`
	ReceivedAt time.Time `json:"receivedAt"`
}

// AnalyticsConsumer reads analytics events off the analytics topic and
// applies each to the acknowledgement-report ProjectionStore, exactly once
// per CloudEvents id despite Kafka's at-least-once delivery.
type AnalyticsConsumer struct {
	Reader     *kafkago.Reader
	Projection report.ProjectionStore
	Processed  ProcessedEvents
	// Atomic brackets MarkProcessed + the projection apply in one
	// transaction (ADR 0023). nil falls back to passthroughUnitOfWork
	// (unit tests with in-memory fakes only).
	Atomic UnitOfWork
	Logger *slog.Logger
	// dlqWriter publishes a poison message (ADR 0004 §DLQ) to
	// topic+dlqTopicSuffix after maxHandlerAttempts in-process retries
	// of the claim+apply step all fail with a genuine infrastructure
	// error. nil in a zero-value AnalyticsConsumer some
	// existing unit tests construct directly (they call HandleMessage
	// directly and never reach the DLQ path) — dlqPublish itself guards
	// against a nil writer so those tests keep compiling unchanged.
	dlqWriter *kafkago.Writer
	// startedAt separates the replayed history from live messages.
	startedAt time.Time
}

// NewAnalyticsConsumer constructs an AnalyticsConsumer reading topic from
// brokers under groupID (see NewUniqueConsumerGroup). The dead-letter
// topic is always derived as topic+dlqTopicSuffix, so an isolated test
// topic/group gets its own isolated DLQ topic for free. atomic is the
// analytics UnitOfWork both processed and projection join (ADR 0023).
func NewAnalyticsConsumer(brokers []string, topic, groupID string, projection report.ProjectionStore, processed ProcessedEvents, atomic UnitOfWork, logger *slog.Logger) *AnalyticsConsumer {
	if logger == nil {
		logger = slog.Default()
	}
	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers: brokers,
		Topic:   topic,
		GroupID: groupID,
		// A brand-new consumer group starts at the EARLIEST offset: the
		// analytics projection must see the full history of the topic
		// (it is a replayable read model), not just what arrives after
		// this process boots.
		StartOffset: kafkago.FirstOffset,
	})
	return &AnalyticsConsumer{
		Reader:     reader,
		Projection: projection,
		Processed:  processed,
		Atomic:     atomic,
		Logger:     logger,
		dlqWriter:  newDLQWriter(brokers, topic+dlqTopicSuffix),
		startedAt:  time.Now(),
	}
}

// newDLQWriter builds the dead-letter writer for dlqTopic.
func newDLQWriter(brokers []string, dlqTopic string) *kafkago.Writer {
	return &kafkago.Writer{
		Addr:  kafkago.TCP(brokers...),
		Topic: dlqTopic,
		// Hash (not the zero-value default, RoundRobin — see
		// kafka-go's Writer.Config, which defaults Balancer to
		// RoundRobin when nil): dlqPublish forwards the SAME
		// aggregate key the source message carried (msg.Key,
		// below), specifically so a manual replay tool can process
		// one partition's dead letters without interleaving
		// unrelated aggregates and, if it replays in offset order,
		// preserve each aggregate's original relative event order.
		// RoundRobin would scatter one aggregate's dead-lettered
		// events across the DLQ topic's partitions despite the key
		// being set, defeating that. See ADR 0005.
		Balancer: &kafkago.Hash{},
		// RequiredAcks: kafka-go defaults to RequireNone (acks=0), so a
		// broker blip or leader move would silently drop the poison
		// message while WriteMessages returns nil and the offset is
		// committed as if it had been dead-lettered. RequireAll waits for
		// every in-sync replica; the writer stays synchronous so a failed
		// dead-letter write reaches the consumer.
		RequiredAcks: kafkago.RequireAll,
		// BatchSize 1: dead letters are written one at a time; a batch that
		// never fills waits out kafka-go's 1s default BatchTimeout.
		BatchSize: 1,
	}
}

// Run reads and handles messages until ctx is cancelled or the reader
// returns a fatal error. Each fetched message is retried in-process
// (ADR 0004 §DLQ) before being dead-lettered on exhaustion; either way
// the offset is committed once handleMessage returns, so one poison
// message can never block every other event behind it on this
// partition.
func (c *AnalyticsConsumer) Run(ctx context.Context) error {
	for {
		msg, err := c.Reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
		if err := c.handleMessage(ctx, msg); err != nil {
			if ctx.Err() != nil && errors.Is(err, context.Canceled) {
				// Shutdown landed mid-handle: the offset was not committed,
				// so the message is redelivered on the next start and the
				// processed-events dedupe absorbs the replay. A clean stop.
				return nil
			}
			return err
		}
	}
}

// Close releases the underlying Kafka reader and, if configured, the DLQ
// writer.
func (c *AnalyticsConsumer) Close() error {
	readerErr := c.Reader.Close()
	if c.dlqWriter == nil {
		return readerErr
	}
	return errors.Join(readerErr, c.dlqWriter.Close())
}

// handleMessage decodes/filters msg (a message that is not a valid
// CloudEvent is a permanent failure: dead-lettered immediately with no
// retry; an unrecognized `type` is silently committed past), then retries
// the claim+apply step as ONE unit, up to maxHandlerAttempts.
//
// Retrying the whole step is safe because MarkProcessed and the projection
// write share one analytics transaction (ADR 0023, amending ADR 0004 §6):
// a failed or interrupted attempt rolls the claim back together with the
// write, so the next attempt — or the redelivery after a process stop —
// sees the event as new and applies it exactly once. Cancellation is never
// dead-lettered: the offset stays uncommitted and the message is
// redelivered on the next start.
func (c *AnalyticsConsumer) handleMessage(ctx context.Context, msg kafkago.Message) error {
	// A new group replays the whole topic on every boot: history gets no span.
	live := !msg.Time.Before(c.startedAt)
	_, err := consumespan.Process(ctx, tracerName, msg, live, func(ctx context.Context) error {
		return c.process(ctx, msg)
	})
	return err
}

func (c *AnalyticsConsumer) process(ctx context.Context, msg kafkago.Message) error {
	topic := c.Reader.Config().Topic

	env, recognized, decodeErr := decodeAnalyticsEvent(msg.Value)
	if decodeErr != nil {
		// Not a valid CloudEvent (e.g. a retired flat-envelope message):
		// deterministic poison, dead-lettered at once without retry.
		consumespan.Fail(ctx, decodeErr)
		c.log(ctx, "analytics: message is not a valid CloudEvent, sending to dead-letter topic",
			"topic", topic, "partition", msg.Partition, "offset", msg.Offset, "error", sanitizeErr(decodeErr))
		if dlqErr := c.dlqPublish(ctx, msg, decodeErr); dlqErr != nil {
			return fmt.Errorf("analytics: publish to dead-letter topic: %w", dlqErr)
		}
		return c.commit(ctx, msg)
	}
	if !recognized {
		return c.commit(ctx, msg)
	}

	if err := c.claimAndApplyWithRetry(ctx, env); err != nil {
		if ctx.Err() != nil {
			return ctx.Err() // shutting down: never dead-letter a message only cancellation interrupted
		}
		return c.deadLetter(ctx, msg, topic, env, "claim_and_apply", err)
	}
	return c.commit(ctx, msg)
}

// deadLetter logs and publishes msg to the dead-letter topic after the
// claim+apply step has exhausted its retries, then commits the offset
// regardless — one poison message must never block every other event on
// this partition.
func (c *AnalyticsConsumer) deadLetter(ctx context.Context, msg kafkago.Message, topic string, env ce.Event, phase string, cause error) error {
	consumespan.Fail(ctx, cause)
	c.log(ctx, "analytics: exhausted retries, sending to dead-letter topic",
		"topic", topic, "dlq_topic", topic+dlqTopicSuffix, "phase", phase,
		"ce_id", sanitizeLog(env.ID()), "ce_type", sanitizeLog(env.Type()), "attempts", maxHandlerAttempts, "error", sanitizeErr(cause))
	if dlqErr := c.dlqPublish(ctx, msg, cause); dlqErr != nil {
		return fmt.Errorf("analytics: publish to dead-letter topic: %w", dlqErr)
	}
	return c.commit(ctx, msg)
}

// claimAndApplyWithRetry retries claimAndApply with jittered exponential
// backoff, bounded to maxHandlerAttempts total attempts and to ctx's own
// deadline/cancellation. Safe to retry as a whole: every failed attempt
// rolled its claim back (ADR 0023).
func (c *AnalyticsConsumer) claimAndApplyWithRetry(ctx context.Context, env ce.Event) error {
	policy := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(retryInitialInterval),
		backoff.WithMaxInterval(retryMaxInterval),
	)
	bounded := backoff.WithContext(backoff.WithMaxRetries(policy, maxHandlerAttempts-1), ctx)

	return backoff.Retry(func() error {
		return c.claimAndApply(ctx, env)
	}, bounded)
}

// claimAndApply claims env's CloudEvents id and, when the claim is new,
// applies the projection — both inside ONE analytics transaction. A
// redelivery of an already-applied event is a committed no-op.
func (c *AnalyticsConsumer) claimAndApply(ctx context.Context, env ce.Event) error {
	return c.unitOfWork().Execute(ctx, func(ctx context.Context) error {
		isNew, err := c.Processed.MarkProcessed(ctx, env.ID())
		if err != nil {
			return fmt.Errorf("analytics: mark processed: %w", err)
		}
		if !isNew {
			return nil
		}
		return c.applyProjection(ctx, env)
	})
}

// unitOfWork returns the configured analytics UnitOfWork, or the
// passthrough fallback for a consumer built without one.
func (c *AnalyticsConsumer) unitOfWork() UnitOfWork {
	if c.Atomic == nil {
		return passthroughUnitOfWork{}
	}
	return c.Atomic
}

// dlqPublish writes the raw, unmodified message payload plus error
// context (as headers, so the raw body stays byte-identical for a
// manual replay tool) to the dead-letter topic. A nil dlqWriter (the
// zero-value AnalyticsConsumer some unit tests construct directly,
// which never exercises this path) is a documented no-op rather than a
// nil-pointer panic.
func (c *AnalyticsConsumer) dlqPublish(ctx context.Context, msg kafkago.Message, cause error) error {
	if c.dlqWriter == nil {
		return nil
	}
	return writeDeadLetter(ctx, c.dlqWriter, deadLetterMessage(msg, c.Reader.Config().Topic, cause, time.Now()))
}

// commit acknowledges msg so it is never redelivered. Only a commit
// failure itself aborts the consume loop.
func (c *AnalyticsConsumer) commit(ctx context.Context, msg kafkago.Message) error {
	return c.Reader.CommitMessages(ctx, msg)
}

func (c *AnalyticsConsumer) log(ctx context.Context, msg string, args ...any) {
	if c.Logger != nil {
		c.Logger.WarnContext(ctx, msg, args...)
	}
}

// decodeAnalyticsEvent decodes raw as a CloudEvents 1.0 event and reports
// whether its full `type` is one this consumer's projection contract
// recognizes. A decode error (wrapping cloudevents.ErrNotCloudEvent) is
// permanent (never retried); an unrecognized type is a normal, expected
// skip (forward compatibility), not an error.
func decodeAnalyticsEvent(raw []byte) (ce.Event, bool, error) {
	env, err := cloudevents.Decode(raw)
	if err != nil {
		return ce.Event{}, false, fmt.Errorf("analytics: decode event: %w", err)
	}
	switch env.Type() {
	case TypeNetworkOrderReceived, TypeNetworkOrderSubmitted,
		TypeNetworkOrderAcknowledged, TypeNetworkOrderAcknowledgedV1,
		TypeNetworkOrderRejected:
		return env, true, nil
	default:
		return env, false, nil
	}
}

// applyProjection decodes env's payload (DataAs) and applies the matching
// projection method, using the CloudEvents `id` and `time` attributes.
// Always called inside claimAndApply's transaction.
func (c *AnalyticsConsumer) applyProjection(ctx context.Context, env ce.Event) error {
	var data analyticsEventData
	if err := safeerr.Data(env, &data); err != nil {
		return fmt.Errorf("analytics: decode event data: %w", err)
	}
	at := env.Time()

	switch env.Type() {
	case TypeNetworkOrderReceived:
		return c.Projection.ApplyNetworkOrderReceived(ctx, env.ID(), at)
	case TypeNetworkOrderSubmitted:
		// A recognised, claimed fact with no report effect: the
		// acknowledgement report counts SETTLED acknowledgements
		// (ADR 0016). Claiming it keeps redelivery a skip.
		return nil
	case TypeNetworkOrderAcknowledged, TypeNetworkOrderAcknowledgedV1:
		// v1 (historic, published at SUBMITTED) and v2 (the settle) feed
		// the same counter with the same payload fields, so replaying
		// the topic keeps the pre-ADR-0016 report numbers.
		latency := at.Sub(data.ReceivedAt).Seconds()
		if latency < 0 {
			latency = 0
		}
		return c.Projection.ApplyNetworkOrderAcknowledged(ctx, env.ID(), at, latency)
	case TypeNetworkOrderRejected:
		return c.Projection.ApplyNetworkOrderRejected(ctx, env.ID(), at, data.Reason)
	default:
		return nil
	}
}

// HandleMessage decodes raw as a CloudEvent and claims+applies it in one
// analytics transaction (claimAndApply) — a thin, non-retrying wrapper used
// by unit tests that do not need Run's retry/DLQ machinery (which needs a
// real *kafkago.Reader/Message). A message that is not a valid CloudEvent
// returns an error wrapping cloudevents.ErrNotCloudEvent.
func (c *AnalyticsConsumer) HandleMessage(ctx context.Context, raw []byte) error {
	env, recognized, err := decodeAnalyticsEvent(raw)
	if err != nil {
		return err
	}
	if !recognized {
		return nil
	}
	return c.claimAndApply(ctx, env)
}
