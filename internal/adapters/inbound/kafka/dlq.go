package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/cenkalti/backoff/v4"
	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/network-fulfillment/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/network-fulfillment/internal/adapters/kafka/consumespan"
	"github.com/claudioed/network-fulfillment/internal/adapters/kafka/producespan"
	"github.com/claudioed/network-fulfillment/internal/adapters/safeerr"
)

// Dead-letter header keys carried on every DLQ'd message: where it came
// from, why it died, and when. A DLQ'd message keeps its original headers
// and key so an operator can replay it verbatim.
const (
	dlqHeaderSourceTopic = "x-dlq-source-topic"
	dlqHeaderError       = "x-dlq-error"
	dlqHeaderFailedAt    = "x-dlq-failed-at"
)

// deadLetterMessage copies msg with the three dead-letter headers appended
// (original headers and key preserved). Every consumer's DLQ path builds
// its message here so the header set stays identical across the fleet.
func deadLetterMessage(msg kafkago.Message, sourceTopic string, cause error, failedAt time.Time) kafkago.Message {
	headers := append([]kafkago.Header{}, msg.Headers...)
	headers = append(headers,
		kafkago.Header{Key: dlqHeaderSourceTopic, Value: []byte(sourceTopic)},
		kafkago.Header{Key: dlqHeaderError, Value: []byte(safeerr.Describe(cause))},
		kafkago.Header{Key: dlqHeaderFailedAt, Value: []byte(failedAt.UTC().Format(time.RFC3339))},
	)
	return kafkago.Message{Key: msg.Key, Value: msg.Value, Headers: headers}
}

// handleWithDeadLetter is the message loop every event consumer shares:
// handle runs under the fleet's bounded retry policy, where a
// deterministic decode failure — not a CloudEvent, or a payload the
// producer's contract does not recognize (badPayload) — fails permanently
// instead of retrying. A handler still failing after the retries is
// dead-lettered and committed past, so a poison message never blocks the
// partition behind it; a cancelled context returns without dead-lettering.
func handleWithDeadLetter(
	ctx context.Context,
	logger *slog.Logger,
	name string,
	handle func(context.Context, string, []byte) error,
	badPayload error,
	reader *kafkago.Reader,
	dlq func(context.Context, kafkago.Message, error) error,
	msg kafkago.Message,
) error {
	policy := backoff.NewExponentialBackOff(backoff.WithInitialInterval(retryInitialInterval), backoff.WithMaxInterval(retryMaxInterval))
	bounded := backoff.WithContext(backoff.WithMaxRetries(policy, maxHandlerAttempts-1), ctx)
	err := backoff.Retry(func() error {
		err := handle(ctx, string(msg.Key), msg.Value)
		if errors.Is(err, cloudevents.ErrNotCloudEvent) || errors.Is(err, badPayload) {
			return backoff.Permanent(err)
		}
		return err
	}, bounded)
	if err == nil {
		return reader.CommitMessages(ctx, msg)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	consumespan.Fail(ctx, err)
	logger.WarnContext(ctx, name+": sending the message to the dead-letter topic",
		"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "error", sanitizeErr(err))
	if dlqErr := dlq(ctx, msg, err); dlqErr != nil {
		return fmt.Errorf("%s: publish to dead-letter topic: %w", name, dlqErr)
	}
	return reader.CommitMessages(ctx, msg)
}

// dlqWriteBudget bounds how long writeDeadLetter keeps retrying. It must
// outlast kafka-go's metadata cache (Transport.MetadataTTL, 6s by default).
const dlqWriteBudget = 15 * time.Second

// writeDeadLetter publishes msg to w under one producer span, child of the
// failed consume span, whose context replaces the message's traceparent.
//
// The write is retried here because kafka-go does not: Writer.WriteMessages
// resolves the topic's partitions from the Transport's cached metadata and
// returns a stale "unknown topic" (or a failed refresh) at once, outside its
// own MaxAttempts. That error stops the consume loop, so one stale snapshot
// would take the consumer down over a topic that exists.
func writeDeadLetter(ctx context.Context, w *kafkago.Writer, msg kafkago.Message) error {
	ctx, span := producespan.Start(ctx, w.Topic, &msg.Headers)
	policy := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(retryInitialInterval),
		backoff.WithMaxInterval(retryMaxInterval),
		backoff.WithMaxElapsedTime(dlqWriteBudget),
	)
	err := backoff.Retry(func() error {
		return w.WriteMessages(ctx, msg)
	}, backoff.WithContext(policy, ctx))
	producespan.End(span, err)
	return err
}
