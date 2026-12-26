package kafka

import (
	"context"
	"errors"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/trace"

	"github.com/claudioed/network-fulfillment/internal/adapters/kafka/producespan"
)

// writeTraced writes msgs in one call under one producer span per message.
// Each span continues the trace context the message already carries (stored in
// the outbox at write time) and replaces it in the headers sent.
func writeTraced(ctx context.Context, w Writer, msgs []kafkago.Message) error {
	spans := make([]trace.Span, len(msgs))
	for i := range msgs {
		_, spans[i] = producespan.Start(producespan.Parent(ctx, msgs[i].Headers), msgs[i].Topic, &msgs[i].Headers)
	}
	err := w.WriteMessages(ctx, msgs...)
	var perMessage kafkago.WriteErrors
	isPerMessage := errors.As(err, &perMessage) && len(perMessage) == len(spans)
	for i, span := range spans {
		if isPerMessage {
			producespan.End(span, perMessage[i])
			continue
		}
		producespan.End(span, err)
	}
	return err
}
