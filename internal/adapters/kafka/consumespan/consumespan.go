// Package consumespan is the consumer span of every Kafka consumer.
package consumespan

import (
	"context"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/claudioed/network-fulfillment/internal/adapters/safeerr"
)

// Process runs handle for msg inside a "kafka.consume <topic>" consumer span
// whose remote parent is the producer context in the message headers, and
// records handle's error on it.
//
// live is false while a consumer is replaying a topic's history: those
// messages get no span (every boot would otherwise append thousands of spans
// to long-finished traces), except one that fails.
//
// The returned context carries the span (when there is one), so the caller's
// log line about the message gets its trace_id and span_id.
func Process(ctx context.Context, tracerName string, msg kafkago.Message, live bool, handle func(context.Context) error) (context.Context, error) {
	if !live {
		err := handle(ctx)
		if err == nil {
			return ctx, nil
		}
		spanCtx, span := start(ctx, tracerName, msg)
		Fail(spanCtx, err)
		span.End()
		return spanCtx, err
	}

	spanCtx, span := start(ctx, tracerName, msg)
	defer span.End()
	err := handle(spanCtx)
	if err != nil {
		Fail(spanCtx, err)
	}
	return spanCtx, err
}

// Fail records err, without the values it quotes, on the span in ctx. A
// consumer that dead-letters a message returns no error, so it calls this.
func Fail(ctx context.Context, err error) {
	span := trace.SpanFromContext(ctx)
	text := safeerr.Describe(err)
	span.AddEvent(semconv.ExceptionEventName, trace.WithAttributes(semconv.ExceptionMessage(text)))
	span.SetStatus(codes.Error, text)
}

func start(ctx context.Context, tracerName string, msg kafkago.Message) (context.Context, trace.Span) {
	carrier := propagation.MapCarrier{}
	for _, h := range msg.Headers {
		carrier[h.Key] = string(h.Value)
	}
	return otel.Tracer(tracerName).Start(otel.GetTextMapPropagator().Extract(ctx, carrier),
		"kafka.consume "+msg.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingDestinationName(msg.Topic),
			semconv.MessagingOperationName("process"),
		),
	)
}
