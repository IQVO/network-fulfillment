// Package producespan is the producer span of every published Kafka message.
package producespan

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

const tracerName = "github.com/claudioed/network-fulfillment/internal/adapters/kafka/producespan"

// Parent returns ctx carrying the trace context stored in headers, or ctx
// unchanged when they carry none.
func Parent(ctx context.Context, headers []kafkago.Header) context.Context {
	carrier := propagation.MapCarrier{}
	for _, h := range headers {
		carrier[h.Key] = string(h.Value)
	}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}

// Start opens a "kafka.publish <topic>" span, child of ctx, and replaces the
// trace context in *headers with the span's. The caller's slice is not
// modified in place.
func Start(ctx context.Context, topic string, headers *[]kafkago.Header) (context.Context, trace.Span) {
	ctx, span := otel.Tracer(tracerName).Start(ctx, "kafka.publish "+topic,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingDestinationName(topic),
			semconv.MessagingOperationName("publish"),
		),
	)
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	if len(carrier) == 0 {
		return ctx, span
	}
	out := make([]kafkago.Header, 0, len(*headers)+len(carrier))
	for _, h := range *headers {
		if _, replaced := carrier[h.Key]; !replaced {
			out = append(out, h)
		}
	}
	for _, key := range []string{"traceparent", "tracestate", "baggage"} {
		if v, ok := carrier[key]; ok {
			out = append(out, kafkago.Header{Key: key, Value: []byte(v)})
		}
	}
	*headers = out
	return ctx, span
}

// End records the publish outcome and ends span.
func End(span trace.Span, err error) {
	if err != nil {
		span.SetStatus(codes.Error, safeerr.Describe(err))
	}
	span.End()
}
