package producespan_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/network-fulfillment/internal/adapters/kafka/consumespan"
	"github.com/claudioed/network-fulfillment/internal/adapters/kafka/producespan"
)

func record(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})
	return rec
}

func TestProducerContextReachesTheConsumer(t *testing.T) {
	rec := record(t)
	original := []kafkago.Header{{Key: "traceparent", Value: []byte("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")}}
	headers := original
	_, span := producespan.Start(producespan.Parent(context.Background(), headers), "topic", &headers)
	producespan.End(span, nil)
	if len(headers) != 1 || string(headers[0].Value) == string(original[0].Value) {
		t.Fatalf("traceparent not replaced: %v", headers)
	}

	const secret = "do-not-repeat"
	_, parseErr := time.Parse(time.RFC3339, secret)
	_, err := consumespan.Process(context.Background(), "t", kafkago.Message{Topic: "topic", Headers: headers}, true,
		func(context.Context) error { return fmt.Errorf("apply: %w", parseErr) })
	if !errors.Is(err, parseErr) {
		t.Fatalf("err = %v", err)
	}

	spans := rec.Ended()
	if len(spans) != 2 {
		t.Fatalf("spans = %d, want 2", len(spans))
	}
	produced, consumed := spans[0], spans[1]
	if consumed.Parent().SpanID() != produced.SpanContext().SpanID() ||
		produced.SpanContext().TraceID().String() != "0af7651916cd43dd8448eb211c80319c" {
		t.Error("the consume span is not a child of the produce span in the stored trace")
	}
	if dump := consumed.Status().Description + fmt.Sprint(consumed.Events()); strings.Contains(dump, secret) {
		t.Errorf("the span quotes the value: %s", dump)
	}
}

func TestReplayedMessagesGetNoSpanUnlessTheyFail(t *testing.T) {
	rec := record(t)
	run := func(err error) {
		_, _ = consumespan.Process(context.Background(), "t", kafkago.Message{Topic: "x"}, false,
			func(context.Context) error { return err })
	}
	run(nil)
	run(errors.New("boom"))
	if got := len(rec.Ended()); got != 1 {
		t.Fatalf("spans = %d, want 1", got)
	}
}
