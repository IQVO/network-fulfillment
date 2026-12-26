package a2a

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

func TestSkillSpansAreBoundedAndDoNotQuoteTheCaller(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(tracenoop.NewTracerProvider()) })

	const secret = "do-not-repeat"
	_, span := startSkillSpan(context.Background(), secret)
	failSkillSpan(span, problemUnknownSkill(secret))
	span.End()

	got := rec.Ended()[0]
	if got.Name() != "a2a.skill unknown" || got.Status().Code != codes.Error || len(got.Events()) != 1 {
		t.Fatalf("span = %q %v", got.Name(), got.Status())
	}
	if dump := got.Status().Description + fmt.Sprint(got.Attributes(), got.Events()); strings.Contains(dump, secret) {
		t.Errorf("span quotes the caller: %s", dump)
	}
}
