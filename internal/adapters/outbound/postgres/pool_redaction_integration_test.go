//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/postgres"
	"github.com/claudioed/network-fulfillment/internal/testing/pgtest"
)

// Postgres error texts quote values, so a failed query's span keeps the
// SQLSTATE and none of the text.
func TestNewPool_FailedQuerySpanCarriesNoPostgresErrorText(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	ctx, parent := otel.Tracer("test").Start(context.Background(), "parent")
	defer parent.End()
	pool, err := postgres.NewPool(ctx, pgtest.URL(t))
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	t.Cleanup(pool.Close)

	const secret = "value-that-must-not-leak"
	var n int
	if err := pool.QueryRow(ctx, "SELECT CAST($1::text AS int)", secret).Scan(&n); err == nil {
		t.Fatal("the cast did not fail")
	}
	// An error the statement raises itself, outside SQLSTATE class 22. The
	// secret is built by the server, so the statement text does not hold it.
	if _, err := pool.Exec(ctx, "DO $$ BEGIN RAISE EXCEPTION '%', concat('value-that-must', '-not-leak'); END $$"); err == nil {
		t.Fatal("the raise did not fail")
	}

	var sqlstate bool
	for _, s := range rec.Ended() {
		dump := s.Status().Description
		for _, e := range s.Events() {
			for _, kv := range e.Attributes {
				dump += " " + kv.Value.String()
			}
		}
		for _, kv := range s.Attributes() {
			dump += " " + kv.Value.String()
			sqlstate = sqlstate || kv.Value.String() == "22P02"
		}
		if strings.Contains(dump, secret) {
			t.Errorf("span %q carries the error text: %s", s.Name(), dump)
		}
	}
	if !sqlstate {
		t.Error("no span carries the SQLSTATE")
	}
}
