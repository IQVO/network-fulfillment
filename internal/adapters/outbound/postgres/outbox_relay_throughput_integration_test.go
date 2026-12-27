//go:build integration

package postgres_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	outboundkafka "github.com/claudioed/network-fulfillment/internal/adapters/outbound/kafka"
	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/postgres"
)

// The relay sends one message per WriteMessages call (that is what keeps the
// stop-at-first-failure order), so the production writer must not linger on a
// batch that will never fill.
func TestOutboxRelayDrainsABacklogThroughTheProductionPublisher(t *testing.T) {
	const rows = 50
	const topic = "relay-throughput.itest"
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	brokers := startTraceKafka(t, ctx, topic)
	pool := newDB(t)
	for i := range rows {
		if _, err := pool.Exec(ctx, `INSERT INTO outbox_events (topic, event_type, key, value, headers)
			VALUES ($1, 'throughput', $2, $3, '[]')`, topic, []byte(fmt.Sprintf("k-%d", i)), []byte("{}")); err != nil {
			t.Fatal(err)
		}
	}
	publisher := outboundkafka.NewPublisher(brokers, func() string { return "unused" })
	t.Cleanup(func() { _ = publisher.Close() })
	relay := postgres.NewOutboxRelay(pool, publisher, nil)

	start := time.Now()
	n, err := relay.RelayOnce(ctx)
	took := time.Since(start)

	if err != nil || n != rows {
		t.Fatalf("published %d of %d: %v", n, rows, err)
	}
	t.Logf("published %d rows in %s (%.1f events/s)", n, took, float64(n)/took.Seconds())
	if took > 10*time.Second {
		t.Fatalf("draining %d rows took %s, want under 10s", rows, took)
	}
	readMessages(t, ctx, brokers, topic, rows)
}
