//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/postgres"
)

func settleRaw(pool *pgxpool.Pool, ref, outcome string) error {
	_, err := pool.Exec(context.Background(),
		`UPDATE network_orders SET hold_outcome = $2, hold_settled_at = now() WHERE network_ref = $1`, ref, outcome)
	return err
}

func indexExists(t *testing.T, pool *pgxpool.Pool, name string) bool {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM pg_indexes WHERE tablename = 'network_orders' AND indexname = $1`, name).Scan(&n); err != nil {
		t.Fatalf("pg_indexes: %v", err)
	}
	return n == 1
}

// TestMigration0016_UpDownUp proves migration 0016 both ways: up lets the
// vocabulary take RELEASED and adds the partial index of the release pass;
// down maps RELEASED back to an open hold, restores the old vocabulary and
// drops the index; a second up works again. The older outcomes survive.
func TestMigration0016_UpDownUp(t *testing.T) {
	url := bootBareDB(t)
	m, err := migrate.New("file://"+migrationsDir(t), url)
	if err != nil {
		t.Fatalf("migrate.New: %v", err)
	}
	t.Cleanup(func() { _, _ = m.Close() })

	if err := m.Migrate(15); err != nil {
		t.Fatalf("Migrate(15): %v", err)
	}
	ctx := context.Background()
	pool, err := postgres.NewPool(ctx, url)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)

	for _, o := range []struct{ ref, state string }{{"po-ack", "ACKNOWLEDGED"}, {"po-rej", "REJECTED"}} {
		if err := insertOrder(t, pool, o.ref, o.state, "ord-"+o.ref); err != nil {
			t.Fatalf("insert %s: %v", o.ref, err)
		}
	}
	if err := settleRaw(pool, "po-ack", "RELEASED"); err == nil {
		t.Fatal("before 0016 the vocabulary must refuse RELEASED")
	}

	if err := m.Migrate(16); err != nil {
		t.Fatalf("Migrate(16) up: %v", err)
	}
	if !indexExists(t, pool, "network_orders_unreleased_holds") {
		t.Fatal("partial index network_orders_unreleased_holds missing after 0016")
	}
	if err := settleRaw(pool, "po-ack", "RELEASED"); err != nil {
		t.Fatalf("after 0016 RELEASED must be accepted: %v", err)
	}
	if err := settleRaw(pool, "po-rej", "CANCELLED"); err != nil {
		t.Fatalf("after 0016 CANCELLED must still be accepted: %v", err)
	}
	if err := settleRaw(pool, "po-rej", "BOGUS"); err == nil {
		t.Fatal("an outcome outside the vocabulary must still be refused")
	}

	if err := m.Steps(-1); err != nil {
		t.Fatalf("down 0016: %v", err)
	}
	if indexExists(t, pool, "network_orders_unreleased_holds") {
		t.Fatal("down must drop network_orders_unreleased_holds")
	}
	var outcome, settled *string
	if err := pool.QueryRow(ctx, `SELECT hold_outcome, hold_settled_at::text FROM network_orders WHERE network_ref = 'po-ack'`).Scan(&outcome, &settled); err != nil {
		t.Fatalf("read po-ack: %v", err)
	}
	if outcome != nil || settled != nil {
		t.Fatalf("down must map RELEASED back to an open hold, got %v/%v", outcome, settled)
	}
	var kept string
	if err := pool.QueryRow(ctx, `SELECT hold_outcome FROM network_orders WHERE network_ref = 'po-rej'`).Scan(&kept); err != nil || kept != "CANCELLED" {
		t.Fatalf("down must keep CANCELLED, got %q, %v", kept, err)
	}
	if err := settleRaw(pool, "po-ack", "RELEASED"); err == nil {
		t.Fatal("after down the vocabulary must refuse RELEASED again")
	}

	if err := m.Migrate(16); err != nil {
		t.Fatalf("Migrate(16) second up: %v", err)
	}
}
