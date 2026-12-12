package memory_test

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/memory"
	"github.com/claudioed/network-fulfillment/internal/domain/networkorder"
	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

func newOrder(t *testing.T, ref string, receivedAt time.Time) *networkorder.NetworkOrder {
	t.Helper()
	line, err := networkorder.NewLine("1", "ASIN-1", "sku-1", 1)
	if err != nil {
		t.Fatalf("NewLine: %v", err)
	}
	o, err := networkorder.Receive(shared.NetworkRef(ref), "site-1", receivedAt.Add(48*time.Hour), []networkorder.Line{line}, receivedAt)
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}
	return o
}

// apis/openapi.yaml: the unanswered list is "soonest deadline first" - the
// same order the Postgres adapter returns (ORDER BY acknowledge_by).
func TestNetworkOrderRepo_ListUnansweredIsSoonestDeadlineFirst(t *testing.T) {
	repo := memory.NewNetworkOrderRepo()
	base := time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)
	ctx := context.Background()

	// Saved out of deadline order, with refs that sort differently from
	// their deadlines, and a tie on the deadline broken by ref.
	for _, o := range []*networkorder.NetworkOrder{
		newOrder(t, "po-b", base.Add(2*time.Hour)),
		newOrder(t, "po-z", base),
		newOrder(t, "po-a", base.Add(2*time.Hour)),
		newOrder(t, "po-m", base.Add(time.Hour)),
	} {
		if err := repo.Save(ctx, o); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}

	got, err := repo.ListUnanswered(ctx)
	if err != nil {
		t.Fatalf("ListUnanswered: %v", err)
	}
	want := []shared.NetworkRef{"po-z", "po-m", "po-a", "po-b"}
	if len(got) != len(want) {
		t.Fatalf("len = %d, want %d", len(got), len(want))
	}
	for i, ref := range want {
		if got[i].NetworkRef() != ref {
			t.Fatalf("position %d = %s, want %s (full order must be deadline, then ref)", i, got[i].NetworkRef(), ref)
		}
	}
}

// pendingOrder is an order in state carrying an early shipment noted at noted.
func pendingOrder(t *testing.T, ref string, state networkorder.State, noted time.Time) *networkorder.NetworkOrder {
	t.Helper()
	base := time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)
	o := networkorder.Rehydrate(shared.NetworkRef(ref), "site-1", base.Add(48*time.Hour), base.Add(24*time.Hour), base,
		[]networkorder.Line{mustLine(t)}, state, nil)
	o.RestorePendingShipment(networkorder.PendingShipment{ShipmentRef: "load-" + ref, NotedAt: noted})
	return o
}

func mustLine(t *testing.T) networkorder.Line {
	t.Helper()
	line, err := networkorder.NewLine("1", "ASIN-1", "sku-1", 1)
	if err != nil {
		t.Fatalf("NewLine: %v", err)
	}
	return line
}

// ListPendingShipments mirrors the Postgres query: only orders carrying a
// pending shipment, those no longer SUBMITTED first (a SUBMITTED one is skipped
// by the pass, so it must never crowd out an order that can be settled), then
// oldest noted first, ties by ref, cut at the limit.
func TestNetworkOrderRepo_ListPendingShipmentsIsSettleableFirstThenOldestFirst(t *testing.T) {
	repo := memory.NewNetworkOrderRepo()
	base := time.Date(2026, 11, 14, 9, 0, 0, 0, time.UTC)
	ctx := context.Background()

	for _, o := range []*networkorder.NetworkOrder{
		pendingOrder(t, "po-submitted-old", networkorder.StateSubmitted, base),
		pendingOrder(t, "po-ack-late", networkorder.StateAcknowledged, base.Add(3*time.Hour)),
		pendingOrder(t, "po-ack-early-b", networkorder.StateAcknowledged, base.Add(time.Hour)),
		pendingOrder(t, "po-ack-early-a", networkorder.StateAcknowledged, base.Add(time.Hour)),
		pendingOrder(t, "po-rejected", networkorder.StateRejected, base.Add(2*time.Hour)),
		newOrder(t, "po-no-pending", base),
	} {
		if err := repo.Save(ctx, o); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}

	got, err := repo.ListPendingShipments(ctx, 100)
	if err != nil {
		t.Fatalf("ListPendingShipments: %v", err)
	}
	want := []shared.NetworkRef{"po-ack-early-a", "po-ack-early-b", "po-rejected", "po-ack-late", "po-submitted-old"}
	if len(got) != len(want) {
		t.Fatalf("len = %d, want %d (the order without a pending shipment must not be listed)", len(got), len(want))
	}
	for i, ref := range want {
		if got[i].NetworkRef() != ref {
			t.Fatalf("position %d = %s, want %s", i, got[i].NetworkRef(), ref)
		}
	}

	limited, err := repo.ListPendingShipments(ctx, 2)
	if err != nil || len(limited) != 2 || limited[0].NetworkRef() != "po-ack-early-a" {
		t.Fatalf("limit 2: %v %v, want the first two of the same order", limited, err)
	}
	if none, err := repo.ListPendingShipments(ctx, 0); err != nil || len(none) != 0 {
		t.Fatalf("limit 0: %v %v, want nothing", none, err)
	}
}

func committedHold(t *testing.T, ref string, state networkorder.State, ackBy time.Time, id string, outcome networkorder.HoldOutcome) *networkorder.NetworkOrder {
	t.Helper()
	line, err := networkorder.NewLine("1", "ASIN-1", "sku-1", 1)
	if err != nil {
		t.Fatalf("NewLine: %v", err)
	}
	var local *shared.LocalOrderId
	if id != "" {
		l := shared.LocalOrderId(id)
		local = &l
	}
	o := networkorder.Rehydrate(shared.NetworkRef(ref), "site-1", ackBy.Add(24*time.Hour), ackBy, ackBy.Add(-time.Hour),
		[]networkorder.Line{line}, state, local)
	if outcome != "" {
		o.RestoreHold(outcome, ackBy)
	}
	return o
}

// ListUnreleasedHolds matches the Postgres query: committed orders whose hold
// is open, oldest acknowledgement deadline first, ties by ref, at most limit.
func TestNetworkOrderRepo_ListUnreleasedHoldsIsCommittedOpenHoldsOldestFirst(t *testing.T) {
	repo := memory.NewNetworkOrderRepo()
	base := time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)
	ctx := context.Background()

	for _, o := range []*networkorder.NetworkOrder{
		committedHold(t, "po-confirmed-late", networkorder.StateConfirmed, base.Add(2*time.Hour), "ord-1", ""),
		committedHold(t, "po-ack-b", networkorder.StateAcknowledged, base, "ord-2", ""),
		committedHold(t, "po-ack-a", networkorder.StateAcknowledged, base, "ord-3", ""),
		committedHold(t, "po-ack-released", networkorder.StateAcknowledged, base, "ord-4", networkorder.HoldReleased),
		committedHold(t, "po-ack-no-hold", networkorder.StateAcknowledged, base, "", ""),
		committedHold(t, "po-new", networkorder.StateNew, base, "ord-5", ""),
		committedHold(t, "po-rejected", networkorder.StateRejected, base, "ord-6", ""),
		committedHold(t, "po-submitted", networkorder.StateSubmitted, base, "ord-7", ""),
	} {
		if err := repo.Save(ctx, o); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}

	got, err := repo.ListUnreleasedHolds(ctx, 100)
	if err != nil {
		t.Fatalf("ListUnreleasedHolds: %v", err)
	}
	want := []shared.NetworkRef{"po-ack-a", "po-ack-b", "po-confirmed-late"}
	if len(got) != len(want) {
		t.Fatalf("len = %d, want %d", len(got), len(want))
	}
	for i, ref := range want {
		if got[i].NetworkRef() != ref {
			t.Fatalf("position %d = %s, want %s", i, got[i].NetworkRef(), ref)
		}
	}
	limited, err := repo.ListUnreleasedHolds(ctx, 2)
	if err != nil || len(limited) != 2 || limited[1].NetworkRef() != "po-ack-b" {
		t.Fatalf("limit 2: %v %v, want the first two of the same order", limited, err)
	}
	if none, err := repo.ListUnreleasedHolds(ctx, -1); err != nil || len(none) != 0 {
		t.Fatalf("negative limit: %v %v, want nothing", none, err)
	}
}

// A failed release moves a hold behind every hold never attempted, and the
// least recently failed comes first among the attempted ones (the Postgres
// ORDER BY hold_release_attempted_at NULLS FIRST, acknowledge_by, network_ref).
func TestNetworkOrderRepo_ListUnreleasedHoldsPutsFailedAttemptsLast(t *testing.T) {
	repo := memory.NewNetworkOrderRepo()
	base := time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)
	ctx := context.Background()
	oldest := committedHold(t, "po-oldest-failed-late", networkorder.StateAcknowledged, base.Add(-3*time.Hour), "ord-1", "")
	older := committedHold(t, "po-older-failed-early", networkorder.StateAcknowledged, base.Add(-2*time.Hour), "ord-2", "")
	fresh := committedHold(t, "po-fresh", networkorder.StateAcknowledged, base, "ord-3", "")
	oldest.RestoreHoldReleaseAttempt(base.Add(2 * time.Hour))
	older.RestoreHoldReleaseAttempt(base.Add(time.Hour))
	for _, o := range []*networkorder.NetworkOrder{oldest, older, fresh} {
		if err := repo.Save(ctx, o); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}
	got, err := repo.ListUnreleasedHolds(ctx, 10)
	if err != nil {
		t.Fatalf("ListUnreleasedHolds: %v", err)
	}
	want := []shared.NetworkRef{"po-fresh", "po-older-failed-early", "po-oldest-failed-late"}
	for i, ref := range want {
		if i >= len(got) || got[i].NetworkRef() != ref {
			t.Fatalf("order = %v, want %v", got, want)
		}
	}
}
