package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/network-fulfillment/internal/application/contract"
	"github.com/claudioed/network-fulfillment/internal/application/usecases"
	"github.com/claudioed/network-fulfillment/internal/domain/networkorder"
	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

// Failure paths. These matter more than the happy path: every one of
// them decides whether inventory stays reserved for demand nobody is
// going to fulfil.

type failingRepo struct {
	saveErr error
	listErr error
	findErr error
}

func (r *failingRepo) Save(context.Context, *networkorder.NetworkOrder) error { return r.saveErr }
func (r *failingRepo) FindByRef(context.Context, shared.NetworkRef) (*networkorder.NetworkOrder, error) {
	return nil, r.findErr
}
func (r *failingRepo) FindByLocalOrderId(context.Context, shared.LocalOrderId) (*networkorder.NetworkOrder, error) {
	return nil, r.findErr
}
func (r *failingRepo) ListUnanswered(context.Context) ([]*networkorder.NetworkOrder, error) {
	return nil, r.listErr
}
func (r *failingRepo) ListUnansweredPage(context.Context, *contract.Keyset, int) ([]*networkorder.NetworkOrder, error) {
	return nil, r.listErr
}
func (r *failingRepo) ListSubmitted(context.Context) ([]*networkorder.NetworkOrder, error) {
	return nil, r.listErr
}
func (r *failingRepo) ListAll(context.Context) ([]*networkorder.NetworkOrder, error) {
	return nil, r.listErr
}
func (r *failingRepo) ListOpenHolds(context.Context) ([]*networkorder.NetworkOrder, error) {
	return nil, r.listErr
}
func (r *failingRepo) ListUnreleasedHolds(context.Context, int) ([]*networkorder.NetworkOrder, error) {
	return nil, r.listErr
}
func (r *failingRepo) ListPendingShipments(context.Context, int) ([]*networkorder.NetworkOrder, error) {
	return nil, r.listErr
}

func TestReceive_RepositoryLookupFailureAborts(t *testing.T) {
	f := newFixture(true)
	uc := f.receive()
	uc.Orders = &failingRepo{findErr: errBoom}

	// Aborting is correct: if we cannot tell whether we already answered
	// this order, answering again risks a duplicate acknowledgement.
	if _, err := uc.Execute(context.Background(), demand("po-1", "ASIN-1")); !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want errBoom", err)
	}
	if len(f.planner.calls) != 0 {
		t.Fatalf("planner calls = %v, want none", f.planner.calls)
	}
}

func TestReceive_SaveFailureLeavesNoAcknowledgementOnTheNetwork(t *testing.T) {
	f := newFixture(true)
	uc := f.receive()
	uc.Orders = &failingRepo{saveErr: errBoom}

	if _, err := uc.Execute(context.Background(), demand("po-1", "ASIN-1")); !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want errBoom", err)
	}

	// The ordering rule, asserted: we save BEFORE telling the network,
	// so a crash leaves a recoverable record rather than an
	// acknowledgement the network believes and we have no trace of.
	if _, submitted := f.gateway.Acknowledgement("po-1"); submitted {
		t.Fatal("no acknowledgement may reach the network when the save failed")
	}
	// And nothing was released onto the floor.
	for _, c := range f.planner.calls {
		if c == "release" {
			t.Fatal("nothing may be released when the save failed")
		}
	}
}

func TestReconcile_ReleaseFailureIsReportedButOrderStaysAcknowledged(t *testing.T) {
	f := newFixture(true)
	if _, err := f.receive().Execute(context.Background(), demand("po-1", "ASIN-1")); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	f.planner.releaseErr = errBoom
	metrics := &releaseMetrics{}

	rc := &usecases.ReconcileSubmittedOrders{
		Orders: f.orders, Gateway: f.gateway, Planner: f.planner,
		Events: nopPublisher{}, Clock: fixedClock{t: now()}, Metrics: metrics,
	}
	res, err := rc.Execute(context.Background())
	if err != nil {
		t.Fatalf("reconcile must not abort the whole pass on one release failure: %v", err)
	}
	// The acknowledgement is settled and saved whatever the release did.
	if res.Confirmed != 1 {
		t.Fatalf("result = %+v, want Confirmed=1: the acknowledgement is committed", res)
	}

	// The order is ACKNOWLEDGED with its hold still open, and the failure is
	// counted, not swallowed. What must NOT happen is the order being left
	// SUBMITTED or the hold read as settled.
	o, _ := f.orders.FindByRef(context.Background(), "po-1")
	if o == nil || o.State() != networkorder.StateAcknowledged || !o.ReleasePending() {
		t.Fatalf("order = %v, want ACKNOWLEDGED with the release still pending", o)
	}
	if len(metrics.outcomes) != 1 || metrics.outcomes[0] != contract.HoldReleaseFailed {
		t.Fatalf("metrics = %v, want [failed]", metrics.outcomes)
	}

	// The release pass is what picks it up: once order-management answers,
	// the hold is released and recorded.
	f.planner.releaseErr = nil
	pass := &usecases.ReleaseAcknowledgedHolds{Orders: f.orders, Planner: f.planner, Clock: fixedClock{t: now()}}
	if res, err := pass.Execute(context.Background()); err != nil || res.Released != 1 {
		t.Fatalf("release pass: res=%+v err=%v, want Released=1", res, err)
	}
	o, _ = f.orders.FindByRef(context.Background(), "po-1")
	if o.HoldOutcome() != networkorder.HoldReleased {
		t.Fatalf("outcome = %q, want RELEASED", o.HoldOutcome())
	}
}

func TestReceive_CancelFailureOnRejectionAborts(t *testing.T) {
	f := newFixture(false) // infeasible -> rejection path
	f.planner.cancelErr = errBoom

	_, err := f.receive().Execute(context.Background(), demand("po-1", "ASIN-1"))
	if !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want errBoom", err)
	}

	// Surfacing the error is the whole point: the hold is still in
	// place, so silently telling the network "rejected" would strand
	// that inventory with nothing left to trigger a cleanup.
	if _, submitted := f.gateway.Acknowledgement("po-1"); submitted {
		t.Fatal("no rejection may be submitted while the hold is still in place")
	}
}

func TestRejectOverdue_RepositoryFailureIsReported(t *testing.T) {
	f := newFixture(true)
	rejectOverdue := &usecases.RejectOverdueOrders{
		Orders: &failingRepo{listErr: errBoom}, Planner: f.planner,
		Events: nopPublisher{}, Clock: fixedClock{t: now()},
	}
	if _, err := rejectOverdue.Execute(context.Background()); !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want errBoom", err)
	}
}

func TestRejectOverdue_OneFailingOrderDoesNotAbortThePass(t *testing.T) {
	f := newFixture(true)
	f.planner.cancelErr = errBoom

	// Two overdue orders, both holding inventory. The cancel fails for
	// both, but the pass must still EXAMINE both rather than stopping at
	// the first — the remaining orders are exactly what this use case
	// exists to free.
	for _, ref := range []shared.NetworkRef{"po-a", "po-b"} {
		local := shared.LocalOrderId("ord-" + string(ref))
		stuck := networkorder.Rehydrate(ref, "site-1", now().Add(48*time.Hour),
			now().Add(-time.Hour), now().Add(-25*time.Hour),
			[]networkorder.Line{mustLine(t)}, networkorder.StateNew, &local)
		if err := f.orders.Save(context.Background(), stuck); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}

	rejectOverdue := &usecases.RejectOverdueOrders{
		Orders: f.orders, Planner: f.planner, Events: nopPublisher{},
		Clock: fixedClock{t: now()},
	}
	res, err := rejectOverdue.Execute(context.Background())
	if err != nil {
		t.Fatalf("rejectOverdue must not abort on a single failing order: %v", err)
	}
	if res.Examined != 2 {
		t.Fatalf("examined = %d, want 2", res.Examined)
	}
	if res.Rejected != 0 {
		t.Fatalf("rejected = %d, want 0 — nothing was successfully rejected", res.Rejected)
	}
	if len(f.planner.calls) != 2 {
		t.Fatalf("planner calls = %v, want one cancel attempt per overdue order", f.planner.calls)
	}
}

func TestReceiveUntranslatable_RejectsEmptyRef(t *testing.T) {
	if _, err := networkorder.ReceiveUntranslatable("", "site-1", now(), now()); !errors.Is(err, shared.ErrEmptyNetworkRef) {
		t.Fatalf("err = %v, want ErrEmptyNetworkRef", err)
	}
}
