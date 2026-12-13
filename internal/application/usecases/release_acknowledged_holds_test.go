package usecases_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/memory"
	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/ordermanagement"
	"github.com/claudioed/network-fulfillment/internal/application/contract"
	"github.com/claudioed/network-fulfillment/internal/application/ports"
	"github.com/claudioed/network-fulfillment/internal/application/usecases"
	"github.com/claudioed/network-fulfillment/internal/domain/networkorder"
	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

// ADR 0039: the release of a committed order's hold is retried until
// order-management confirms it. These tests drive the pass with a fake
// order-management port that may only release.

type releasePlanner struct {
	released   []shared.LocalOrderId
	releaseErr error
	other      []string
}

func (p *releasePlanner) RaiseHeldOrder(context.Context, contract.HeldOrderRequest) (contract.HeldOrderResult, error) {
	p.other = append(p.other, "raise")
	return contract.HeldOrderResult{}, errors.New("the release pass must never raise a hold")
}

func (p *releasePlanner) ReleaseHeldOrder(_ context.Context, id shared.LocalOrderId) error {
	p.released = append(p.released, id)
	return p.releaseErr
}

func (p *releasePlanner) CancelHeldOrder(context.Context, shared.LocalOrderId) error {
	p.other = append(p.other, "cancel")
	return errors.New("the release pass must never cancel a hold")
}

type releaseMetrics struct{ outcomes []contract.HoldReleaseOutcome }

func (m *releaseMetrics) Released(_ context.Context, outcome contract.HoldReleaseOutcome) {
	m.outcomes = append(m.outcomes, outcome)
}

type releaseFx struct {
	orders  *memory.NetworkOrderRepo
	planner *releasePlanner
	metrics *releaseMetrics
}

func newReleaseFx() *releaseFx {
	return &releaseFx{orders: memory.NewNetworkOrderRepo(), planner: &releasePlanner{}, metrics: &releaseMetrics{}}
}

func (f *releaseFx) uc(limit int) *usecases.ReleaseAcknowledgedHolds {
	return &usecases.ReleaseAcknowledgedHolds{
		Orders:     f.orders,
		Planner:    f.planner,
		Clock:      fixedClock{t: now()},
		UnitOfWork: &recordingUnitOfWork{},
		Metrics:    f.metrics,
		Limit:      limit,
	}
}

func (f *releaseFx) seed(t *testing.T, ref shared.NetworkRef, state networkorder.State, id string, ackBy time.Time) {
	t.Helper()
	var local *shared.LocalOrderId
	if id != "" {
		l := shared.LocalOrderId(id)
		local = &l
	}
	o := networkorder.Rehydrate(ref, "site-1", now().Add(48*time.Hour), ackBy, ackBy.Add(-networkorder.AcknowledgementWindow),
		[]networkorder.Line{mustLine(t)}, state, local)
	if err := f.orders.Save(context.Background(), o); err != nil {
		t.Fatalf("seed Save: %v", err)
	}
}

func (f *releaseFx) outcome(t *testing.T, ref shared.NetworkRef) networkorder.HoldOutcome {
	t.Helper()
	o, err := f.orders.FindByRef(context.Background(), ref)
	if err != nil || o == nil {
		t.Fatalf("FindByRef(%s) = %v, %v", ref, o, err)
	}
	return o.HoldOutcome()
}

func TestReleaseAcknowledgedHolds_ReleasesACommittedOpenHoldAndRecordsIt(t *testing.T) {
	for _, state := range []networkorder.State{networkorder.StateAcknowledged, networkorder.StateConfirmed} {
		t.Run(string(state), func(t *testing.T) {
			f := newReleaseFx()
			f.seed(t, "po-1", state, "ord-1", now())

			res, err := f.uc(100).Execute(context.Background())
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if res.Examined != 1 || res.Released != 1 || res.Failed != 0 || res.Terminal != 0 {
				t.Fatalf("result = %+v, want Released=1", res)
			}
			if got := f.outcome(t, "po-1"); got != networkorder.HoldReleased {
				t.Fatalf("outcome = %q, want RELEASED", got)
			}
			if len(f.planner.released) != 1 || f.planner.released[0] != "ord-1" || len(f.planner.other) != 0 {
				t.Fatalf("planner released=%v other=%v, want one release of ord-1", f.planner.released, f.planner.other)
			}
			if len(f.metrics.outcomes) != 1 || f.metrics.outcomes[0] != contract.HoldReleaseReleased {
				t.Fatalf("metrics = %v, want [released]", f.metrics.outcomes)
			}
			f.expectNoOpPass(t)
		})
	}
}

// expectNoOpPass runs a second pass that must find nothing left to release.
func (f *releaseFx) expectNoOpPass(t *testing.T) {
	t.Helper()
	res, err := f.uc(100).Execute(context.Background())
	if err != nil || res.Examined != 0 || len(f.planner.released) != 1 {
		t.Fatalf("second pass: res=%+v err=%v releases=%d, want a no-op", res, err, len(f.planner.released))
	}
}

// Anything order-management did not answer with a verdict stays open and is
// retried on the next pass, under the same Idempotency-Key (the adapter
// derives it from the local order id, so the retry replays a lost 2xx).
func TestReleaseAcknowledgedHolds_RetryableAnswersStayOpenAndTheNextPassReleases(t *testing.T) {
	failures := map[string]error{
		"5xx":             errors.New("order-management POST /orders/ord-1/releases: status 503"),
		"timeout":         fmt.Errorf("Post: %w", context.DeadlineExceeded),
		"open breaker":    fmt.Errorf("%w: gobreaker: circuit breaker is open", ordermanagement.ErrCircuitOpen),
		"retryable 409":   &ordermanagement.RefusalError{Status: 409, Problem: "concurrent-modification", Released: true},
		"unknown refusal": &ordermanagement.RefusalError{Status: 422, Problem: "a-slug-nobody-declared"},
	}
	for name, releaseErr := range failures {
		t.Run(name, func(t *testing.T) {
			f := newReleaseFx()
			f.seed(t, "po-1", networkorder.StateAcknowledged, "ord-1", now())
			f.planner.releaseErr = releaseErr

			res, err := f.uc(100).Execute(context.Background())
			if err != nil {
				t.Fatalf("one failing hold must not fail the pass: %v", err)
			}
			if res.Failed != 1 || res.Released != 0 || res.Terminal != 0 {
				t.Fatalf("result = %+v, want Failed=1", res)
			}
			if got := f.outcome(t, "po-1"); got != "" {
				t.Fatalf("outcome = %q, want the hold left open", got)
			}

			f.planner.releaseErr = nil
			res, err = f.uc(100).Execute(context.Background())
			if err != nil || res.Released != 1 || f.outcome(t, "po-1") != networkorder.HoldReleased {
				t.Fatalf("retry: res=%+v err=%v, want the hold RELEASED", res, err)
			}
			want := []contract.HoldReleaseOutcome{contract.HoldReleaseFailed, contract.HoldReleaseReleased}
			if len(f.metrics.outcomes) != 2 || f.metrics.outcomes[0] != want[0] || f.metrics.outcomes[1] != want[1] {
				t.Fatalf("metrics = %v, want %v", f.metrics.outcomes, want)
			}
		})
	}
}

// order-not-found and order-not-held never turn into a release: they are
// settled so they are never retried, and the hold is never cancelled.
func TestReleaseAcknowledgedHolds_TerminalAnswersAreSettledNeverCancelledNeverRetried(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want networkorder.HoldOutcome
	}{
		{"order-not-found: the hold is gone", fmt.Errorf("%w: status 404", contract.ErrHeldOrderNotFound), networkorder.HoldCancelled},
		{"order-not-held: nothing to release on demand", fmt.Errorf("%w: status 409", contract.ErrHeldOrderNotHeld), networkorder.HoldAlreadyReleased},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newReleaseFx()
			f.seed(t, "po-1", networkorder.StateAcknowledged, "ord-1", now())
			f.planner.releaseErr = tc.err

			res, err := f.uc(100).Execute(context.Background())
			if err != nil || res.Terminal != 1 || res.Released != 0 || res.Failed != 0 {
				t.Fatalf("res=%+v err=%v, want Terminal=1", res, err)
			}
			if got := f.outcome(t, "po-1"); got != tc.want {
				t.Fatalf("outcome = %q, want %q", got, tc.want)
			}
			if len(f.planner.other) != 0 {
				t.Fatalf("planner other calls = %v, want none (never cancelled)", f.planner.other)
			}
			if len(f.metrics.outcomes) != 1 || f.metrics.outcomes[0] != contract.HoldReleaseTerminal {
				t.Fatalf("metrics = %v, want [terminal]", f.metrics.outcomes)
			}
			if res, _ := f.uc(100).Execute(context.Background()); res.Examined != 0 || len(f.planner.released) != 1 {
				t.Fatalf("second pass res=%+v releases=%d, want it never retried", res, len(f.planner.released))
			}
		})
	}
}

func TestReleaseAcknowledgedHolds_NeverReleasesAnUncommittedOrder(t *testing.T) {
	f := newReleaseFx()
	f.seed(t, "po-new", networkorder.StateNew, "ord-a", now())
	f.seed(t, "po-submitted", networkorder.StateSubmitted, "ord-b", now())
	f.seed(t, "po-rejected", networkorder.StateRejected, "ord-c", now())
	f.seed(t, "po-ack-no-hold", networkorder.StateAcknowledged, "", now())

	res, err := f.uc(100).Execute(context.Background())
	if err != nil || res.Examined != 0 || len(f.planner.released) != 0 {
		t.Fatalf("res=%+v err=%v releases=%v, want nothing released", res, err, f.planner.released)
	}
}

// The first pass after the upgrade finds every committed row that predates
// the RELEASED outcome. The burst goes through the breaker shared with every
// other call to order-management, so each pass is capped.
func TestReleaseAcknowledgedHolds_EachPassIsCappedOldestFirst(t *testing.T) {
	f := newReleaseFx()
	f.seed(t, "po-3", networkorder.StateAcknowledged, "ord-3", now().Add(3*time.Hour))
	f.seed(t, "po-1", networkorder.StateAcknowledged, "ord-1", now().Add(time.Hour))
	f.seed(t, "po-2", networkorder.StateConfirmed, "ord-2", now().Add(2*time.Hour))

	res, err := f.uc(2).Execute(context.Background())
	if err != nil || res.Examined != 2 || res.Released != 2 {
		t.Fatalf("res=%+v err=%v, want two released", res, err)
	}
	if f.planner.released[0] != "ord-1" || f.planner.released[1] != "ord-2" {
		t.Fatalf("released = %v, want the two oldest deadlines first", f.planner.released)
	}
	if res, _ := f.uc(2).Execute(context.Background()); res.Released != 1 || f.planner.released[2] != "ord-3" {
		t.Fatalf("second pass res=%+v released=%v, want the rest", res, f.planner.released)
	}
}

func TestReleaseAcknowledgedHolds_ZeroLimitUsesTheDefault(t *testing.T) {
	f := newReleaseFx()
	f.seed(t, "po-1", networkorder.StateAcknowledged, "ord-1", now())
	if res, err := f.uc(0).Execute(context.Background()); err != nil || res.Released != 1 {
		t.Fatalf("res=%+v err=%v, want the default cap to release the order", res, err)
	}
	if usecases.DefaultHoldReleaseBatch != 100 {
		t.Fatalf("DefaultHoldReleaseBatch = %d, want 100", usecases.DefaultHoldReleaseBatch)
	}
}

// A version conflict on the settle is retried on a fresh load; the release is
// repeated, which order-management replays under the same key.
func TestReleaseAcknowledgedHolds_RetriesTheSettleOnVersionConflict(t *testing.T) {
	f := newReleaseFx()
	f.seed(t, "po-race", networkorder.StateAcknowledged, "ord-1", now())
	repo := &rowSimulatingRepo{NetworkOrderRepo: f.orders, ref: "po-race", conflicts: 1}
	uc := f.uc(100)
	uc.Orders = repo

	res, err := uc.Execute(context.Background())
	if err != nil || res.Released != 1 {
		t.Fatalf("res=%+v err=%v, want Released=1 after the retry", res, err)
	}
	if repo.saves != 2 || f.outcome(t, "po-race") != networkorder.HoldReleased {
		t.Fatalf("saves=%d outcome=%q, want 2 saves and RELEASED", repo.saves, f.outcome(t, "po-race"))
	}
}

func TestReleaseAcknowledgedHolds_SaveFailureCountsFailedAndLeavesTheHoldOpen(t *testing.T) {
	f := newReleaseFx()
	f.seed(t, "po-1", networkorder.StateAcknowledged, "ord-1", now())
	uc := f.uc(100)
	uc.Orders = &saveFailingHoldRepo{NetworkOrderRepo: f.orders}

	res, err := uc.Execute(context.Background())
	if err != nil || res.Failed != 1 || res.Released != 0 {
		t.Fatalf("res=%+v err=%v, want Failed=1: the release was not recorded", res, err)
	}
}

type unreleasedListFailingRepo struct{ ports.NetworkOrderRepo }

func (r *unreleasedListFailingRepo) ListUnreleasedHolds(context.Context, int) ([]*networkorder.NetworkOrder, error) {
	return nil, errBoom
}

func TestReleaseAcknowledgedHolds_ListFailureIsReturned(t *testing.T) {
	f := newReleaseFx()
	uc := f.uc(100)
	uc.Orders = &unreleasedListFailingRepo{NetworkOrderRepo: f.orders}
	if _, err := uc.Execute(context.Background()); !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want errBoom", err)
	}
}

// stuckPlanner fails the release of the ids in stuck on every attempt (a
// per-order refusal such as promise-date-not-set or insufficient-stock, or a
// FINAL one the pass does not treat as terminal) and releases every other id.
type stuckPlanner struct {
	releasePlanner
	stuck map[shared.LocalOrderId]bool
}

func (p *stuckPlanner) ReleaseHeldOrder(_ context.Context, id shared.LocalOrderId) error {
	p.released = append(p.released, id)
	if p.stuck[id] {
		return errors.New("409 promise-date-not-set: released, a retry under the same key may pass")
	}
	return nil
}

// A hold whose release fails on every attempt must not keep the head of the
// list: with Limit=1 and one stuck older hold, a newer releasable hold is still
// released within a few passes.
func TestReleaseAcknowledgedHolds_AStuckOlderHoldDoesNotStarveNewerOnes(t *testing.T) {
	f := newReleaseFx()
	pl := &stuckPlanner{stuck: map[shared.LocalOrderId]bool{"ord-old": true}}
	f.seed(t, "po-old", networkorder.StateAcknowledged, "ord-old", now().Add(-2*time.Hour))
	f.seed(t, "po-new", networkorder.StateAcknowledged, "ord-new", now())
	uc := f.uc(1)
	uc.Planner = pl
	for i := 0; i < 10; i++ {
		if _, err := uc.Execute(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.outcome(t, "po-new"); got != networkorder.HoldReleased {
		t.Fatalf("after 10 passes po-new outcome=%q attempts=%v: a stuck older hold starves every newer one", got, pl.released)
	}
	if got := f.outcome(t, "po-old"); got != "" {
		t.Fatalf("po-old outcome=%q, want still open", got)
	}
}

// Two writers (replicas, or the reconcile and the pass) release the same hold:
// the one that finds it already settled on its fresh load recorded nothing, so
// it counts nothing as released.
func TestReleaseAcknowledgedHolds_AHoldAnotherWriterSettledIsNotCountedReleased(t *testing.T) {
	f := newReleaseFx()
	f.seed(t, "po-1", networkorder.StateAcknowledged, "ord-1", now())
	// The second writer listed it before the first settled: its own,
	// independently loaded copy.
	l := shared.LocalOrderId("ord-1")
	stale := []*networkorder.NetworkOrder{networkorder.Rehydrate("po-1", "site-1", now().Add(48*time.Hour), now(), now().Add(-networkorder.AcknowledgementWindow),
		[]networkorder.Line{mustLine(t)}, networkorder.StateAcknowledged, &l)}
	if _, err := f.uc(10).Execute(context.Background()); err != nil {
		t.Fatal(err)
	}
	second := f.uc(10)
	second.Orders = staleListRepo{f.orders, stale}
	res, err := second.Execute(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// Exactly one sample, the first writer's: the second writer recorded
	// nothing, so it emits no sample under any outcome label.
	if len(f.metrics.outcomes) != 1 || f.metrics.outcomes[0] != contract.HoldReleaseReleased {
		t.Fatalf("counter samples = %v, want exactly [released] for one settled hold", f.metrics.outcomes)
	}
	if res.Released != 0 || res.Failed != 0 || res.Terminal != 0 {
		t.Fatalf("second writer's result %+v, want nothing counted", res)
	}
	if got := f.outcome(t, "po-1"); got != networkorder.HoldReleased {
		t.Fatalf("outcome = %q, want RELEASED", got)
	}
}

type staleListRepo struct {
	*memory.NetworkOrderRepo
	stale []*networkorder.NetworkOrder
}

func (r staleListRepo) ListUnreleasedHolds(context.Context, int) ([]*networkorder.NetworkOrder, error) {
	return r.stale, nil
}
