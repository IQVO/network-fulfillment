package usecases

import (
	"context"
	"log/slog"

	"github.com/claudioed/network-fulfillment/internal/application/contract"
	"github.com/claudioed/network-fulfillment/internal/application/ports"
)

// DefaultHoldReleaseBatch caps one pass of ReleaseAcknowledgedHolds when Limit
// is not set.
const DefaultHoldReleaseBatch = 100

// MaxHoldReleaseBatch is the largest cap HOLD_RELEASE_BATCH may set: the cap
// is what keeps the release burst off the breaker shared with every other
// order-management call, so an operator cannot lift it off entirely.
const MaxHoldReleaseBatch = 1000

// ReleaseAcknowledgedHolds retries the release of every committed order's hold
// that is still open (ADR 0039, amending ADR 0024).
//
// ReconcileSubmittedOrders saves the order ACKNOWLEDGED, then releases its
// hold. When that release fails the order is no longer SUBMITTED, and the
// orphaned-hold sweep never selects a committed order (cancelling it would
// contradict the acknowledgement). This pass is what finds it again: it lists
// the ACKNOWLEDGED and CONFIRMED orders whose hold has no outcome
// (NetworkOrder.ReleasePending) and releases them through the same
// ReleaseHeldOrder, classified by holdReleaser.
//
// Each pass is capped at Limit (cmd/netfulfil clamps HOLD_RELEASE_BATCH to
// MaxHoldReleaseBatch). It takes the holds never attempted first, then the
// least recently failed ones (a failed release stamps its attempt), each group
// oldest acknowledgement deadline first, ties by ref, so a hold that is refused
// on every attempt rotates behind the others instead of starving them. The
// first pass after the upgrade finds every committed row that predates the
// RELEASED outcome; order-management replays those releases, but the burst goes
// through the breaker shared with every other call to it. One bad order never
// aborts the pass. Like the sweeps it is independent of the other passes.
type ReleaseAcknowledgedHolds struct {
	Orders  ports.NetworkOrderRepo
	Planner ports.FulfillmentPlanner
	Clock   ports.Clock
	// UnitOfWork brackets the Save. Optional (in-memory dev mode).
	UnitOfWork ports.UnitOfWork
	// Metrics counts each hold's outcome. Optional.
	Metrics ports.HoldReleaseMetrics
	// Logger reports the failed and terminal releases. Optional.
	Logger *slog.Logger
	// Limit is the most holds one pass releases; 0 or less means
	// DefaultHoldReleaseBatch.
	Limit int
}

// ReleaseAcknowledgedHoldsResult reports what one pass did.
type ReleaseAcknowledgedHoldsResult struct {
	Examined int
	Released int
	Failed   int
	Terminal int
}

func (uc *ReleaseAcknowledgedHolds) Execute(ctx context.Context) (ReleaseAcknowledgedHoldsResult, error) {
	limit := uc.Limit
	if limit <= 0 {
		limit = DefaultHoldReleaseBatch
	}
	pending, err := uc.Orders.ListUnreleasedHolds(ctx, limit)
	if err != nil {
		return ReleaseAcknowledgedHoldsResult{}, err
	}
	releaser := holdReleaser{
		Orders: uc.Orders, Planner: uc.Planner, Clock: uc.Clock,
		UnitOfWork: uc.UnitOfWork, Metrics: uc.Metrics, Logger: uc.Logger,
	}
	res := ReleaseAcknowledgedHoldsResult{Examined: len(pending)}
	for _, o := range pending {
		if !o.ReleasePending() {
			continue
		}
		outcome := releaser.release(ctx, o.NetworkRef(), *o.LocalOrderId())
		if outcome == contract.HoldReleaseReleased {
			res.Released++
		}
		if outcome == contract.HoldReleaseFailed {
			res.Failed++
		}
		if outcome == contract.HoldReleaseTerminal {
			res.Terminal++
		}
	}
	return res, nil
}
