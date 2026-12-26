package usecases

import (
	"context"
	"errors"
	"log/slog"

	"github.com/claudioed/network-fulfillment/internal/application/errdesc"

	"github.com/claudioed/network-fulfillment/internal/application/contract"
	"github.com/claudioed/network-fulfillment/internal/application/ports"
	"github.com/claudioed/network-fulfillment/internal/domain/networkorder"
	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

// holdReleaser releases the hold of a committed order and records how that
// ended (ADR 0039). ReconcileSubmittedOrders runs it right after the
// acknowledgement commits; ReleaseAcknowledgedHolds runs it for every hold that
// is still open later. Both go through the same ReleaseHeldOrder, so the
// adapter's Idempotency-Key (netful-release-<localOrderId>) makes a repeat
// replay the first answer.
//
// order-management's answer decides:
//   - 2xx: record RELEASED.
//   - order-not-found: the hold is gone; record CANCELLED (the outcome that
//     already means "order-management no longer has it"). Nothing is cancelled.
//   - order-not-held: the order was not raised held, its lines release at
//     allocation; record ALREADY_RELEASED. Nothing is cancelled.
//   - anything else (5xx, timeout, open breaker, any other refusal): leave the
//     hold open for the next pass.
type holdReleaser struct {
	Orders     ports.NetworkOrderRepo
	Planner    ports.FulfillmentPlanner
	Clock      ports.Clock
	UnitOfWork ports.UnitOfWork
	Metrics    ports.HoldReleaseMetrics
	Logger     *slog.Logger
}

// holdSettledElsewhere is the answer of a settle that found the hold already
// settled by another writer (a second replica's pass, or the reconcile racing
// the pass). This writer recorded nothing, so it is neither counted in the
// metric nor in a pass's result. It never leaves this package.
const holdSettledElsewhere contract.HoldReleaseOutcome = "settled_elsewhere"

func (r holdReleaser) release(ctx context.Context, ref shared.NetworkRef, local shared.LocalOrderId) contract.HoldReleaseOutcome {
	outcome := r.releaseOnce(ctx, ref, local)
	if r.Metrics != nil && outcome != holdSettledElsewhere {
		r.Metrics.Released(ctx, outcome)
	}
	return outcome
}

func (r holdReleaser) releaseOnce(ctx context.Context, ref shared.NetworkRef, local shared.LocalOrderId) contract.HoldReleaseOutcome {
	err := r.Planner.ReleaseHeldOrder(ctx, local)
	if err == nil {
		return r.settle(ctx, ref, networkorder.HoldReleased, contract.HoldReleaseReleased)
	}
	if errors.Is(err, contract.ErrHeldOrderNotFound) {
		r.logger().ErrorContext(ctx, "held order release refused: order-management does not know the order; recorded, never retried",
			"networkRef", string(ref), "localOrderId", string(local), "err", errdesc.Log(err))
		return r.settle(ctx, ref, networkorder.HoldCancelled, contract.HoldReleaseTerminal)
	}
	if errors.Is(err, contract.ErrHeldOrderNotHeld) {
		r.logger().ErrorContext(ctx, "held order release refused: the order was not held at intake; recorded, never retried",
			"networkRef", string(ref), "localOrderId", string(local), "err", errdesc.Log(err))
		return r.settle(ctx, ref, networkorder.HoldAlreadyReleased, contract.HoldReleaseTerminal)
	}
	r.logger().WarnContext(ctx, "held order release failed; the release pass retries it",
		"networkRef", string(ref), "localOrderId", string(local), "err", errdesc.Log(err))
	r.noteFailedRelease(ctx, ref)
	return contract.HoldReleaseFailed
}

// noteFailedRelease stamps the failed attempt on a fresh load, retrying on a
// version conflict, so the next pass takes the holds not attempted yet (or
// attempted longest ago) first and a hold that keeps failing cannot starve the
// rest. A hold another writer settled meanwhile is left as it is. A failed
// stamp is only logged: the release is still failed and retried either way.
func (r holdReleaser) noteFailedRelease(ctx context.Context, ref shared.NetworkRef) {
	err := withVersionRetry(func() error {
		o, err := r.Orders.FindByRef(ctx, ref)
		if err != nil || o == nil || !o.ReleasePending() {
			return err
		}
		if err := o.NoteFailedRelease(r.Clock.Now()); err != nil {
			return err
		}
		return atomically(ctx, r.UnitOfWork, func(ctx context.Context) error {
			return r.Orders.Save(ctx, o)
		})
	})
	if err != nil {
		r.logger().WarnContext(ctx, "failed release not recorded; the hold keeps its place in the release pass",
			"networkRef", string(ref), "err", errdesc.Log(err))
	}
}

// settle records the outcome on a fresh load, retrying on a version conflict.
// An order whose hold another writer already settled is left as it is, and
// the answer is holdSettledElsewhere: this writer recorded nothing.
func (r holdReleaser) settle(ctx context.Context, ref shared.NetworkRef, hold networkorder.HoldOutcome, done contract.HoldReleaseOutcome) contract.HoldReleaseOutcome {
	settledElsewhere := false
	err := withVersionRetry(func() error {
		settledElsewhere = false
		o, err := r.Orders.FindByRef(ctx, ref)
		if err != nil || o == nil {
			return err
		}
		if !o.ReleasePending() {
			settledElsewhere = true
			return nil
		}
		if err := o.SettleHold(hold, r.Clock.Now()); err != nil {
			return err
		}
		return atomically(ctx, r.UnitOfWork, func(ctx context.Context) error {
			return r.Orders.Save(ctx, o)
		})
	})
	if err != nil {
		r.logger().WarnContext(ctx, "held order release answered but not recorded; the release pass retries it",
			"networkRef", string(ref), "outcome", string(hold), "err", errdesc.Log(err))
		return contract.HoldReleaseFailed
	}
	if settledElsewhere {
		return holdSettledElsewhere
	}
	return done
}

func (r holdReleaser) logger() *slog.Logger {
	if r.Logger != nil {
		return r.Logger
	}
	return slog.Default()
}
