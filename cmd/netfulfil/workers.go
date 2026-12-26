package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/claudioed/network-fulfillment/internal/application/errdesc"

	"github.com/claudioed/network-fulfillment/internal/application/usecases"
)

// The background tickers driven by serve(). Each mirrors the same shape:
// tick, execute, log. (runRecompute lives with the capability-offer
// wiring in capability.go.)

// runSweep drives the acknowledgement-deadline sweep on a ticker. It
// only ever REPORTS a deadline at risk (ADR 0001 §6) — runRejectOverdue
// below is the separate path that frees the held inventory.
func runSweep(get envFunc, ctx context.Context, sweep *usecases.SweepAcknowledgementDeadlines, logger *slog.Logger) {
	ticker := time.NewTicker(sweepInterval(get))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			res, err := sweep.Execute(ctx)
			if err != nil {
				logger.ErrorContext(ctx, "acknowledgement sweep failed", "err", errdesc.Log(err))
				continue
			}
			logSweepResult(logger, res)
		}
	}
}

// runRejectOverdue drives the actual rejection of orders whose
// acknowledgement window has closed unanswered, on its own ticker and
// its own code path from runSweep above (ADR 0001 §6: the sweep never
// mutates the aggregate; this is the separate path that does, with its
// own audit trail). An unanswered order holds real inventory
// reservations, so this is what keeps a missed SLA from quietly becoming
// permanently unsellable stock.
func runRejectOverdue(get envFunc, ctx context.Context, rejectOverdue *usecases.RejectOverdueOrders, logger *slog.Logger) {
	ticker := time.NewTicker(sweepInterval(get))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			res, err := rejectOverdue.Execute(ctx)
			if err != nil {
				logger.ErrorContext(ctx, "overdue-order rejection failed", "err", errdesc.Log(err))
				continue
			}
			if res.Rejected > 0 {
				logger.WarnContext(ctx, "overdue orders rejected", "examined", res.Examined, "rejected", res.Rejected)
			}
		}
	}
}

// runSweepOrphanedHolds drives the orphaned-hold sweep (ADR 0024) on the same
// SWEEP_INTERVAL as the two passes above: it frees the order-management hold
// of an order nobody decided once acknowledgeBy plus ORPHAN_HOLD_GRACE has
// passed. A failed cancel is counted and retried on the next tick.
func runSweepOrphanedHolds(get envFunc, ctx context.Context, sweep *usecases.SweepOrphanedHolds, logger *slog.Logger) {
	ticker := time.NewTicker(sweepInterval(get))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			res, err := sweep.Execute(ctx)
			if err != nil {
				logger.ErrorContext(ctx, "orphaned-hold sweep failed", "err", errdesc.Log(err))
				continue
			}
			if res.Cancelled > 0 || res.AlreadyReleased > 0 || res.Failed > 0 {
				logger.WarnContext(ctx, "orphaned holds swept", "examined", res.Examined,
					"cancelled", res.Cancelled, "alreadyReleased", res.AlreadyReleased, "failed", res.Failed)
			}
		}
	}
}

// runReconcile drives the submitted-order reconciliation pass (ADR 0001
// §5) on its own ticker, reusing POLL_INTERVAL as the cadence: a
// submission is meaningless to re-check faster than new demand can even
// arrive, and this keeps the knob surface small rather than adding a
// third interval env var for a v1.
func runReconcile(get envFunc, ctx context.Context, reconcile *usecases.ReconcileSubmittedOrders, logger *slog.Logger) {
	ticker := time.NewTicker(pollInterval(get))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			res, err := reconcile.Execute(ctx)
			if err != nil {
				logger.ErrorContext(ctx, "submitted-order reconciliation failed", "err", errdesc.Log(err))
				continue
			}
			if res.Confirmed > 0 || res.Failed > 0 {
				logger.InfoContext(ctx, "submitted orders reconciled", "examined", res.Examined, "confirmed", res.Confirmed, "failed", res.Failed, "pending", res.Pending)
			}
		}
	}
}

// runReleaseHolds drives the pass that retries the release of a committed
// order's hold (ADR 0039) on POLL_INTERVAL, like runReconcile: the reconcile
// pass is what commits an order and makes its first release attempt, so this
// is its retry at the same cadence. It is always on; each pass releases at most
// HOLD_RELEASE_BATCH holds.
func runReleaseHolds(get envFunc, ctx context.Context, releaseHolds *usecases.ReleaseAcknowledgedHolds, logger *slog.Logger) {
	ticker := time.NewTicker(pollInterval(get))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			res, err := releaseHolds.Execute(ctx)
			if err != nil {
				logger.ErrorContext(ctx, "held-order release pass failed", "err", errdesc.Log(err))
				continue
			}
			if res.Released > 0 || res.Failed > 0 || res.Terminal > 0 {
				logger.InfoContext(ctx, "held orders released", "examined", res.Examined, "released", res.Released, "failed", res.Failed, "terminal", res.Terminal)
			}
		}
	}
}

// runConfirmPending drives the pass that confirms the shipments noted before
// their order was ACKNOWLEDGED (ADR 0014 addendum D7), on POLL_INTERVAL like
// runReconcile: the reconcile pass is what makes such an order confirmable, so
// there is nothing to gain by looking faster, and no new knob is added. It is
// always on. A failed order is counted and tried again on the next tick.
func runConfirmPending(get envFunc, ctx context.Context, confirmPending *usecases.ConfirmPendingShipments, logger *slog.Logger) {
	ticker := time.NewTicker(pollInterval(get))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			res, err := confirmPending.Execute(ctx)
			if err != nil {
				logger.ErrorContext(ctx, "pending shipment confirmation failed", "err", errdesc.Log(err))
				continue
			}
			if res.Confirmed > 0 || res.Dropped > 0 || res.Failed > 0 {
				logger.InfoContext(ctx, "pending shipments settled", "examined", res.Examined, "confirmed", res.Confirmed, "dropped", res.Dropped, "failed", res.Failed)
			}
		}
	}
}

// logSweepResult reports one acknowledgement sweep pass (ADR 0040): WARN only
// when an order is past acknowledgeBy (the SLA was missed), INFO for orders
// still inside the window but within the warning lead, nothing otherwise.
func logSweepResult(logger *slog.Logger, res usecases.SweepResult) {
	if res.Overdue > 0 {
		logger.Warn("acknowledgement deadlines missed", "examined", res.Examined, "overdue", res.Overdue)
	}
	if res.Approaching > 0 {
		logger.Info("acknowledgement deadlines approaching", "examined", res.Examined, "approaching", res.Approaching)
	}
}
