package main

import (
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/postgres"
	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/system"
	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/telemetry"
	"github.com/claudioed/network-fulfillment/internal/application/ports"
	"github.com/claudioed/network-fulfillment/internal/application/usecases"
)

// holdReleaseBatch parses HOLD_RELEASE_BATCH (ADR 0039): the most holds one
// pass of ReleaseAcknowledgedHolds releases. Unset, negative or malformed
// yields usecases.DefaultHoldReleaseBatch (the last two with a warning); 0
// also means the default, the use case's own reading of it. A value above
// usecases.MaxHoldReleaseBatch is clamped to it with a warning.
func holdReleaseBatch(get envFunc, logger *slog.Logger) int {
	n := envInt(get, logger, "HOLD_RELEASE_BATCH", usecases.DefaultHoldReleaseBatch)
	if n > usecases.MaxHoldReleaseBatch {
		logger.Warn("HOLD_RELEASE_BATCH above the maximum; clamped",
			"value", n, "max", usecases.MaxHoldReleaseBatch)
		return usecases.MaxHoldReleaseBatch
	}
	return n
}

// wireReleaseHolds builds the pass that retries the release of a committed
// order's hold (ADR 0039). It is always on: an open hold on a committed order
// is inventory the floor never gets, and nothing else looks at it.
func wireReleaseHolds(get envFunc, orders ports.NetworkOrderRepo,
	planner ports.FulfillmentPlanner,
	pool *pgxpool.Pool,
	logger *slog.Logger) *usecases.ReleaseAcknowledgedHolds {
	return &usecases.ReleaseAcknowledgedHolds{
		Orders:     orders,
		Planner:    planner,
		Clock:      system.Clock{},
		UnitOfWork: postgres.NewUnitOfWork(pool),
		Metrics:    telemetry.NewHoldReleaseMetrics(nil),
		Logger:     logger,
		Limit:      holdReleaseBatch(get, logger),
	}
}
