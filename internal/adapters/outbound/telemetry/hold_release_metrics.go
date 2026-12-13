package telemetry

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/claudioed/network-fulfillment/internal/application/contract"
)

// holdReleaseInstrument is the Tier 2 business counter of the release of a
// committed order's hold (ADR 0039), named like the orphaned-hold counter. One
// data point per outcome.
const holdReleaseInstrument = "network_fulfillment.held_orders.released"

// HoldReleaseMetrics implements ports.HoldReleaseMetrics on an OTel counter.
type HoldReleaseMetrics struct {
	released metric.Int64Counter
}

// NewHoldReleaseMetrics builds the counter on meter. A nil meter uses the
// global MeterProvider, exactly like NewOrphanHoldMetrics, and a counter that
// cannot be built degrades to a no-op rather than stopping a release.
func NewHoldReleaseMetrics(meter metric.Meter) *HoldReleaseMetrics {
	if meter == nil {
		meter = otel.Meter("network-fulfillment")
	}
	c, err := meter.Int64Counter(holdReleaseInstrument,
		metric.WithUnit("{hold}"),
		metric.WithDescription("Releases of a committed order's order-management hold, by outcome (released, failed, terminal)."),
	)
	if err != nil {
		c, _ = noop.NewMeterProvider().Meter("network-fulfillment").Int64Counter(holdReleaseInstrument)
	}
	return &HoldReleaseMetrics{released: c}
}

// Released records one release attempt's outcome.
func (m *HoldReleaseMetrics) Released(ctx context.Context, outcome contract.HoldReleaseOutcome) {
	m.released.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", string(outcome))))
}
