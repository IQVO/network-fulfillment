package telemetry

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/claudioed/network-fulfillment/internal/application/contract"
)

// ADR 0039: network_fulfillment.held_orders.released, unit {hold}, one data
// point per outcome.
func TestHoldReleaseMetrics_CountsEachOutcomeSeparately(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	m := NewHoldReleaseMetrics(provider.Meter("test"))
	ctx := context.Background()
	m.Released(ctx, contract.HoldReleaseReleased)
	m.Released(ctx, contract.HoldReleaseReleased)
	m.Released(ctx, contract.HoldReleaseFailed)
	m.Released(ctx, contract.HoldReleaseTerminal)

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	got := map[string]int64{}
	var unit string
	for _, sm := range rm.ScopeMetrics {
		for _, md := range sm.Metrics {
			if md.Name != "network_fulfillment.held_orders.released" {
				continue
			}
			unit = md.Unit
			sum, ok := md.Data.(metricdata.Sum[int64])
			if !ok || !sum.IsMonotonic {
				t.Fatalf("data is %T, want a monotonic Sum[int64] counter", md.Data)
			}
			for _, dp := range sum.DataPoints {
				v, _ := dp.Attributes.Value(attribute.Key("outcome"))
				got[v.AsString()] = dp.Value
			}
		}
	}
	want := map[string]int64{"released": 2, "failed": 1, "terminal": 1}
	if len(got) != len(want) || got["released"] != 2 || got["failed"] != 1 || got["terminal"] != 1 {
		t.Fatalf("outcomes = %v, want %v", got, want)
	}
	if unit != "{hold}" {
		t.Fatalf("unit = %q, want {hold}", unit)
	}
}

func TestNewHoldReleaseMetrics_NilMeterUsesTheGlobalProvider(t *testing.T) {
	NewHoldReleaseMetrics(nil).Released(context.Background(), contract.HoldReleaseFailed)
}
