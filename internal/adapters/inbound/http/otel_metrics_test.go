package http

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// durationDataPoints returns the http.server.request.duration histogram's
// data points (nil when the metric was not recorded at all).
func durationDataPoints(rm metricdata.ResourceMetrics) []metricdata.HistogramDataPoint[float64] {
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "http.server.request.duration" {
				continue
			}
			if h, ok := m.Data.(metricdata.Histogram[float64]); ok {
				return h.DataPoints
			}
		}
	}
	return nil
}

// The Grafana per-context dashboard (warehouse-infra
// scripts/gen-context-dashboards.py) reads
// http_server_request_duration_seconds_* by route. This pins that Routes()
// records http.server.request.duration with the chi route pattern as
// http.route (via otelchi, ADR-0013 Tier 1 item 2), so those panels are not
// silently empty again -- while the kubelet's /healthz probe (hit every few
// seconds per pod) stays out of the histogram.
func TestRoutes_RecordsRequestDurationByRoute(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(prev) })

	srv := (&Server{}).Routes()
	// /readyz on a Server without a wired Readiness answers 200 by design
	// (see TestReadyz_ZeroValueServerAlwaysReady), so no Server dependency is
	// touched; the request flows through the metric middleware with the chi
	// route pattern. /healthz is the kubelet's probe and must not be recorded
	// (but /readyz -- a far rarer call -- still is; only /healthz is excluded).

	for _, path := range []string{"/readyz", "/healthz"} {
		srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	dps := durationDataPoints(rm)
	if len(dps) == 0 {
		t.Fatal("http.server.request.duration was not recorded")
	}
	found := false
	for _, dp := range dps {
		v, ok := dp.Attributes.Value("http.route")
		if !ok {
			continue
		}
		switch v.AsString() {
		case "/healthz":
			t.Fatalf("/healthz probe was recorded into http.server.request.duration: %#v", dps)
		case "/readyz":
			found = true
		}
	}
	if !found {
		t.Fatalf("no data point with http.route=/readyz: http.server.request.duration was not recorded for a real route")
	}
}

// ADR-0013 Tier 1 item 2: otelchimetric.NewServerActiveRequests must also
// be wired (not just NewServerRequestDuration) — both lines are part of
// the Tier 1 contract this repo's sibling services (inventory-storage,
// wes-work-planning) already follow verbatim.
func TestRoutes_RecordsActiveRequests(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(prev) })

	srv := (&Server{}).Routes()
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "http.server.active_requests" {
				return
			}
		}
	}
	t.Fatal("http.server.active_requests was not recorded")
}
