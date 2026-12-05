// Package http is this context's inbound REST adapter.
//
// It is almost entirely READ-ONLY. Demand enters this context by polling
// the network (ADR 0001 §5) and by nothing else: the network offers us no
// push, so an HTTP intake endpoint would be a second, fictional inbound
// path with no counterpart in production — and the only thing it could
// genuinely be used for is injecting test demand, which the stub
// gateway's file-seeded mode already does honestly.
//
// So most of what is here is observation: what did we tell the network,
// and is the inbound leg alive. Both are questions an operator has during
// an incident and cannot currently answer without reading logs. The one
// exception is POST /network-orders/{networkRef}/shipment-confirmation
// (docs/adr/0014-explicit-shipment-confirmation-endpoint.md): a narrow,
// explicitly-ADR'd write endpoint for a fact this context is TOLD, not
// demand it decides on.
package http

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/riandyrn/otelchi"
	otelchimetric "github.com/riandyrn/otelchi/metric"

	"github.com/claudioed/network-fulfillment/internal/adapters/inbound/poller"
	"github.com/claudioed/network-fulfillment/internal/application/ports"
	"github.com/claudioed/network-fulfillment/internal/application/usecases"
	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

// StatsSource is the poller, seen from here as just its counters. A local
// interface so the server's tests need no real poller, gateway or ticker.
type StatsSource interface {
	Stats() poller.Stats
}

// Server holds this adapter's dependencies.
//
// It takes the repository directly rather than through a read use case:
// every handler here is a pure projection of stored state with no
// orchestration, and a use case per read would be a layer that only
// forwards. Anything that DECIDES something still belongs in usecases.
type Server struct {
	Orders      ports.NetworkOrderRepo
	Poller      StatsSource
	Clock       ports.Clock
	NetworkMode string
	// Readiness backs GET /readyz (ADR 0004 §graceful shutdown). A nil
	// Readiness (the zero value, and every pre-existing caller/test)
	// means /readyz always reports ready — see Readiness's own doc
	// comment.
	Readiness *Readiness
	// MetricsRegistry, when non-nil, backs GET /metrics (ADR 0004's
	// circuit_breaker_state gauge). A nil registry means /metrics is
	// simply not registered — every pre-existing caller/test that does
	// not care about metrics is unaffected.
	MetricsRegistry *prometheus.Registry
	// Offers backs GET /capability-offers (ADR 0001 §8). A nil Offers
	// means that route is simply not registered, matching every other
	// optional dependency in this Server.
	Offers ports.CapabilityOfferPager
	// ConfirmShipment backs the one write endpoint this adapter has
	// (ADR 0014). A nil value means that route is not registered.
	ConfirmShipment *usecases.ConfirmNetworkOrderShipment
	// Idempotency backs the Idempotency-Key middleware every POST route
	// sits behind (fleet REST guideline section 2). Required whenever
	// ConfirmShipment is set.
	Idempotency ports.IdempotencyStore
	// PurchaseOrders backs GET /purchase-orders/{poNumber} (ADR 0036): the
	// persisted map from a purchase-order number to the NetworkRef the demand
	// was filed under. A nil value means that route is not registered.
	PurchaseOrders ports.PurchaseOrderIndex
	// Logger backs the request logger (ADR 0013 Tier 1 item 2). A nil
	// Logger (every pre-existing caller/test) falls back to
	// slog.Default(), matching NewReportsRouter's own convention.
	Logger *slog.Logger
	// ServiceName labels this surface's otelchi spans/metrics. Empty
	// (every pre-existing caller/test) falls back to DefaultServiceName.
	ServiceName string
}

// DefaultServiceName is the OTel instrumentation scope for the HTTP surface.
// The *service.name* resource attribute is set by telemetry.Setup at the
// composition root (OTEL_SERVICE_NAME from the chart, else this value).
const DefaultServiceName = "network-fulfillment"

// healthzPath is the kubelet's liveness probe path. The routers below exclude
// it from otelchi spans and the otelchimetric RED histogram: probes fire every
// few seconds per pod and would otherwise dominate traces and dashboards.
const healthzPath = "/healthz"

// Routes returns this adapter's handler.
//
// GETs, plus the one ADR'd POST (shipment-confirmation); that is a design
// statement rather than an omission — see the package comment.
//
// Middleware order follows ADR-0013 (fleet-wide "Standard metrics
// convention") Tier 1 item 2 verbatim: RequestID, then otelchi (tracing),
// then otelchimetric (the http.server.request.duration and
// http.server.active_requests instruments), then the request logger —
// so a logged line already has a span/request id to correlate by — then
// Recoverer. otelchi binds the global MeterProvider when the middleware
// is built, so the composition root must call telemetry.Setup before
// Routes() (ADR 0019); otelchi.WithChiRoutes resolves the route pattern
// up front, so spans/metrics are named "/network-orders/{networkRef}"
// rather than once per order ref.
func (s *Server) Routes() http.Handler {
	logger := s.Logger
	if logger == nil {
		logger = slog.Default()
	}
	serviceName := s.ServiceName
	if serviceName == "" {
		serviceName = DefaultServiceName
	}

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	// Probe endpoints (/healthz) fire every few seconds per pod; excluding them
	// from otelchi spans and the otelchimetric RED histogram keeps dashboards and
	// traces free of health-check noise.
	r.Use(otelchi.Middleware(serviceName, otelchi.WithChiRoutes(r),
		otelchi.WithFilter(func(r *http.Request) bool { return r.URL.Path != healthzPath })))
	metricCfg := otelchimetric.NewBaseConfig(serviceName)
	requestDuration := otelchimetric.NewServerRequestDuration(metricCfg)
	r.Use(func(next http.Handler) http.Handler {
		instrumented := requestDuration(next)
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == healthzPath {
				next.ServeHTTP(w, req)
				return
			}
			instrumented.ServeHTTP(w, req)
		})
	})
	r.Use(otelchimetric.NewServerActiveRequests(metricCfg))
	r.Use(RequestLogger(logger))
	r.Use(middleware.Recoverer)
	r.Use(rejectNUL)
	r.Use(corsMiddleware())

	r.Get("/healthz", s.handleHealthz)
	r.Get("/readyz", s.handleReadyz)
	r.Get("/network-orders/{networkRef}", s.handleGetNetworkOrder)
	r.Get("/network-orders", s.handleListUnanswered)
	r.Get("/inbound-status", s.handleInboundStatus)
	if s.MetricsRegistry != nil {
		r.Get("/metrics", promhttp.HandlerFor(s.MetricsRegistry, promhttp.HandlerOpts{}).ServeHTTP)
	}
	if s.Offers != nil {
		r.Get("/capability-offers", s.handleListCapabilityOffers)
	}
	if s.PurchaseOrders != nil {
		r.Get("/purchase-orders/{poNumber}", s.handleGetNetworkOrderByPurchaseOrder)
	}
	if s.ConfirmShipment != nil {
		if s.Idempotency == nil {
			panic("inbound http: ConfirmShipment is wired without an Idempotency store")
		}
		r.With(Idempotent(s.Idempotency)).Post("/network-orders/{networkRef}/shipment-confirmation", s.handleConfirmShipment)
	}
	return r
}

// corsMiddleware allows the warehouse-console browser SPA (and this
// service's own netfulfil_mfe remote dev origin, :5188) to call this
// API directly from the browser. CORS_ALLOWED_ORIGINS overrides
// the local-dev default (comma-separated) for staging/prod deployments.
// Same shape as every sibling context's inbound HTTP adapter (see e.g.
// facility-layout's corsMiddleware) -- GET/OPTIONS for the read surface,
// plus POST for the one explicit write endpoint (shipment-confirmation,
// ADR 0014).
func corsMiddleware() func(http.Handler) http.Handler {
	origins := []string{"http://localhost:5173", "http://localhost:5188"}
	if v := os.Getenv("CORS_ALLOWED_ORIGINS"); v != "" {
		origins = strings.Split(v, ",")
	}
	return cors.Handler(cors.Options{
		AllowedOrigins:   origins,
		AllowedMethods:   []string{http.MethodGet, http.MethodPost, http.MethodOptions},
		AllowedHeaders:   []string{"Content-Type", "Authorization", idempotencyKeyHeader},
		ExposedHeaders:   []string{idempotencyReplayedHeader},
		AllowCredentials: false,
		MaxAge:           300,
	})
}

// handleHealthz stays liveness-only: it must not consult Postgres or the
// poller. A readiness signal that fails when a dependency is slow turns
// one degraded dependency into a restart loop, and this pod's whole job
// is to keep a 24h clock running.
func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{statusKey: "ok"})
}

func (s *Server) handleGetNetworkOrder(w http.ResponseWriter, r *http.Request) {
	ref := shared.NetworkRef(chi.URLParam(r, "networkRef"))
	if ref == "" {
		writeError(w, r, shared.ErrEmptyNetworkRef)
		return
	}

	s.writeNetworkOrder(w, r, ref, usecases.ErrOrderNotFound)
}

// writeNetworkOrder answers with the order stored under ref: the ONE read and
// mapping behind GET /network-orders/{networkRef} and GET
// /purchase-orders/{poNumber} (ADR 0036), so the two can never disagree about
// an order. notFound is the problem a missing order is answered with, because
// each route names the thing the caller asked for.
func (s *Server) writeNetworkOrder(w http.ResponseWriter, r *http.Request, ref shared.NetworkRef, notFound error) {
	o, err := s.Orders.FindByRef(r.Context(), ref)
	if err != nil {
		writeError(w, r, err)
		return
	}
	// The repository's (nil, nil) convention becomes the application's
	// not-found here, which is exactly where that translation belongs.
	if o == nil {
		writeError(w, r, notFound)
		return
	}

	writeJSON(w, http.StatusOK, toNetworkOrderResponse(o, s.Clock.Now()))
}

func (s *Server) handleInboundStatus(w http.ResponseWriter, r *http.Request) {
	unanswered, overdue, err := s.countUnanswered(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK,
		toInboundStatusResponse(s.NetworkMode, s.Poller.Stats(), unanswered, overdue))
}

// handleConfirmShipment is this adapter's one write endpoint (ADR 0014):
// POST /network-orders/{networkRef}/shipment-confirmation, empty body,
// 204 on success. See ConfirmNetworkOrderShipment's own doc comment for
// why this is an explicit call rather than a PackageManifested
// correlation.
func (s *Server) handleConfirmShipment(w http.ResponseWriter, r *http.Request) {
	ref := shared.NetworkRef(chi.URLParam(r, "networkRef"))
	if ref == "" {
		writeError(w, r, shared.ErrEmptyNetworkRef)
		return
	}
	if _, err := s.ConfirmShipment.Execute(r.Context(), ref); err != nil {
		if errors.Is(err, usecases.ErrOrderNotFound) {
			writeError(w, r, usecases.ErrOrderNotFound)
			return
		}
		writeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) countUnanswered(ctx context.Context) (unanswered, overdue int, err error) {
	orders, err := s.Orders.ListUnanswered(ctx)
	if err != nil {
		return 0, 0, err
	}
	now := s.Clock.Now()
	for _, o := range orders {
		// The domain predicate, not a local comparison: a second
		// definition of "overdue" here would be free to drift from the
		// one the sweep enforces.
		if o.AcknowledgementOverdue(now) {
			overdue++
		}
	}
	return len(orders), overdue, nil
}

func writeError(w http.ResponseWriter, r *http.Request, err error) {
	writeProblem(w, statusFor(err), problemFor(err), err.Error(), r.URL.Path)
}

type problemDetails struct {
	Type     string `json:"type"`
	Title    string `json:"title"`
	Status   int    `json:"status"`
	Detail   string `json:"detail"`
	Instance string `json:"instance"`
}

func writeProblem(w http.ResponseWriter, status int, info problemInfo, detail, instance string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(problemDetails{
		Type:     problemBaseURI + info.slug,
		Title:    info.title,
		Status:   status,
		Detail:   detail,
		Instance: instance,
	})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
