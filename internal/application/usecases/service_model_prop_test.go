package usecases_test

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/memory"
	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/producttranslation"
	"github.com/claudioed/network-fulfillment/internal/application/contract"
	"github.com/claudioed/network-fulfillment/internal/application/usecases"
	"github.com/claudioed/network-fulfillment/internal/domain/networkorder"
	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

// This file is the model-based test of the application layer (fleet rule section 2.8): the network-order
// protocol as the scheduler and the consumers drive it (ReceiveNetworkDemand, ReconcileSubmittedOrders,
// ReleaseAcknowledgedHolds, ConfirmNetworkOrderShipment, RejectOverdueOrders) over the in-memory
// repository and shipment-confirmation ledger. The model (svcOrder per network ref) restates the
// documented protocol; after every command the test compares the returned value and error, every
// CloudEvent that reached the wire (type, subject, payload, count), every call made to the network and to
// order-management, and every stored order with it.
//
// Idempotency, the point of the exercise: the inbound side is a poll, so the same demand is delivered
// again and again. A redelivery of an answered order returns it and publishes nothing; one of an order
// whose hold could not be raised resumes it without a second NetworkOrderReceived; a second shipment
// confirmation (manual or event path, any shipment ref) of a CONFIRMED order is a no-op that neither
// tells the network again nor publishes again.
//
// The UnitOfWork is nil (the memory configuration); no command here fails between a Save and its
// Publish, so nothing in the model depends on rollback.

var (
	svcRefs  = []shared.NetworkRef{"po-1", "po-2", "po-3", "po-4"}
	svcEpoch = time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)
)

const (
	svcSite       shared.SiteId = "site-1"
	svcTypePrefix string        = "com.warehouse.wes.network-fulfillment.networkorder."
)

type svcOrder struct {
	state                     networkorder.State
	lines                     int
	held                      bool // the hold lo-<ref> is recorded
	outcome                   networkorder.HoldOutcome
	failedAt                  time.Time
	receivedAt, shipBy, ackBy time.Time
}

type svcModel struct {
	cov     *modelCoverage
	clock   *svcClock
	orders  *memory.NetworkOrderRepo
	gateway *svcGateway
	planner *svcPlanner
	pub     *svcPublisher

	receive   *usecases.ReceiveNetworkDemand
	reconcile *usecases.ReconcileSubmittedOrders
	release   *usecases.ReleaseAcknowledgedHolds
	confirm   *usecases.ConfirmNetworkOrderShipment
	overdue   *usecases.RejectOverdueOrders

	model   map[shared.NetworkRef]*svcOrder
	answers map[shared.NetworkRef][]svcAnswer
	labels  map[shared.NetworkRef][]int
	shipped map[shared.NetworkRef]int
	calls   map[string]int
}

func newSvcModel(cov *modelCoverage) *svcModel {
	tr := producttranslation.New()
	tr.Add("ASIN-1", "SKU-1")
	tr.Add("ASIN-2", "SKU-2")
	h := &svcModel{
		cov: cov, clock: &svcClock{t: svcEpoch}, orders: memory.NewNetworkOrderRepo(), gateway: newSvcGateway(),
		planner: &svcPlanner{feasible: map[shared.NetworkRef]bool{}, calls: map[string]int{}}, pub: newSvcPublisher(),
		model: map[shared.NetworkRef]*svcOrder{}, answers: map[shared.NetworkRef][]svcAnswer{},
		labels: map[shared.NetworkRef][]int{}, shipped: map[shared.NetworkRef]int{}, calls: map[string]int{},
	}
	log := svcQuietLogger()
	h.receive = &usecases.ReceiveNetworkDemand{Orders: h.orders, Gateway: h.gateway, Planner: h.planner, Translation: tr, Events: h.pub, Clock: h.clock}
	h.reconcile = &usecases.ReconcileSubmittedOrders{Orders: h.orders, Gateway: h.gateway, Planner: h.planner, Events: h.pub, Clock: h.clock, Logger: log}
	h.release = &usecases.ReleaseAcknowledgedHolds{Orders: h.orders, Planner: h.planner, Clock: h.clock, Logger: log}
	h.confirm = &usecases.ConfirmNetworkOrderShipment{Orders: h.orders, Gateway: h.gateway, Events: h.pub, Clock: h.clock, Confirmations: memory.NewShipmentConfirmationLog()}
	h.overdue = &usecases.RejectOverdueOrders{Orders: h.orders, Planner: h.planner, Events: h.pub, Clock: h.clock}
	return h
}

func svcWant(subject shared.NetworkRef, event shared.DomainEvent) svcWire {
	typ := svcTypePrefix + event.EventName()
	if event.EventName() == "NetworkOrderAcknowledged" {
		typ += ".v2" // ADR 0016: the settle is the v2 type
	}
	return svcWire{Type: typ, Subject: string(subject), Event: event}
}

// expectEvents compares what reached the wire with the model. Passes walk their orders in repository
// order, which the protocol leaves open, so both sides are compared ordered by subject (every order
// raises at most one event per pass, and a single command keeps its own order).
func (h *svcModel) expectEvents(t *rapid.T, name string, want []svcWire, bySubject bool) {
	got := h.pub.take()
	if bySubject {
		sort.SliceStable(got, func(i, j int) bool { return got[i].Subject < got[j].Subject })
		sort.SliceStable(want, func(i, j int) bool { return want[i].Subject < want[j].Subject })
	}
	if len(got) != len(want) || (len(want) > 0 && !reflect.DeepEqual(got, want)) {
		t.Fatalf("%s published\n got %+v\nwant %+v", name, got, want)
	}
}

func (h *svcModel) receivedWire(ref shared.NetworkRef, m *svcOrder) svcWire {
	return svcWant(ref, shared.NetworkOrderReceived{NetworkRef: ref, SiteId: svcSite, RequiredShipBy: m.shipBy, AcknowledgeBy: m.ackBy, LineCount: m.lines, At: h.clock.t})
}

// rejectModel is every rejection path: an open hold is cancelled first and settles CANCELLED, the order
// is REJECTED, and the receive path (tell) also tells the network no, with the reason.
func (h *svcModel) rejectModel(ref shared.NetworkRef, m *svcOrder, reason shared.RejectionReason, tell bool) svcWire {
	if m.held && m.outcome == "" {
		h.calls["cancel:"+string(svcLocal(ref))]++
		m.outcome = networkorder.HoldCancelled
	}
	m.state = networkorder.StateRejected
	if tell {
		h.answers[ref] = append(h.answers[ref], svcAnswer{Reason: reason})
	}
	return svcWant(ref, shared.NetworkOrderRejected{NetworkRef: ref, SiteId: svcSite, Reason: reason, At: h.clock.t})
}

// answerModel is steps 3-6 of ReceiveNetworkDemand: raise the held order (recorded at once), then submit
// a feasible order or reject an infeasible one.
func (h *svcModel) answerModel(ref shared.NetworkRef, m *svcOrder) (string, []svcWire, error) {
	h.calls["raise:"+string(ref)]++
	if h.planner.raiseFails {
		return "raiseFailed", nil, errSvcRaise
	}
	m.held = true
	if !h.planner.feasible[ref] {
		return "infeasible", []svcWire{h.rejectModel(ref, m, shared.RejectionReasonInfeasibleDeadline, true)}, nil
	}
	m.state = networkorder.StateSubmitted
	h.answers[ref] = append(h.answers[ref], svcAnswer{Accepted: true})
	return "submitted", []svcWire{svcWant(ref, shared.NetworkOrderSubmitted{NetworkRef: ref, SiteId: svcSite, LocalOrderId: svcLocal(ref), ReceivedAt: m.receivedAt, At: h.clock.t})}, nil
}

func (h *svcModel) predictReceive(ref shared.NetworkRef, kind string, d contract.InboundDemand) (string, []svcWire, error) {
	now := h.clock.t
	if m, known := h.model[ref]; known {
		if m.state != networkorder.StateNew || now.After(m.ackBy) {
			return "replay", nil, nil
		}
		label, evs, err := h.answerModel(ref, m)
		return "resume:" + label, evs, err
	}
	m := &svcOrder{state: networkorder.StateNew, lines: len(d.Lines), receivedAt: now, shipBy: d.RequiredShipBy, ackBy: now.Add(24 * time.Hour)}
	if !d.AcknowledgeBy.IsZero() {
		m.ackBy = d.AcknowledgeBy
	}
	h.model[ref] = m
	if kind == "untranslatable" {
		m.lines = 0
		received := h.receivedWire(ref, m)
		return "new:untranslatable", []svcWire{received, h.rejectModel(ref, m, shared.RejectionReasonUntranslatableSKU, true)}, nil
	}
	h.planner.feasible[ref] = kind == "feasible"
	received := h.receivedWire(ref, m)
	label, evs, err := h.answerModel(ref, m)
	return "new:" + label, append([]svcWire{received}, evs...), err
}

func (h *svcModel) demand(t *rapid.T, ref shared.NetworkRef, kind string) contract.InboundDemand {
	n := rapid.IntRange(1, 3).Draw(t, "lines")
	bad := -1
	if kind == "untranslatable" {
		bad = rapid.IntRange(0, n-1).Draw(t, "unknownLine")
	}
	d := contract.InboundDemand{NetworkRef: ref, SiteId: svcSite, RequiredShipBy: h.clock.t.Add(48 * time.Hour)}
	if rapid.Bool().Draw(t, "networkAckBy") {
		d.AcknowledgeBy = h.clock.t.Add(2 * time.Hour)
	}
	for i := range n {
		product := rapid.SampledFrom([]shared.NetworkProductId{"ASIN-1", "ASIN-2"}).Draw(t, "product")
		if i == bad {
			product = "ASIN-X"
		}
		d.Lines = append(d.Lines, contract.InboundLine{NetworkLineRef: shared.NetworkLineRef(rune('a' + i)), NetworkProductId: product, Quantity: rapid.IntRange(1, 5).Draw(t, "qty")})
	}
	return d
}

// receiveDemand delivers demand for a ref, new or already known (the poll's redelivery).
func (h *svcModel) receiveDemand(t *rapid.T) {
	ref := rapid.SampledFrom(svcRefs).Draw(t, "ref")
	kind := rapid.SampledFrom([]string{"feasible", "feasible", "infeasible", "untranslatable"}).Draw(t, "kind")
	h.planner.raiseFails = rapid.IntRange(0, 3).Draw(t, "raiseFails") == 0
	d := h.demand(t, ref, kind)
	label, want, wantErr := h.predictReceive(ref, kind, d)
	o, err := h.receive.Execute(context.Background(), d)
	switch {
	case wantErr != nil && (!errors.Is(err, wantErr) || o != nil):
		t.Fatalf("receive %s (%s): got %v, %v, want error %v", ref, label, o, err, wantErr)
	case wantErr == nil && (err != nil || o == nil || o.NetworkRef() != ref || o.State() != h.model[ref].state):
		t.Fatalf("receive %s (%s): got %v, %v, want the order in %s", ref, label, o, err, h.model[ref].state)
	}
	h.cov.ran("receive:" + label)
	h.expectEvents(t, "receive "+string(ref)+" ("+label+")", want, false)
}

// releaseModel is one release of a committed order's hold: a 2xx settles RELEASED, a failure stamps the
// attempt and leaves the hold open.
func (h *svcModel) releaseModel(ref shared.NetworkRef, m *svcOrder) string {
	h.calls["release:"+string(svcLocal(ref))]++
	if h.planner.releaseFail {
		m.failedAt = h.clock.t
		return "failed"
	}
	m.outcome = networkorder.HoldReleased
	return "released"
}

func (h *svcModel) verdictModel(ref shared.NetworkRef, m *svcOrder, verdict string, res *usecases.ReconcileResult) []svcWire {
	switch verdict {
	case "SUCCESS":
		m.state = networkorder.StateAcknowledged
		res.Confirmed++
		ack := svcWant(ref, shared.NetworkOrderAcknowledged{NetworkRef: ref, SiteId: svcSite, LocalOrderId: svcLocal(ref), ReceivedAt: m.receivedAt, At: h.clock.t})
		h.cov.ran("reconcile:success:" + h.releaseModel(ref, m))
		return []svcWire{ack}
	case "FAILURE":
		res.Failed++
		return []svcWire{h.rejectModel(ref, m, shared.RejectionReasonSubmissionFailed, false)}
	case "NOT_SENT":
		res.Resent++
		h.answers[ref] = append(h.answers[ref], svcAnswer{Accepted: true})
	case "PENDING":
		res.Pending++
	}
	return nil
}

// reconcilePass asks the network for the verdict of every SUBMITTED order (one drawn per order).
func (h *svcModel) reconcilePass(t *rapid.T) {
	h.planner.releaseFail = rapid.IntRange(0, 2).Draw(t, "releaseFails") == 0
	h.gateway.verdicts = map[shared.NetworkRef]contract.SubmissionStatusValue{}
	var want usecases.ReconcileResult
	var evs []svcWire
	for _, ref := range svcRefs {
		m := h.model[ref]
		if m == nil || m.state != networkorder.StateSubmitted {
			continue
		}
		want.Examined++
		verdict := rapid.SampledFrom([]string{"SUCCESS", "SUCCESS", "FAILURE", "PENDING", "NOT_SENT", "ERROR"}).Draw(t, "verdict")
		if verdict != "ERROR" {
			h.gateway.verdicts[ref] = contract.SubmissionStatusValue(verdict)
		}
		h.cov.ran("reconcile:" + verdict)
		evs = append(evs, h.verdictModel(ref, m, verdict, &want)...)
	}
	got, err := h.reconcile.Execute(context.Background())
	if err != nil || got != want {
		t.Fatalf("reconcile = %+v, %v, want %+v", got, err, want)
	}
	h.expectEvents(t, "reconcile", evs, true)
}

// releasePass retries the release of every committed order whose hold is still open.
func (h *svcModel) releasePass(t *rapid.T) {
	h.planner.releaseFail = rapid.IntRange(0, 3).Draw(t, "releaseFails") == 0
	var want usecases.ReleaseAcknowledgedHoldsResult
	for _, ref := range svcRefs {
		m := h.model[ref]
		if m == nil || !m.held || m.outcome != "" || (m.state != networkorder.StateAcknowledged && m.state != networkorder.StateConfirmed) {
			continue
		}
		want.Examined++
		if h.releaseModel(ref, m) == "failed" {
			want.Failed++
		} else {
			want.Released++
		}
		h.cov.ran("releasePass:" + string(m.state))
	}
	got, err := h.release.Execute(context.Background())
	if err != nil || got != want {
		t.Fatalf("release pass = %+v, %v, want %+v", got, err, want)
	}
	h.expectEvents(t, "release pass", nil, false)
}

func (h *svcModel) predictConfirm(ref shared.NetworkRef, packages int) (string, []svcWire, error) {
	m := h.model[ref]
	switch {
	case m == nil:
		return "notFound", nil, usecases.ErrOrderNotFound
	case m.state == networkorder.StateConfirmed:
		return "replay", nil, nil
	case m.state != networkorder.StateAcknowledged:
		return "refused", nil, networkorder.ErrConfirmBeforeAcknowledge
	}
	m.state = networkorder.StateConfirmed
	h.labels[ref] = append(h.labels[ref], max(packages, 1))
	h.shipped[ref]++
	return "confirmed", []svcWire{svcWant(ref, shared.NetworkOrderShipmentConfirmed{NetworkRef: ref, SiteId: svcSite, LocalOrderId: svcLocal(ref), At: h.clock.t})}, nil
}

// confirmShipment is the operator endpoint (manual) or the ShipmentConfirmed consumer (event path).
func (h *svcModel) confirmShipment(t *rapid.T) {
	ref := rapid.SampledFrom(append([]shared.NetworkRef{"po-9"}, svcRefs...)).Draw(t, "confirmRef")
	manual := rapid.Bool().Draw(t, "manual")
	packages := 1
	var o *networkorder.NetworkOrder
	var err error
	if manual {
		label, want, wantErr := h.predictConfirm(ref, packages)
		o, err = h.confirm.Execute(context.Background(), ref)
		h.checkConfirm(t, ref, label, o, err, wantErr, want)
		return
	}
	packages = rapid.SampledFrom([]int{-1, 0, 0, 1, 3}).Draw(t, "packages")
	shipmentRef := rapid.SampledFrom([]string{"", "load-1", "load-2"}).Draw(t, "shipmentRef")
	label, want, wantErr := h.predictConfirm(ref, packages)
	o, err = h.confirm.ExecuteForShipment(context.Background(), ref, shipmentRef, packages)
	h.checkConfirm(t, ref, label, o, err, wantErr, want)
}

func (h *svcModel) checkConfirm(t *rapid.T, ref shared.NetworkRef, label string, o *networkorder.NetworkOrder, err, wantErr error, want []svcWire) {
	switch {
	case wantErr != nil && (!errors.Is(err, wantErr) || o != nil):
		t.Fatalf("confirm %s (%s): got %v, %v, want error %v", ref, label, o, err, wantErr)
	case wantErr == nil && (err != nil || o == nil || o.State() != networkorder.StateConfirmed):
		t.Fatalf("confirm %s (%s): got %v, %v, want the CONFIRMED order", ref, label, o, err)
	}
	h.cov.ran("confirm:" + label)
	h.expectEvents(t, "confirm "+string(ref)+" ("+label+")", want, false)
}

func (h *svcModel) tick(t *rapid.T) {
	h.clock.t = h.clock.t.Add(rapid.SampledFrom([]time.Duration{time.Minute, 30 * time.Minute, 3 * time.Hour, 25 * time.Hour}).Draw(t, "tick"))
}

// rejectOverdue rejects every NEW order whose acknowledgement window has closed.
func (h *svcModel) rejectOverdue(t *rapid.T) {
	var want usecases.RejectOverdueResult
	var evs []svcWire
	for _, ref := range svcRefs {
		m := h.model[ref]
		if m == nil || m.state != networkorder.StateNew {
			continue
		}
		want.Examined++
		if h.clock.t.After(m.ackBy) {
			want.Rejected++
			evs = append(evs, h.rejectModel(ref, m, shared.RejectionReasonAcknowledgementDeadlineMissed, false))
			h.cov.ran("overdue:rejected")
		}
	}
	got, err := h.overdue.Execute(context.Background())
	if err != nil || got != want {
		t.Fatalf("reject overdue = %+v, %v, want %+v", got, err, want)
	}
	h.expectEvents(t, "reject overdue", evs, true)
}

type svcView struct {
	State                     networkorder.State
	Lines                     int
	Local, Committed          string
	Outcome                   networkorder.HoldOutcome
	FailedAt                  time.Time
	ReceivedAt, ShipBy, AckBy time.Time
}

func svcViewOf(o *networkorder.NetworkOrder) svcView {
	v := svcView{State: o.State(), Lines: len(o.Lines()), Outcome: o.HoldOutcome(), FailedAt: o.HoldReleaseAttemptedAt(),
		ReceivedAt: o.ReceivedAt(), ShipBy: o.RequiredShipBy(), AckBy: o.AcknowledgeBy()}
	if id := o.LocalOrderId(); id != nil {
		v.Local = string(*id)
	}
	if id := o.CommittedLocalOrderId(); id != nil {
		v.Committed = string(*id)
	}
	return v
}

func (h *svcModel) viewOf(ref shared.NetworkRef, m *svcOrder) svcView {
	v := svcView{State: m.state, Lines: m.lines, Outcome: m.outcome, FailedAt: m.failedAt, ReceivedAt: m.receivedAt, ShipBy: m.shipBy, AckBy: m.ackBy}
	if m.held {
		v.Local = string(svcLocal(ref))
		if m.state != networkorder.StateNew && m.state != networkorder.StateRejected {
			v.Committed = v.Local
		}
	}
	return v
}

// check is the invariant action: every stored order, every answer, label and shipment confirmation the
// network received, and every call order-management received, equals the model.
func (h *svcModel) check(t *rapid.T) {
	for _, ref := range append([]shared.NetworkRef{"po-9"}, svcRefs...) {
		o, err := h.orders.FindByRef(context.Background(), ref)
		m := h.model[ref]
		switch {
		case err != nil || (m == nil) != (o == nil):
			t.Fatalf("stored %s = %v, %v, model %+v", ref, o, err, m)
		case m != nil && svcViewOf(o) != h.viewOf(ref, m):
			t.Fatalf("stored %s\n got %+v\nwant %+v", ref, svcViewOf(o), h.viewOf(ref, m))
		}
		if !svcSameCalls(h.gateway.answers[ref], h.answers[ref]) || !svcSameCalls(h.gateway.labels[ref], h.labels[ref]) || h.gateway.shipped[ref] != h.shipped[ref] {
			t.Fatalf("network calls for %s: answers %v labels %v shipped %d, want %v %v %d", ref,
				h.gateway.answers[ref], h.gateway.labels[ref], h.gateway.shipped[ref], h.answers[ref], h.labels[ref], h.shipped[ref])
		}
	}
	if !reflect.DeepEqual(h.planner.calls, h.calls) {
		t.Fatalf("order-management calls\n got %v\nwant %v", h.planner.calls, h.calls)
	}
}

func svcSameCalls[T any](got, want []T) bool {
	return len(got) == len(want) && (len(want) == 0 || reflect.DeepEqual(got, want))
}

func (h *svcModel) labelsNow() []string {
	var out []string
	for _, ref := range svcRefs {
		if m := h.model[ref]; m != nil {
			out = append(out, "state:"+string(m.state), "hold:"+string(m.outcome))
			if m.outcome == "" && !m.failedAt.IsZero() {
				out = append(out, "releaseOutstanding")
			}
		}
	}
	return out
}

func runServiceModel(t *rapid.T, cov *modelCoverage) {
	h := newSvcModel(cov)
	cov.repeat(t, map[string]func(*rapid.T){
		"receive":       h.receiveDemand,
		"receiveAgain":  h.receiveDemand,
		"reconcile":     h.reconcilePass,
		"releasePass":   h.releasePass,
		"confirm":       h.confirmShipment,
		"confirmAgain":  h.confirmShipment,
		"tick":          h.tick,
		"rejectOverdue": h.rejectOverdue,
	}, h.check, h.labelsNow)
}

// TestNetworkOrderServiceModelProp drives the network-order use cases with random demand, verdicts,
// shipment confirmations and clock moves over the in-memory adapters and checks every result, error,
// published CloudEvent, network call, order-management call and stored order against the model above.
func TestNetworkOrderServiceModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runServiceModel(t, nil) })
}

// TestNetworkOrderServiceModelPropCoverage is the generator check at rapid's default checks: every
// command ran and every outcome (each receive path incl. resume and replay, each verdict, both release
// results, each confirm answer, an overdue rejection) and every state and hold outcome was reached.
// Three runs are pooled into one count.
func TestNetworkOrderServiceModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	for range 3 {
		rapid.Check(t, func(t *rapid.T) { runServiceModel(t, cov) })
	}
	cov.require(t, []string{
		"receive:new:submitted", "receive:new:infeasible", "receive:new:untranslatable", "receive:new:raiseFailed",
		"receive:resume:submitted", "receive:replay",
		"reconcile:SUCCESS", "reconcile:FAILURE", "reconcile:PENDING", "reconcile:NOT_SENT", "reconcile:ERROR",
		"reconcile:success:released", "reconcile:success:failed", "releasePass:ACKNOWLEDGED", "releasePass:CONFIRMED",
		"confirm:confirmed", "confirm:replay", "confirm:refused", "confirm:notFound", "overdue:rejected",
	}, []string{
		"state:NEW", "state:SUBMITTED", "state:ACKNOWLEDGED", "state:CONFIRMED", "state:REJECTED",
		"hold:CANCELLED", "hold:RELEASED", "releaseOutstanding",
	})
	t.Logf("actions %v\nstates %v", cov.actions, cov.states)
}
