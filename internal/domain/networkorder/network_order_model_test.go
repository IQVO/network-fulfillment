package networkorder

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

// This file is the model-based test of the NetworkOrder aggregate (fleet rule section 2). The model is
// mbOrder: the documented protocol restated as plain fields (the state, the recorded hold id and its
// outcome, the pending shipment, the version bookkeeping) plus the received facts written as literals.
// It never reads the aggregate to decide what to expect; check() compares every getter with it after
// every action, rebuilds the aggregate through Rehydrate and the Restore* calls, and writes through every
// value the aggregate hands out to prove nothing is shared.

const (
	mbRef  shared.NetworkRef = "po-7"
	mbSite shared.SiteId     = "site-3"
)

var mbEpoch = time.Date(2026, 12, 1, 6, 0, 0, 0, time.UTC)

type mbLine struct {
	ref, product, sku string
	qty               int
}

type mbPending struct {
	ref   string
	count int
	at    time.Time
}

type mbOrder struct {
	o   *NetworkOrder
	cov *modelCoverage

	// The received facts, fixed at construction.
	shipBy, received, ackBy    time.Time
	lines                      []mbLine
	untranslatable, networkAck bool

	state     State
	local     string // "" = no hold recorded and no local order linked
	outcome   HoldOutcome
	settledAt time.Time
	failedAt  time.Time
	pending   *mbPending
	version   int
	loaded    bool
	now       time.Time
}

// mbView is everything the aggregate shows through its getters, compared as one value.
type mbView struct {
	Ref                     shared.NetworkRef
	Site                    shared.SiteId
	ShipBy, AckBy, Received time.Time
	Lines                   []Line
	SKUs                    map[shared.SKU]int
	State                   State
	Local, Committed        string
	HasLocal, HasCommitted  bool
	HoldOpen, Release       bool
	Outcome                 HoldOutcome
	SettledAt, FailedAt     time.Time
	Pending                 PendingShipment
	HasPending              bool
	Version                 int
	Loaded                  bool
}

func mbViewOf(o *NetworkOrder) mbView {
	v := mbView{
		Ref: o.NetworkRef(), Site: o.SiteId(), ShipBy: o.RequiredShipBy(), AckBy: o.AcknowledgeBy(), Received: o.ReceivedAt(),
		Lines: o.Lines(), SKUs: o.SKUQuantities(), State: o.State(),
		HoldOpen: o.HoldOpen(), Release: o.ReleasePending(), Outcome: o.HoldOutcome(),
		SettledAt: o.HoldSettledAt(), FailedAt: o.HoldReleaseAttemptedAt(),
		Version: o.Version(), Loaded: o.LoadedFromStorage(),
	}
	if id := o.LocalOrderId(); id != nil {
		v.Local, v.HasLocal = string(*id), true
	}
	if id := o.CommittedLocalOrderId(); id != nil {
		v.Committed, v.HasCommitted = string(*id), true
	}
	v.Pending, v.HasPending = o.PendingShipment()
	return v
}

func mbMustLine(t *rapid.T, l mbLine) Line {
	line, err := NewLine(shared.NetworkLineRef(l.ref), shared.NetworkProductId(l.product), shared.SKU(l.sku), l.qty)
	if err != nil {
		t.Fatalf("NewLine(%+v): %v", l, err)
	}
	return line
}

// mbDrawLines draws 1-4 lines; SKUs repeat across lines so SKUQuantities has something to sum.
func mbDrawLines(t *rapid.T) []mbLine {
	n := rapid.IntRange(1, 4).Draw(t, "lines")
	out := make([]mbLine, 0, n)
	for i := range n {
		out = append(out, mbLine{
			ref:     fmt.Sprintf("l%d", i),
			product: fmt.Sprintf("asin-%d", rapid.IntRange(1, 3).Draw(t, "asin")),
			sku:     fmt.Sprintf("sku-%d", rapid.IntRange(1, 2).Draw(t, "sku")),
			qty:     rapid.SampledFrom([]int{1, 2, 50}).Draw(t, "qty"),
		})
	}
	return out
}

func mbNewOrder(t *rapid.T, cov *modelCoverage) *mbOrder {
	m := &mbOrder{cov: cov, received: mbEpoch, shipBy: mbEpoch.Add(60 * time.Hour), state: StateNew, now: mbEpoch}
	m.untranslatable = rapid.IntRange(0, 3).Draw(t, "untranslatable") == 0
	var netAck time.Time
	m.ackBy = mbEpoch.Add(24 * time.Hour) // ADR 0001 §6: the local window
	if rapid.Bool().Draw(t, "networkAck") {
		m.networkAck = true
		netAck = mbEpoch.Add(time.Duration(rapid.SampledFrom([]int{-60, 0, 1, 90, 2880}).Draw(t, "ackOffsetMin")) * time.Minute)
		m.ackBy = netAck // ADR 0026: the network's own deadline wins
	}
	m.o = m.receive(t, netAck)
	for range rapid.IntRange(0, 4).Draw(t, "warmup") {
		m.advance(t)
	}
	return m
}

// receive builds the aggregate through one of the four constructors. A zero acknowledgeBy on the By forms
// keeps the local window; the caller's line slice stays the caller's (overwritten right after).
func (m *mbOrder) receive(t *rapid.T, netAck time.Time) *NetworkOrder {
	byForm := m.networkAck || rapid.Bool().Draw(t, "byForm")
	if m.untranslatable {
		o, err := ReceiveUntranslatable(mbRef, mbSite, m.shipBy, m.received)
		if byForm {
			o, err = ReceiveUntranslatableBy(mbRef, mbSite, m.shipBy, m.received, netAck)
		}
		if err != nil {
			t.Fatalf("ReceiveUntranslatable: %v", err)
		}
		return o
	}
	m.lines = mbDrawLines(t)
	in := make([]Line, 0, len(m.lines))
	for _, l := range m.lines {
		in = append(in, mbMustLine(t, l))
	}
	o, err := Receive(mbRef, mbSite, m.shipBy, in, m.received)
	if byForm {
		o, err = ReceiveBy(mbRef, mbSite, m.shipBy, in, m.received, netAck)
	}
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}
	in[0] = mbMustLine(t, mbLine{ref: "zz", product: "zz", sku: "zz", qty: 99})
	return o
}

func (m *mbOrder) tickBy(t *rapid.T) time.Time {
	m.now = m.now.Add(rapid.SampledFrom([]time.Duration{time.Second, time.Minute, time.Hour, 23 * time.Hour}).Draw(t, "tick"))
	return m.now
}

func (m *mbOrder) tick(t *rapid.T) { m.tickBy(t) }

// expect asserts the verdict of one command: want is the documented refusal (errors.Is) or nil for an
// accepted command. It reports whether the command was accepted, so the caller applies the model update.
// A refusal changes nothing: check() then compares the untouched model with the aggregate.
func (m *mbOrder) expect(t *rapid.T, name string, got, want error) bool {
	switch {
	case want != nil && !errors.Is(got, want):
		t.Fatalf("%s in %s: got %v, want %v", name, m.state, got, want)
	case want == nil && got != nil:
		t.Fatalf("%s in %s: got %v, want success", name, m.state, got)
	case want == nil:
		m.cov.ran("ok:" + name)
		return true
	}
	m.cov.ran("refused:" + name)
	return false
}

func (m *mbOrder) answeredErr(legal ...State) error {
	for _, s := range legal {
		if m.state == s {
			return nil
		}
	}
	return ErrAlreadyAnswered
}

func (m *mbOrder) submit(t *rapid.T) {
	if m.expect(t, "submit", m.o.Submit(), m.answeredErr(StateNew)) {
		m.state = StateSubmitted
	}
}

func (m *mbOrder) confirmAcknowledgement(t *rapid.T) {
	var want error
	if m.state != StateSubmitted {
		want = ErrNotSubmitted
	}
	if m.expect(t, "confirmAcknowledgement", m.o.ConfirmAcknowledgement(), want) {
		m.state = StateAcknowledged
	}
}

func (m *mbOrder) acknowledge(t *rapid.T) {
	if m.expect(t, "acknowledge", m.o.Acknowledge(), m.answeredErr(StateNew)) {
		m.state = StateAcknowledged
	}
}

func (m *mbOrder) reject(t *rapid.T) {
	if m.expect(t, "reject", m.o.Reject(), m.answeredErr(StateNew, StateSubmitted)) {
		m.state = StateRejected
	}
}

// linkErr is the one-to-one mapping rule LinkLocalOrder and RecordHold share: the same id again is a
// no-op success, another id is refused.
func (m *mbOrder) linkErr(id string) error {
	if m.local != "" && m.local != id {
		return ErrLocalOrderAlreadyLinked
	}
	return nil
}

func mbDrawLocal(t *rapid.T) string {
	return rapid.SampledFrom([]string{"ord-1", "ord-1", "ord-2"}).Draw(t, "localOrderId")
}

func (m *mbOrder) linkLocalOrder(t *rapid.T) { m.linkWith(t, mbDrawLocal(t)) }

func (m *mbOrder) linkWith(t *rapid.T, id string) {
	want := ErrNotAcknowledged
	if m.state == StateSubmitted || m.state == StateAcknowledged {
		want = m.linkErr(id)
	}
	if m.expect(t, "linkLocalOrder", m.o.LinkLocalOrder(shared.LocalOrderId(id)), want) {
		m.local = id
	}
}

func (m *mbOrder) recordHold(t *rapid.T) { m.recordHoldWith(t, mbDrawLocal(t)) }

func (m *mbOrder) recordHoldWith(t *rapid.T, id string) {
	want := m.answeredErr(StateNew)
	if want == nil {
		want = m.linkErr(id)
	}
	if m.expect(t, "recordHold", m.o.RecordHold(shared.LocalOrderId(id)), want) {
		m.local = id
	}
}

func (m *mbOrder) settleHold(t *rapid.T) {
	m.settleWith(t, rapid.SampledFrom([]HoldOutcome{HoldCancelled, HoldAlreadyReleased, HoldReleased, "BOGUS", "cancelled", ""}).Draw(t, "outcome"))
}

func (m *mbOrder) settleWith(t *rapid.T, outcome HoldOutcome) {
	at := m.tickBy(t)
	var want error
	switch {
	case m.local == "":
		want = ErrNoHold
	case outcome != HoldCancelled && outcome != HoldAlreadyReleased && outcome != HoldReleased:
		want = ErrUnknownHoldOutcome
	case m.outcome != "":
		want = ErrHoldAlreadySettled
	}
	if m.expect(t, "settleHold", m.o.SettleHold(outcome, at), want) {
		m.outcome, m.settledAt = outcome, at
	}
}

func (m *mbOrder) holdOpen() bool { return m.local != "" && m.outcome == "" }

func (m *mbOrder) releasePending() bool {
	return m.holdOpen() && (m.state == StateAcknowledged || m.state == StateConfirmed)
}

func (m *mbOrder) noteFailedRelease(t *rapid.T) {
	at := m.tickBy(t)
	var want error
	if !m.releasePending() {
		want = ErrHoldNotPendingRelease
	}
	if m.expect(t, "noteFailedRelease", m.o.NoteFailedRelease(at), want) {
		m.failedAt = at
	}
}

func (m *mbOrder) confirmableErr() error {
	if m.state != StateAcknowledged {
		return ErrConfirmBeforeAcknowledge
	}
	return nil
}

func (m *mbOrder) checkConfirmable(t *rapid.T) {
	m.expect(t, "checkConfirmable", m.o.CheckConfirmable(), m.confirmableErr())
}

func (m *mbOrder) confirmShipment(t *rapid.T) {
	if m.expect(t, "confirmShipment", m.o.ConfirmShipment(), m.confirmableErr()) {
		if m.pending != nil {
			m.cov.ran("ok:confirmShipment:usedPending")
		}
		m.state, m.pending = StateConfirmed, nil
	}
}

func (m *mbOrder) noteShipment(t *rapid.T) {
	ref := rapid.SampledFrom([]string{"", "load-1", "load-2"}).Draw(t, "shipmentRef")
	m.noteShipmentWith(t, ref, rapid.SampledFrom([]int{-1, 0, 1, 4}).Draw(t, "packages"))
}

func (m *mbOrder) noteShipmentWith(t *rapid.T, ref string, count int) {
	at := m.tickBy(t)
	var want error
	switch {
	case m.state != StateSubmitted:
		want = ErrConfirmBeforeAcknowledge
	case ref == "":
		want = ErrEmptyShipmentRef
	}
	if !m.expect(t, "noteShipment", m.o.NoteShipmentBeforeAcknowledge(ref, count, at), want) {
		return
	}
	if m.pending != nil {
		m.cov.ran("ok:noteShipment:firstWins")
		return
	}
	m.pending = &mbPending{ref: ref, count: max(count, 0), at: at}
}

func (m *mbOrder) dropPending(*rapid.T) {
	m.o.DropPendingShipment()
	m.pending = nil
}

func (m *mbOrder) advanceVersion(*rapid.T) {
	m.o.AdvanceVersion()
	m.version++
}

func (m *mbOrder) restoreVersion(t *rapid.T) {
	v := rapid.IntRange(0, 5).Draw(t, "version")
	m.o.RestoreVersion(v)
	m.version, m.loaded = v, true
}

// advance runs the next legal command of the happy path (through the same checked helpers), so the deep
// states (a pending shipment carried into ACKNOWLEDGED, a failed release, a confirmed order with an open
// hold) are reached at rapid's default 100 checks too.
func (m *mbOrder) advance(t *rapid.T) {
	step := rapid.IntRange(0, 2).Draw(t, "advanceStep")
	switch m.state {
	case StateNew:
		if m.local == "" && step > 0 {
			m.recordHoldWith(t, "ord-1")
			return
		}
		m.submit(t)
	case StateSubmitted:
		[]func(){func() { m.linkWith(t, "ord-1") }, func() { m.noteShipmentWith(t, "load-1", 3) }, func() { m.confirmAcknowledgement(t) }}[step]()
	case StateAcknowledged:
		[]func(){func() { m.noteFailedRelease(t) }, func() { m.confirmShipment(t) }, func() { m.confirmShipment(t) }}[step]()
	default:
		if m.holdOpen() && step == 0 {
			m.settleWith(t, []HoldOutcome{HoldCancelled, HoldAlreadyReleased, HoldReleased}[rapid.IntRange(0, 2).Draw(t, "advanceOutcome")])
			return
		}
		m.noteFailedRelease(t)
	}
}

// observeClock: only a NEW order is ever overdue (strictly after acknowledgeBy) or at risk (from
// acknowledgeBy - lead on, inclusive; a lead of zero or less is the overdue rule), probed on both sides of
// every instant where a comparison flips.
func (m *mbOrder) observeClock(t *rapid.T) {
	lead := rapid.SampledFrom([]time.Duration{-time.Minute, 0, time.Second, 30 * time.Minute, 2 * time.Hour}).Draw(t, "lead")
	edge := rapid.SampledFrom([]time.Time{m.ackBy, m.ackBy.Add(-lead), m.now}).Draw(t, "edge")
	at := edge.Add(time.Duration(rapid.IntRange(-1, 1).Draw(t, "edgeDelta")) * time.Second)
	unanswered := m.state == StateNew
	overdue := unanswered && at.After(m.ackBy)
	atRisk := unanswered && !at.Before(m.ackBy.Add(-lead))
	if lead <= 0 {
		atRisk = overdue
	}
	if got := m.o.AcknowledgementOverdue(at); got != overdue {
		t.Fatalf("AcknowledgementOverdue(%v) in %s with ackBy %v = %v, want %v", at, m.state, m.ackBy, got, overdue)
	}
	if got := m.o.AcknowledgementAtRisk(at, lead); got != atRisk {
		t.Fatalf("AcknowledgementAtRisk(%v, %v) in %s with ackBy %v = %v, want %v", at, lead, m.state, m.ackBy, got, atRisk)
	}
}

// observeOrphan: a hold is orphaned only while open, on a NEW or REJECTED order, strictly after
// acknowledgeBy + grace.
func (m *mbOrder) observeOrphan(t *rapid.T) {
	grace := rapid.SampledFrom([]time.Duration{-10 * time.Minute, 0, 30 * time.Minute}).Draw(t, "grace")
	edge := m.ackBy.Add(grace)
	after := edge.Add(time.Duration(rapid.SampledFrom([]int{1, 2, 3600}).Draw(t, "graceDelta")) * time.Second)
	for _, at := range []time.Time{edge.Add(-time.Second), edge, after} {
		want := m.holdOpen() && (m.state == StateNew || m.state == StateRejected) && at.After(edge)
		if got := m.o.HoldOrphaned(at, grace); got != want {
			t.Fatalf("HoldOrphaned(%v, %v) in %s (local %q outcome %q) = %v, want %v", at, grace, m.state, m.local, m.outcome, got, want)
		}
		if want {
			m.cov.ran("ok:observeOrphan:orphaned")
		}
	}
}

// view is what the model says every getter returns.
func (m *mbOrder) view(t *rapid.T) mbView {
	v := mbView{
		Ref: mbRef, Site: mbSite, ShipBy: m.shipBy, AckBy: m.ackBy, Received: m.received,
		Lines: make([]Line, 0, len(m.lines)), SKUs: map[shared.SKU]int{}, State: m.state,
		Local: m.local, HasLocal: m.local != "", HoldOpen: m.holdOpen(), Release: m.releasePending(),
		Outcome: m.outcome, SettledAt: m.settledAt, FailedAt: m.failedAt, Version: m.version, Loaded: m.loaded,
	}
	for _, l := range m.lines {
		v.Lines = append(v.Lines, mbMustLine(t, l))
		v.SKUs[shared.SKU(l.sku)] += l.qty
	}
	if m.local != "" && (m.state == StateSubmitted || m.state == StateAcknowledged || m.state == StateConfirmed) {
		v.Committed, v.HasCommitted = m.local, true
	}
	if m.pending != nil {
		v.Pending, v.HasPending = PendingShipment{ShipmentRef: m.pending.ref, PackageCount: m.pending.count, NotedAt: m.pending.at}, true
	}
	return v
}

// check is the invariant action: the aggregate equals the model; a rebuild through Rehydrate and the
// Restore* calls (what a repository does) equals the model too; and writing through every value the
// aggregate hands out (the local order id, the lines) changes nothing inside it.
func (m *mbOrder) check(t *rapid.T) {
	want := m.view(t)
	if got := mbViewOf(m.o); !reflect.DeepEqual(got, want) {
		t.Fatalf("aggregate disagrees with the model\n got %+v\nwant %+v", got, want)
	}
	o := m.o
	var local *shared.LocalOrderId
	if id := o.LocalOrderId(); id != nil {
		copied := *id
		local = &copied
	}
	r := Rehydrate(o.NetworkRef(), o.SiteId(), o.RequiredShipBy(), o.AcknowledgeBy(), o.ReceivedAt(), o.Lines(), o.State(), local)
	r.RestoreHold(o.HoldOutcome(), o.HoldSettledAt())
	r.RestoreHoldReleaseAttempt(o.HoldReleaseAttemptedAt())
	if p, ok := o.PendingShipment(); ok {
		r.RestorePendingShipment(p)
	}
	r.RestoreVersion(o.Version())
	rehydrated := want
	rehydrated.Loaded = true
	if got := mbViewOf(r); !reflect.DeepEqual(got, rehydrated) {
		t.Fatalf("Rehydrate + Restore* lost a fact\n got %+v\nwant %+v", got, rehydrated)
	}
	if id := o.LocalOrderId(); id != nil {
		*id = "tampered"
	}
	if lines := o.Lines(); len(lines) > 0 {
		lines[0] = Line{}
	}
	if got := mbViewOf(o); !reflect.DeepEqual(got, want) {
		t.Fatalf("a value handed out by the aggregate is shared with it\n got %+v\nwant %+v", got, want)
	}
}

func (m *mbOrder) labels() []string {
	out := []string{"state:" + string(m.state)}
	if m.holdOpen() {
		out = append(out, "hold:open:"+string(m.state))
	}
	if m.outcome != "" {
		out = append(out, "hold:"+string(m.outcome))
	}
	if m.pending != nil {
		out = append(out, "pending:"+string(m.state))
	}
	if !m.failedAt.IsZero() {
		out = append(out, "failedRelease")
	}
	if m.untranslatable {
		out = append(out, "untranslatable:"+string(m.state))
	}
	if m.networkAck {
		out = append(out, "networkAck")
	}
	return out
}

func (m *mbOrder) actions() map[string]func(*rapid.T) {
	return map[string]func(*rapid.T){
		"submit":                 m.submit,
		"confirmAcknowledgement": m.confirmAcknowledgement,
		"acknowledge":            m.acknowledge,
		"reject":                 m.reject,
		"linkLocalOrder":         m.linkLocalOrder,
		"recordHold":             m.recordHold,
		"settleHold":             m.settleHold,
		"noteFailedRelease":      m.noteFailedRelease,
		"checkConfirmable":       m.checkConfirmable,
		"confirmShipment":        m.confirmShipment,
		"noteShipment":           m.noteShipment,
		"dropPending":            m.dropPending,
		"advanceVersion":         m.advanceVersion,
		"restoreVersion":         m.restoreVersion,
		"tick":                   m.tick,
		"observeClock":           m.observeClock,
		"observeOrphan":          m.observeOrphan,
		"observeOrphanAgain":     m.observeOrphan,
		"advance":                m.advance,
		"advanceAgain":           m.advance,
	}
}

func runNetworkOrderModel(t *rapid.T, cov *modelCoverage) {
	m := mbNewOrder(t, cov)
	cov.repeat(t, m.actions(), m.check, m.labels)
}

// TestNetworkOrderModelProp drives one NetworkOrder (received through any of the four constructors, with
// or without the network's own acknowledgeBy) through every command, legal and illegal, and checks it
// against the model after every step: each command is accepted exactly from its documented states and
// otherwise refused with its documented error leaving the aggregate untouched; the first hold id and the
// first early shipment win; a settled hold never changes; CONFIRMED and REJECTED are terminal; every
// read (deadlines, at-risk, orphaned, the committed id, the SKU projection) matches the model; and the
// repository's rebuild (Rehydrate + Restore*) and every handed-out value preserve the aggregate.
func TestNetworkOrderModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runNetworkOrderModel(t, nil) })
}

// TestNetworkOrderModelPropCoverage is the generator check of TestNetworkOrderModelProp at rapid's default
// checks (gremlins runs without -rapid.checks): every action ran, every command was both accepted and
// refused, and every state, hold outcome and pending-shipment position was reached. Three runs are
// pooled into one count.
func TestNetworkOrderModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	for range 3 {
		rapid.Check(t, func(t *rapid.T) { runNetworkOrderModel(t, cov) })
	}
	commands := []string{"submit", "confirmAcknowledgement", "acknowledge", "reject", "linkLocalOrder", "recordHold",
		"settleHold", "noteFailedRelease", "checkConfirmable", "confirmShipment", "noteShipment"}
	outcomes := []string{"ok:confirmShipment:usedPending", "ok:noteShipment:firstWins", "ok:observeOrphan:orphaned"}
	for _, c := range commands {
		outcomes = append(outcomes, "ok:"+c, "refused:"+c)
	}
	states := []string{"state:NEW", "state:SUBMITTED", "state:ACKNOWLEDGED", "state:REJECTED", "state:CONFIRMED",
		"hold:open:NEW", "hold:open:SUBMITTED", "hold:open:ACKNOWLEDGED", "hold:open:REJECTED", "hold:open:CONFIRMED",
		"hold:CANCELLED", "hold:ALREADY_RELEASED", "hold:RELEASED",
		"pending:SUBMITTED", "pending:ACKNOWLEDGED", "pending:REJECTED", "failedRelease",
		"untranslatable:REJECTED", "untranslatable:CONFIRMED", "networkAck"}
	cov.require(t, outcomes, states)
	t.Logf("actions %v\nstates %v", cov.actions, cov.states)
}
