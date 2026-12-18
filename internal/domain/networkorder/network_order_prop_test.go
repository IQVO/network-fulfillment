package networkorder

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

var propEpoch = time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC)

func propDuration(t *rapid.T, label string, minSec, maxSec int) time.Duration {
	return time.Duration(rapid.IntRange(minSec, maxSec).Draw(t, label)) * time.Second
}

func propLines(t *rapid.T) []Line {
	n := rapid.IntRange(1, 5).Draw(t, "lineCount")
	lines := make([]Line, 0, n)
	for i := 0; i < n; i++ {
		l, err := NewLine(
			shared.NetworkLineRef(fmt.Sprintf("l%d", i)),
			shared.NetworkProductId(fmt.Sprintf("asin-%d", rapid.IntRange(1, 3).Draw(t, "asin"))),
			shared.SKU(fmt.Sprintf("sku-%d", rapid.IntRange(1, 3).Draw(t, "sku"))),
			rapid.IntRange(1, 50).Draw(t, "qty"),
		)
		if err != nil {
			t.Fatalf("NewLine: %v", err)
		}
		lines = append(lines, l)
	}
	return lines
}

// TestNewLineValidatesEveryFieldProp: NewLine succeeds exactly when the line ref, the product id and the
// SKU are non-empty and the quantity is positive; otherwise it reports the first failing field in the
// documented order and builds nothing.
func TestNewLineValidatesEveryFieldProp(t *testing.T) {
	text := rapid.SampledFrom([]string{"", "x", "ASIN-1", " "})
	rapid.Check(t, func(t *rapid.T) {
		ref, product, sku := text.Draw(t, "ref"), text.Draw(t, "product"), text.Draw(t, "sku")
		qty := rapid.IntRange(-3, 1000).Draw(t, "qty")
		var want error
		switch {
		case ref == "":
			want = shared.ErrEmptyNetworkLineRef
		case product == "":
			want = shared.ErrEmptyNetworkProductId
		case sku == "":
			want = shared.ErrUnknownProduct
		case qty <= 0:
			want = shared.ErrNonPositiveQuantity
		}
		l, err := NewLine(shared.NetworkLineRef(ref), shared.NetworkProductId(product), shared.SKU(sku), qty)
		if !errors.Is(err, want) || (want == nil && err != nil) {
			t.Fatalf("NewLine(%q,%q,%q,%d) err = %v, want %v", ref, product, sku, qty, err, want)
		}
		if want != nil {
			if l != (Line{}) {
				t.Fatalf("a refused line is not the zero line: %+v", l)
			}
			return
		}
		if string(l.NetworkLineRef()) != ref || string(l.NetworkProductId()) != product || string(l.SKU()) != sku || l.Quantity() != qty {
			t.Fatalf("line %+v does not carry its inputs", l)
		}
	})
}

// TestParseStateAndHoldOutcomeRoundTripProp: the closed vocabularies parse exactly their own spelling
// (no trimming, no case folding), and everything else is refused with the vocabulary's error.
func TestParseStateAndHoldOutcomeRoundTripProp(t *testing.T) {
	states := []State{StateNew, StateSubmitted, StateAcknowledged, StateRejected, StateConfirmed}
	outcomes := []HoldOutcome{HoldCancelled, HoldAlreadyReleased, HoldReleased}
	rapid.Check(t, func(t *rapid.T) {
		s := rapid.SampledFrom(states).Draw(t, "state")
		if got, err := ParseState(string(s)); err != nil || got != s {
			t.Fatalf("ParseState(%q) = %q, %v", s, got, err)
		}
		o := rapid.SampledFrom(outcomes).Draw(t, "outcome")
		if got, err := ParseHoldOutcome(string(o)); err != nil || got != o {
			t.Fatalf("ParseHoldOutcome(%q) = %q, %v", o, got, err)
		}
		raw := rapid.String().Draw(t, "raw")
		_, serr := ParseState(raw)
		_, oerr := ParseHoldOutcome(raw)
		isState, isOutcome := false, false
		for _, v := range states {
			isState = isState || string(v) == raw
		}
		for _, v := range outcomes {
			isOutcome = isOutcome || string(v) == raw
		}
		if isState != (serr == nil) || (!isState && !errors.Is(serr, ErrUnknownState)) {
			t.Fatalf("ParseState(%q) err = %v, known = %v", raw, serr, isState)
		}
		if isOutcome != (oerr == nil) || (!isOutcome && !errors.Is(oerr, ErrUnknownHoldOutcome)) {
			t.Fatalf("ParseHoldOutcome(%q) err = %v, known = %v", raw, oerr, isOutcome)
		}
	})
}

// TestReceiveDeadlinesAndProjectionProp: an order is received NEW with the network's own acknowledgeBy or,
// absent one, receivedAt + 24h; an empty ref is refused, and so are no lines (except for the untranslatable
// constructor, which builds a lineless order); SKUQuantities sums the quantities per SKU and Lines hands out
// a copy.
func TestReceiveDeadlinesAndProjectionProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		received := propEpoch.Add(propDuration(t, "receivedOffset", 0, 86400))
		var ackBy time.Time
		if rapid.Bool().Draw(t, "hasAckBy") {
			ackBy = received.Add(propDuration(t, "ackOffset", -3600, 200000))
		}
		shipBy := received.Add(propDuration(t, "shipOffset", 0, 400000))
		lines := propLines(t)
		o, err := ReceiveBy("po-1", "site-1", shipBy, lines, received, ackBy)
		if err != nil {
			t.Fatalf("ReceiveBy: %v", err)
		}
		wantAck := received.Add(AcknowledgementWindow)
		if !ackBy.IsZero() {
			wantAck = ackBy
		}
		if o.State() != StateNew || !o.AcknowledgeBy().Equal(wantAck) || !o.ReceivedAt().Equal(received) || !o.RequiredShipBy().Equal(shipBy) {
			t.Fatalf("received order = %s ack %v, want NEW ack %v", o.State(), o.AcknowledgeBy(), wantAck)
		}
		propCheckProjection(t, o, lines)
		propCheckReceiveRefusals(t, shipBy, received, ackBy, wantAck, lines)
	})
}

func propCheckProjection(t *rapid.T, o *NetworkOrder, lines []Line) {
	want := map[shared.SKU]int{}
	total := 0
	for _, l := range lines {
		want[l.SKU()] += l.Quantity()
		total += l.Quantity()
	}
	got, sum := o.SKUQuantities(), 0
	for sku, q := range got {
		sum += q
		if q != want[sku] {
			t.Fatalf("SKUQuantities[%s] = %d, want %d", sku, q, want[sku])
		}
	}
	if len(got) != len(want) || sum != total {
		t.Fatalf("SKUQuantities = %v, want %v", got, want)
	}
	copied := o.Lines()
	copied[0] = Line{}
	if o.Lines()[0] == (Line{}) {
		t.Fatal("Lines returned the aggregate's own slice")
	}
}

func propCheckReceiveRefusals(t *rapid.T, shipBy, received, ackBy, wantAck time.Time, lines []Line) {
	if _, err := ReceiveBy("", "site-1", shipBy, lines, received, ackBy); !errors.Is(err, shared.ErrEmptyNetworkRef) {
		t.Fatalf("empty ref err = %v", err)
	}
	if _, err := ReceiveBy("po-1", "site-1", shipBy, nil, received, ackBy); !errors.Is(err, shared.ErrNoLines) {
		t.Fatalf("no lines err = %v", err)
	}
	u, err := ReceiveUntranslatableBy("po-1", "site-1", shipBy, received, ackBy)
	if err != nil || u.State() != StateNew || len(u.Lines()) != 0 || !u.AcknowledgeBy().Equal(wantAck) {
		t.Fatalf("untranslatable = %v, %v", u, err)
	}
	if _, err := ReceiveUntranslatableBy("", "site-1", shipBy, received, ackBy); !errors.Is(err, shared.ErrEmptyNetworkRef) {
		t.Fatalf("untranslatable empty ref err = %v", err)
	}
}

// TestAcknowledgementClockProp: only an unanswered (NEW) order is ever overdue or at risk. It is overdue
// strictly after acknowledgeBy; it is at risk from acknowledgeBy - lead on (inclusive) and, for a lead of
// zero or less, exactly when overdue. A non-NEW order is never either.
func TestAcknowledgementClockProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		o, err := Receive("po-1", "site-1", propEpoch.Add(72*time.Hour), propLines(t), propEpoch)
		if err != nil {
			t.Fatalf("Receive: %v", err)
		}
		if rapid.Bool().Draw(t, "answered") {
			if err := o.Submit(); err != nil {
				t.Fatalf("Submit: %v", err)
			}
		}
		lead := propDuration(t, "lead", -600, 7200)
		now := propClockInstant(t, o.AcknowledgeBy(), lead)
		deadline, isNew := o.AcknowledgeBy(), o.State() == StateNew
		if got, want := o.AcknowledgementOverdue(now), isNew && now.After(deadline); got != want {
			t.Fatalf("overdue(now=%v, deadline=%v, %s) = %v, want %v", now, deadline, o.State(), got, want)
		}
		want := isNew && !now.Before(deadline.Add(-lead))
		if lead <= 0 {
			want = isNew && now.After(deadline)
		}
		if got := o.AcknowledgementAtRisk(now, lead); got != want {
			t.Fatalf("atRisk(now=%v, deadline=%v, lead=%v, %s) = %v, want %v", now, deadline, lead, o.State(), got, want)
		}
		if o.AcknowledgementOverdue(now) && !o.AcknowledgementAtRisk(now, lead) {
			t.Fatalf("an overdue order must also be at risk (lead %v)", lead)
		}
	})
}

// propClockInstant draws "now" near the deadline, half of the time exactly on an instant where a comparison
// flips: acknowledgeBy or acknowledgeBy - lead, give or take a second.
func propClockInstant(t *rapid.T, deadline time.Time, lead time.Duration) time.Time {
	if rapid.Bool().Draw(t, "onTheEdge") {
		edge := rapid.SampledFrom([]time.Time{deadline, deadline.Add(-lead)}).Draw(t, "edge")
		return edge.Add(time.Duration(rapid.IntRange(-1, 1).Draw(t, "edgeDelta")) * time.Second)
	}
	return deadline.Add(propDuration(t, "nowOffset", -7200, 7200))
}

// pbtOrder is the oracle for one NetworkOrder: the lifecycle state, the hold, the pending shipment and the
// version bookkeeping, restated from the documented rules. It never reads the aggregate to decide what to
// expect; check() compares the two after every action.
type pbtOrder struct {
	o        *NetworkOrder
	lines    int
	state    State
	local    string // "" = none
	outcome  HoldOutcome
	pending  string // pending shipment ref, "" = none
	pendCnt  int
	failedAt time.Time
	version  int
	loaded   bool
	now      time.Time
}

func propNewOrder(t *rapid.T) *pbtOrder {
	lines := propLines(t)
	o, err := Receive("po-1", "site-1", propEpoch.Add(72*time.Hour), lines, propEpoch)
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}
	m := &pbtOrder{o: o, lines: len(lines), state: StateNew, now: propEpoch}
	// Half of the runs start already SUBMITTED, so the actions only legal there (an early shipment noted, then
	// a second one, the acknowledgement) are reached before a random walk rejects the order.
	if rapid.Bool().Draw(t, "startSubmitted") {
		m.submit(t)
	}
	return m
}

func (m *pbtOrder) tick(t *rapid.T) time.Time {
	m.now = m.now.Add(propDuration(t, "tickSec", 1, 7200))
	return m.now
}

// expect asserts the verdict of one action: a refusal wraps want (and the aggregate is checked unchanged
// by check()), success is nil.
func (m *pbtOrder) expect(t *rapid.T, action string, got, want error) {
	if !errors.Is(got, want) || (want == nil && got != nil) {
		t.Fatalf("%s in %s: got %v, want %v", action, m.state, got, want)
	}
}

func (m *pbtOrder) submit(t *rapid.T) {
	var want error
	if m.state != StateNew {
		want = ErrAlreadyAnswered
	}
	m.expect(t, "Submit", m.o.Submit(), want)
	if want == nil {
		m.state = StateSubmitted
	}
}

func (m *pbtOrder) confirmAcknowledgement(t *rapid.T) {
	var want error
	if m.state != StateSubmitted {
		want = ErrNotSubmitted
	}
	m.expect(t, "ConfirmAcknowledgement", m.o.ConfirmAcknowledgement(), want)
	if want == nil {
		m.state = StateAcknowledged
	}
}

func (m *pbtOrder) acknowledge(t *rapid.T) {
	var want error
	if m.state != StateNew {
		want = ErrAlreadyAnswered
	}
	m.expect(t, "Acknowledge", m.o.Acknowledge(), want)
	if want == nil {
		m.state = StateAcknowledged
	}
}

func (m *pbtOrder) reject(t *rapid.T) {
	var want error
	if m.state != StateNew && m.state != StateSubmitted {
		want = ErrAlreadyAnswered
	}
	m.expect(t, "Reject", m.o.Reject(), want)
	if want == nil {
		m.state = StateRejected
	}
}

// link applies the one-to-one mapping rule shared by LinkLocalOrder and RecordHold: the same id again is a
// no-op, a different one is refused, a first one is stored.
func (m *pbtOrder) link(id string) error {
	if m.local != "" && m.local != id {
		return ErrLocalOrderAlreadyLinked
	}
	m.local = id
	return nil
}

func (m *pbtOrder) linkLocalOrder(t *rapid.T) {
	id := rapid.SampledFrom([]string{"ord-1", "ord-2"}).Draw(t, "linkId")
	var want error
	if m.state != StateSubmitted && m.state != StateAcknowledged {
		want = ErrNotAcknowledged
	} else {
		want = m.link(id)
	}
	m.expect(t, "LinkLocalOrder", m.o.LinkLocalOrder(shared.LocalOrderId(id)), want)
}

func (m *pbtOrder) recordHold(t *rapid.T) {
	id := rapid.SampledFrom([]string{"ord-1", "ord-2"}).Draw(t, "holdId")
	var want error
	if m.state != StateNew {
		want = ErrAlreadyAnswered
	} else {
		want = m.link(id)
	}
	m.expect(t, "RecordHold", m.o.RecordHold(shared.LocalOrderId(id)), want)
}

func (m *pbtOrder) settleHold(t *rapid.T) {
	outcome := rapid.SampledFrom([]HoldOutcome{HoldCancelled, HoldAlreadyReleased, HoldReleased, "BOGUS", ""}).Draw(t, "outcome")
	at := m.tick(t)
	var want error
	switch {
	case m.local == "":
		want = ErrNoHold
	case outcome != HoldCancelled && outcome != HoldAlreadyReleased && outcome != HoldReleased:
		want = ErrUnknownHoldOutcome
	case m.outcome != "":
		want = ErrHoldAlreadySettled
	default:
		m.outcome = outcome
	}
	m.expect(t, "SettleHold", m.o.SettleHold(outcome, at), want)
	if want == nil && !m.o.HoldSettledAt().Equal(at) {
		t.Fatalf("HoldSettledAt = %v, want %v", m.o.HoldSettledAt(), at)
	}
}

func (m *pbtOrder) releasePending() bool {
	return m.local != "" && m.outcome == "" && (m.state == StateAcknowledged || m.state == StateConfirmed)
}

func (m *pbtOrder) noteFailedRelease(t *rapid.T) {
	at := m.tick(t)
	var want error
	if !m.releasePending() {
		want = ErrHoldNotPendingRelease
	} else {
		m.failedAt = at
	}
	m.expect(t, "NoteFailedRelease", m.o.NoteFailedRelease(at), want)
}

func (m *pbtOrder) checkConfirmable(t *rapid.T) {
	var want error
	if m.state != StateAcknowledged {
		want = ErrConfirmBeforeAcknowledge
	}
	m.expect(t, "CheckConfirmable", m.o.CheckConfirmable(), want)
}

func (m *pbtOrder) confirmShipment(t *rapid.T) {
	var want error
	if m.state != StateAcknowledged {
		want = ErrConfirmBeforeAcknowledge
	}
	m.expect(t, "ConfirmShipment", m.o.ConfirmShipment(), want)
	if want == nil {
		m.state = StateConfirmed
		m.pending = ""
		m.pendCnt = 0
	}
}

func (m *pbtOrder) noteShipment(t *rapid.T) {
	ref := rapid.SampledFrom([]string{"", "load-1", "load-2"}).Draw(t, "shipRef")
	count := rapid.IntRange(-2, 6).Draw(t, "packages")
	var want error
	switch {
	case m.state != StateSubmitted:
		want = ErrConfirmBeforeAcknowledge
	case ref == "":
		want = ErrEmptyShipmentRef
	case m.pending == "":
		m.pending, m.pendCnt = ref, max(count, 0)
	}
	m.expect(t, "NoteShipmentBeforeAcknowledge", m.o.NoteShipmentBeforeAcknowledge(ref, count, m.tick(t)), want)
}

func (m *pbtOrder) dropPending(*rapid.T) {
	m.o.DropPendingShipment()
	m.pending, m.pendCnt = "", 0
}

func (m *pbtOrder) advanceVersion(*rapid.T) {
	m.o.AdvanceVersion()
	m.version++
}

func (m *pbtOrder) restoreVersion(t *rapid.T) {
	v := rapid.IntRange(0, 50).Draw(t, "version")
	m.o.RestoreVersion(v)
	m.version, m.loaded = v, true
}

// check compares the aggregate with the oracle after every action: the lifecycle, the hold predicates, the
// read-surface projection, the pending shipment, the version bookkeeping, and that no action ever touches
// the lines or the received deadlines.
func (m *pbtOrder) check(t *rapid.T) {
	o := m.o
	if o.State() != m.state {
		t.Fatalf("state = %s, want %s", o.State(), m.state)
	}
	m.checkHold(t)
	m.checkProjection(t)
	pending, has := o.PendingShipment()
	if has != (m.pending != "") || (has && (pending.ShipmentRef != m.pending || pending.PackageCount != m.pendCnt)) {
		t.Fatalf("pending shipment = %+v (%v), want ref %q count %d", pending, has, m.pending, m.pendCnt)
	}
	if o.Version() != m.version || o.LoadedFromStorage() != m.loaded {
		t.Fatalf("version = %d loaded = %v, want %d %v", o.Version(), o.LoadedFromStorage(), m.version, m.loaded)
	}
	if len(o.Lines()) != m.lines || o.NetworkRef() != "po-1" || !o.ReceivedAt().Equal(propEpoch) || !o.AcknowledgeBy().Equal(propEpoch.Add(AcknowledgementWindow)) {
		t.Fatalf("an action changed the received facts: %d lines, ref %s, ack %v", len(o.Lines()), o.NetworkRef(), o.AcknowledgeBy())
	}
}

func (m *pbtOrder) checkHold(t *rapid.T) {
	o := m.o
	switch id := o.LocalOrderId(); {
	case m.local == "" && id != nil, m.local != "" && (id == nil || string(*id) != m.local):
		t.Fatalf("local order id = %v, want %q", id, m.local)
	}
	open := m.local != "" && m.outcome == ""
	if o.HoldOpen() != open || o.HoldOutcome() != m.outcome || o.ReleasePending() != m.releasePending() {
		t.Fatalf("hold open/outcome/releasePending = %v/%q/%v, want %v/%q/%v",
			o.HoldOpen(), o.HoldOutcome(), o.ReleasePending(), open, m.outcome, m.releasePending())
	}
	if (m.outcome == "") != o.HoldSettledAt().IsZero() {
		t.Fatalf("HoldSettledAt = %v with outcome %q", o.HoldSettledAt(), m.outcome)
	}
	if !o.HoldReleaseAttemptedAt().Equal(m.failedAt) {
		t.Fatalf("HoldReleaseAttemptedAt = %v, want %v", o.HoldReleaseAttemptedAt(), m.failedAt)
	}
	m.checkOrphaned(t, open)
}

// checkOrphaned: a hold is orphaned only while open, on a NEW or REJECTED order, strictly after acknowledgeBy +
// grace (tested on both sides of the instant).
func (m *pbtOrder) checkOrphaned(t *rapid.T, open bool) {
	grace := 30 * time.Minute
	edge := m.o.AcknowledgeBy().Add(grace)
	for _, now := range []time.Time{edge, edge.Add(time.Second)} {
		want := open && (m.state == StateNew || m.state == StateRejected) && now.After(edge)
		if got := m.o.HoldOrphaned(now, grace); got != want {
			t.Fatalf("HoldOrphaned(%v) in %s = %v, want %v", now, m.state, got, want)
		}
	}
}

func (m *pbtOrder) checkProjection(t *rapid.T) {
	o := m.o
	committed := m.state == StateSubmitted || m.state == StateAcknowledged || m.state == StateConfirmed
	switch got := o.CommittedLocalOrderId(); {
	case m.local == "" || !committed:
		if got != nil {
			t.Fatalf("CommittedLocalOrderId = %v for %s (local %q), want nil", *got, m.state, m.local)
		}
	case got == nil || string(*got) != m.local:
		t.Fatalf("CommittedLocalOrderId = %v, want %q", got, m.local)
	}
	overdue := m.state == StateNew && m.now.After(o.AcknowledgeBy())
	if got := o.AcknowledgementOverdue(m.now); got != overdue {
		t.Fatalf("overdue = %v, want %v", got, overdue)
	}
}

// TestNetworkOrderLifecycleProp drives one NetworkOrder through random lifecycle, hold, pending-shipment
// and version actions and checks it against the oracle above: every action is legal only from its documented
// states and otherwise refused with its documented error leaving the aggregate untouched, the first hold id
// and the first early shipment win, a settled hold never changes, and CONFIRMED/REJECTED are terminal.
func TestNetworkOrderLifecycleProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		m := propNewOrder(t)
		t.Repeat(map[string]func(*rapid.T){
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
			"":                       m.check,
		})
	})
}
