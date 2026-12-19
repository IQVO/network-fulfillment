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
