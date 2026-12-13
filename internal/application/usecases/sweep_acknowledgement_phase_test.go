package usecases_test

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/network-fulfillment/internal/application/usecases"
	"github.com/claudioed/network-fulfillment/internal/domain/networkorder"
	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

// TestSweep_WarningLeadMapsThePhase: with a lead, an order inside the lead is
// reported APPROACHING, an overdue one OVERDUE, and one before the lead (or
// already answered) is not reported (ADR 0040).
func TestSweep_WarningLeadMapsThePhase(t *testing.T) {
	f := newFixture(true)
	pub := &recordingPublisher{}
	local := shared.LocalOrderId("ord-held")
	save := func(ref shared.NetworkRef, ackBy time.Time, state networkorder.State) {
		t.Helper()
		o := networkorder.Rehydrate(ref, "site-1", now().Add(48*time.Hour), ackBy, now().Add(-20*time.Hour),
			[]networkorder.Line{mustLine(t)}, state, &local)
		if err := f.orders.Save(context.Background(), o); err != nil {
			t.Fatalf("Save %s: %v", ref, err)
		}
	}
	save("po-soon", now().Add(90*time.Minute), networkorder.StateNew)
	save("po-late", now().Add(-time.Minute), networkorder.StateNew)
	save("po-early", now().Add(3*time.Hour), networkorder.StateNew)

	sweep := &usecases.SweepAcknowledgementDeadlines{
		Orders: f.orders, Events: pub, Clock: fixedClock{t: now()}, WarningLead: 2 * time.Hour,
	}
	res, err := sweep.Execute(context.Background())
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	got := map[shared.NetworkRef]shared.AcknowledgementRiskPhase{}
	for _, e := range pub.events {
		ar, ok := e.(shared.AcknowledgementDeadlineAtRisk)
		if !ok {
			t.Fatalf("event %T, want AcknowledgementDeadlineAtRisk", e)
		}
		got[ar.NetworkRef] = ar.Phase
	}
	want := map[shared.NetworkRef]shared.AcknowledgementRiskPhase{
		"po-soon": shared.AcknowledgementRiskApproaching,
		"po-late": shared.AcknowledgementRiskOverdue,
	}
	if len(got) != len(want) || got["po-soon"] != want["po-soon"] || got["po-late"] != want["po-late"] {
		t.Fatalf("phases = %v, want %v", got, want)
	}
	if res.AtRisk != 2 {
		t.Fatalf("AtRisk = %d, want 2", res.AtRisk)
	}
	if res.Overdue != 1 || res.Approaching != 1 {
		t.Fatalf("Overdue = %d, Approaching = %d, want 1 and 1 (po-late, po-soon)", res.Overdue, res.Approaching)
	}
}

// TestSweep_ZeroLeadIsOverdueOnly: the zero value keeps the overdue-only
// behaviour, and an overdue order still carries phase OVERDUE.
func TestSweep_ZeroLeadIsOverdueOnly(t *testing.T) {
	f := newFixture(true)
	pub := &recordingPublisher{}
	local := shared.LocalOrderId("ord-held")
	for ref, ackBy := range map[shared.NetworkRef]time.Time{"po-soon": now().Add(time.Minute), "po-late": now().Add(-time.Minute)} {
		o := networkorder.Rehydrate(ref, "site-1", now().Add(48*time.Hour), ackBy, now().Add(-20*time.Hour),
			[]networkorder.Line{mustLine(t)}, networkorder.StateNew, &local)
		if err := f.orders.Save(context.Background(), o); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}
	sweep := &usecases.SweepAcknowledgementDeadlines{Orders: f.orders, Events: pub, Clock: fixedClock{t: now()}}
	if _, err := sweep.Execute(context.Background()); err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if len(pub.events) != 1 {
		t.Fatalf("events = %d, want 1 (overdue only): %+v", len(pub.events), pub.events)
	}
	ar := pub.events[0].(shared.AcknowledgementDeadlineAtRisk)
	if ar.NetworkRef != "po-late" || ar.Phase != shared.AcknowledgementRiskOverdue {
		t.Fatalf("event = %+v, want po-late OVERDUE", ar)
	}
}

// TestSweep_PhaseAtTheBoundaries pins the exact instants: at acknowledgeBy the
// order is still inside its window (AcknowledgementOverdue is strict After),
// so APPROACHING; one nanosecond later it is OVERDUE.
func TestSweep_PhaseAtTheBoundaries(t *testing.T) {
	const lead = 2 * time.Hour
	cases := []struct {
		name  string
		ackBy time.Time
		lead  time.Duration
		want  shared.AcknowledgementRiskPhase // "" = no event
	}{
		{"one ns before the lead", now().Add(lead + time.Nanosecond), lead, ""},
		{"exactly at the lead", now().Add(lead), lead, shared.AcknowledgementRiskApproaching},
		{"exactly at the deadline", now(), lead, shared.AcknowledgementRiskApproaching},
		{"one ns past the deadline", now().Add(-time.Nanosecond), lead, shared.AcknowledgementRiskOverdue},
		{"zero lead, exactly at the deadline", now(), 0, ""},
		{"zero lead, one ns past the deadline", now().Add(-time.Nanosecond), 0, shared.AcknowledgementRiskOverdue},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(true)
			pub := &recordingPublisher{}
			local := shared.LocalOrderId("ord-held")
			o := networkorder.Rehydrate("po-b", "site-1", now().Add(48*time.Hour), tc.ackBy, now().Add(-20*time.Hour),
				[]networkorder.Line{mustLine(t)}, networkorder.StateNew, &local)
			if err := f.orders.Save(context.Background(), o); err != nil {
				t.Fatalf("Save: %v", err)
			}
			sweep := &usecases.SweepAcknowledgementDeadlines{
				Orders: f.orders, Events: pub, Clock: fixedClock{t: now()}, WarningLead: tc.lead,
			}
			if _, err := sweep.Execute(context.Background()); err != nil {
				t.Fatalf("sweep: %v", err)
			}
			var got shared.AcknowledgementRiskPhase
			switch len(pub.events) {
			case 0:
			case 1:
				got = pub.events[0].(shared.AcknowledgementDeadlineAtRisk).Phase
			default:
				t.Fatalf("events = %d, want at most 1", len(pub.events))
			}
			if got != tc.want {
				t.Fatalf("phase = %q, want %q", got, tc.want)
			}
		})
	}
}
