package networkorder

import (
	"testing"
	"time"
)

// TestAcknowledgementAtRisk is the warning window of ADR 0040: an order still
// NEW is at risk from acknowledgeBy-lead on, and stays at risk once overdue.
// A zero lead keeps the overdue-only rule of AcknowledgementOverdue.
func TestAcknowledgementAtRisk(t *testing.T) {
	const lead = 2 * time.Hour
	o := mustReceive(t)
	deadline := o.AcknowledgeBy()

	cases := []struct {
		name string
		now  time.Time
		lead time.Duration
		want bool
	}{
		{"before the lead", deadline.Add(-lead - time.Nanosecond), lead, false},
		{"at the lead", deadline.Add(-lead), lead, true},
		{"between the lead and the deadline", deadline.Add(-time.Hour), lead, true},
		{"at the deadline", deadline, lead, true},
		{"overdue", deadline.Add(time.Hour), lead, true},
		{"zero lead, inside the window", deadline.Add(-time.Hour), 0, false},
		{"zero lead, at the deadline", deadline, 0, false},
		{"zero lead, overdue", deadline.Add(time.Nanosecond), 0, true},
		{"negative lead is treated as zero", deadline.Add(-time.Minute), -lead, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := o.AcknowledgementAtRisk(tc.now, tc.lead); got != tc.want {
				t.Fatalf("AcknowledgementAtRisk(%v, %v) = %t, want %t", tc.now.Sub(deadline), tc.lead, got, tc.want)
			}
		})
	}
}

func TestAcknowledgementAtRisk_NeverForAnAnsweredOrder(t *testing.T) {
	o := mustReceive(t)
	deadline := o.AcknowledgeBy()
	if err := o.Acknowledge(); err != nil {
		t.Fatalf("Acknowledge: %v", err)
	}
	for _, now := range []time.Time{deadline.Add(-time.Hour), deadline, deadline.Add(72 * time.Hour)} {
		if o.AcknowledgementAtRisk(now, 2*time.Hour) {
			t.Fatalf("a non-NEW order must never be at risk (now = deadline%+v)", now.Sub(deadline))
		}
	}
}
