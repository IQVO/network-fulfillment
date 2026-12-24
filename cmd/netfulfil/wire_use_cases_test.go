package main

import (
	"testing"
	"time"
)

// TestWireUseCases_TheParsedLeadReachesTheSweep: the composition root hands
// ACK_DEADLINE_WARNING_LEAD to the sweep it builds, not just to the boot log
// (ADR 0040). Unset is the 2h default.
func TestWireUseCases_TheParsedLeadReachesTheSweep(t *testing.T) {
	cases := []struct {
		name string
		env  string
		want time.Duration
	}{
		{"30m reaches the sweep", "30m", 30 * time.Minute},
		{"unset is 2h", "", 2 * time.Hour},
		{"0 is overdue only", "0", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logger, _ := testLogger()
			get := func(k string) string {
				if k == "ACK_DEADLINE_WARNING_LEAD" {
					return tc.env
				}
				return ""
			}
			_, sweep, _ := wireUseCases(get, logger, nil, nil, nil, nil, nil, nil)
			if sweep.WarningLead != tc.want {
				t.Fatalf("sweep.WarningLead = %v, want %v", sweep.WarningLead, tc.want)
			}
		})
	}
}
