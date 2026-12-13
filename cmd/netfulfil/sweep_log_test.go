package main

import (
	"strings"
	"testing"

	"github.com/claudioed/network-fulfillment/internal/application/usecases"
)

// TestLogSweepResult: WARN means an SLA was missed (overdue > 0); a warning
// inside the lead is INFO, so an alert on the WARN is not paged before a miss.
func TestLogSweepResult(t *testing.T) {
	cases := []struct {
		name      string
		res       usecases.SweepResult
		warn      bool
		info      bool
		quietWhen bool
	}{
		{"nothing at risk logs nothing", usecases.SweepResult{Examined: 3}, false, false, true},
		{"approaching only is INFO", usecases.SweepResult{Examined: 3, AtRisk: 2, Approaching: 2}, false, true, false},
		{"overdue is WARN", usecases.SweepResult{Examined: 3, AtRisk: 1, Overdue: 1}, true, false, false},
		{"both: WARN for overdue, INFO for approaching", usecases.SweepResult{Examined: 3, AtRisk: 2, Approaching: 1, Overdue: 1}, true, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logger, logs := testLogger()
			logSweepResult(logger, tc.res)
			out := logs.String()
			if got := strings.Contains(out, "level=WARN msg=\"acknowledgement deadlines missed\""); got != tc.warn {
				t.Errorf("WARN = %v, want %v; logs:\n%s", got, tc.warn, out)
			}
			if got := strings.Contains(out, "level=INFO msg=\"acknowledgement deadlines approaching\""); got != tc.info {
				t.Errorf("INFO = %v, want %v; logs:\n%s", got, tc.info, out)
			}
			if tc.quietWhen && out != "" {
				t.Errorf("want no log line, got:\n%s", out)
			}
		})
	}
}
