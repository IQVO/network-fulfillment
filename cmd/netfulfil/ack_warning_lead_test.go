package main

import (
	"strings"
	"testing"
	"time"
)

func TestAckDeadlineWarningLead(t *testing.T) {
	cases := []struct {
		name  string
		env   string
		want  time.Duration
		warns bool
	}{
		{"unset is the 2h default", "", 2 * time.Hour, false},
		{"a duration", "30m", 30 * time.Minute, false},
		{"0 is overdue-only", "0", 0, false},
		{"0s is overdue-only", "0s", 0, false},
		{"malformed falls back and warns", "soon", 2 * time.Hour, true},
		{"negative falls back and warns", "-1h", 2 * time.Hour, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logger, logs := testLogger()
			get := func(k string) string {
				if k == "ACK_DEADLINE_WARNING_LEAD" {
					return tc.env
				}
				return ""
			}
			if got := ackDeadlineWarningLead(get, logger); got != tc.want {
				t.Errorf("ackDeadlineWarningLead = %v, want %v", got, tc.want)
			}
			if warned := strings.Contains(logs.String(), "level=WARN"); warned != tc.warns {
				t.Errorf("warned = %v, want %v; logs:\n%s", warned, tc.warns, logs)
			}
		})
	}
}
