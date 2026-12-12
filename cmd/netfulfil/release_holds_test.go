package main

import (
	"os"
	"strings"
	"testing"

	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/memory"
	"github.com/claudioed/network-fulfillment/internal/application/usecases"
)

// ADR 0039: the release pass's one knob, HOLD_RELEASE_BATCH.
func TestHoldReleaseBatch(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want int
		warn bool
	}{
		{"unset uses the documented default", "", usecases.DefaultHoldReleaseBatch, false},
		{"explicit cap", "25", 25, false},
		{"the documented maximum is kept", "1000", usecases.MaxHoldReleaseBatch, false},
		{"above the maximum is clamped and warns", "100000", usecases.MaxHoldReleaseBatch, true},
		{"one above the maximum is clamped and warns", "1001", usecases.MaxHoldReleaseBatch, true},
		{"zero passes through to the use case default", "0", 0, false},
		{"negative falls back and warns", "-1", usecases.DefaultHoldReleaseBatch, true},
		{"garbage falls back and warns", "lots", usecases.DefaultHoldReleaseBatch, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("HOLD_RELEASE_BATCH", tt.raw)
			logger, buf := warnLogger()
			if got := holdReleaseBatch(os.Getenv, logger); got != tt.want {
				t.Fatalf("holdReleaseBatch(%q) = %d, want %d", tt.raw, got, tt.want)
			}
			if warned := strings.Contains(buf.String(), "level=WARN"); warned != tt.warn {
				t.Fatalf("warned = %v, want %v (log: %s)", warned, tt.warn, buf.String())
			}
		})
	}
}

func TestWireReleaseHolds(t *testing.T) {
	t.Setenv("HOLD_RELEASE_BATCH", "7")
	got := wireReleaseHolds(os.Getenv, memory.NewNetworkOrderRepo(), nil, nil, quietLogger())
	if got.Limit != 7 {
		t.Fatalf("Limit = %d, want 7 from HOLD_RELEASE_BATCH", got.Limit)
	}
	if got.Clock == nil || got.Orders == nil || got.Logger == nil {
		t.Fatalf("release pass is missing collaborators: %+v", got)
	}
	if got.UnitOfWork == nil {
		t.Fatal("the release pass always runs in a transaction: the unit of work must be wired")
	}
	if got.Metrics == nil {
		t.Fatal("the release pass must carry its outcome counter")
	}
}

func TestWireReconcile_CarriesTheReleaseCounterAndLogger(t *testing.T) {
	got := wireReconcile(memory.NewNetworkOrderRepo(), nil, nil, nil, nil, quietLogger())
	if got.Metrics == nil || got.Logger == nil {
		t.Fatalf("reconcile must count and log a failed release: %+v", got)
	}
}
