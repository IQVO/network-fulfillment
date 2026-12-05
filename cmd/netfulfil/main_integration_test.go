//go:build integration

package main

import (
	"os"
	"testing"
)

// TestMain sets the OpenTelemetry SDK's own switches ONCE for the whole binary.
// The SDK reads them from the process environment (not through run()'s injected
// lookup), they are identical for every test, and there is no collector here:
// they keep the exporters from retrying a dial to localhost:4317 at shutdown.
func TestMain(m *testing.M) {
	for k, v := range map[string]string{
		"OTEL_SDK_DISABLED":     "true",
		"OTEL_TRACES_EXPORTER":  "none",
		"OTEL_METRICS_EXPORTER": "none",
	} {
		if err := os.Setenv(k, v); err != nil {
			panic(err)
		}
	}
	os.Exit(m.Run())
}
