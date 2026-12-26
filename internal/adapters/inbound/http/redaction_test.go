package http

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"testing"
)

const sinkSecret = "s3cret@example.test"

// sinkLeak is an unexpected error whose text quotes a request's query string.
func sinkLeak() error {
	return fmt.Errorf("lookup: %w", &url.Error{Op: "Get", URL: "http://upstream/x?email=" + sinkSecret, Err: errors.New("refused")})
}

// sinkLogs routes the default logger into a buffer for the rest of the test.
func sinkLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var out bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&out, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &out
}

// sinkAssert fails unless msg was logged without the quoted value.
func sinkAssert(t *testing.T, out *bytes.Buffer, msg string) {
	t.Helper()
	if got := out.String(); !strings.Contains(got, msg) || !strings.Contains(got, "lookup: ") || strings.Contains(got, sinkSecret) {
		t.Fatalf("log = %q, want %q without the query string", got, msg)
	}
}

func TestSinkReadinessIsRedacted(t *testing.T) {
	out := sinkLogs(t)
	NewReadiness(0, 0, Dependency{Name: "db", Check: func(context.Context) error { return sinkLeak() }}).Failing(context.Background())
	sinkAssert(t, out, "readiness: dependency is not ready")
}
