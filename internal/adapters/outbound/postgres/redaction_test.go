package postgres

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

func TestSinkOutboxRelayIsRedacted(t *testing.T) {
	out := sinkLogs(t)
	relay := &OutboxRelay{logger: slog.Default(), maxAttempts: 3}
	relay.logSendFailure(context.Background(), pendingRow{id: 1}, 3, sinkLeak())
	sinkAssert(t, out, "outbox")
}
