package retailnetwork

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

// The query reaches the network, but neither the client span nor a transport
// error text repeats it.
func TestClientKeepsTheQueryOutOfSpansAndErrors(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	const secret = "query-value-that-must-not-leak"
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		got = r.URL.Query().Get("vendorId")
	}))
	defer srv.Close()

	c, err := newAPIClient(clientConfig{baseURL: srv.URL, vendorID: secret, maxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	rq := request{op: "probe", method: http.MethodGet, path: []string{"probe"}, query: c.vendorQuery()}
	if _, err := c.do(context.Background(), rq); err != nil {
		t.Fatal(err)
	}
	if got != secret {
		t.Errorf("the network got vendorId = %q", got)
	}
	srv.Close()
	if _, err := c.do(context.Background(), rq); err == nil || strings.Contains(err.Error(), secret) {
		t.Errorf("transport error = %v, want one without the query", err)
	}

	spans := rec.Ended()
	if len(spans) == 0 {
		t.Fatal("no client span")
	}
	for _, s := range spans {
		dump := s.Status().Description
		for _, kv := range s.Attributes() {
			dump += " " + kv.Value.String()
		}
		for _, e := range s.Events() {
			for _, kv := range e.Attributes {
				dump += " " + kv.Value.String()
			}
		}
		if strings.Contains(dump, secret) {
			t.Errorf("span %q carries the query: %s", s.Name(), dump)
		}
	}
}
