package mcp_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/network-fulfillment/internal/adapters/inbound/mcp"
	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/memory"
)

func TestToolCallsAreTracedWithoutClientText(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(tracenoop.NewTracerProvider()) })

	ctx := context.Background()
	serverSide, clientSide := sdkmcp.NewInMemoryTransports()
	server := mcp.NewServer(mcp.Deps{Orders: memory.NewNetworkOrderRepo(), Clock: systemClockStub{}})
	ss, err := server.Connect(ctx, serverSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ss.Close() }()
	cs, err := sdkmcp.NewClient(&sdkmcp.Implementation{Name: "t", Version: "1"}, nil).Connect(ctx, clientSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cs.Close() }()

	const secret = "do-not-repeat"
	call := func(name string, args map[string]any) {
		_, _ = cs.CallTool(ctx, &sdkmcp.CallToolParams{Name: name, Arguments: args})
	}
	call("list_network_orders", map[string]any{})
	call("get_network_order", map[string]any{"networkRef": secret})
	call(secret, nil)

	spans := rec.Ended()
	want := []string{"mcp.tool list_network_orders", "mcp.tool get_network_order", "mcp.tool unknown"}
	if len(spans) != len(want) {
		t.Fatalf("spans = %d, want %d", len(spans), len(want))
	}
	for i, s := range spans {
		if s.Name() != want[i] {
			t.Errorf("span %d = %q, want %q", i, s.Name(), want[i])
		}
		failed := s.Status().Code == codes.Error
		if failed != (i > 0) {
			t.Errorf("span %q error status = %v", s.Name(), failed)
		}
		if dump := s.Name() + s.Status().Description + fmt.Sprint(s.Attributes(), s.Events()); strings.Contains(dump, secret) {
			t.Errorf("span %q quotes client text", s.Name())
		}
	}
}
