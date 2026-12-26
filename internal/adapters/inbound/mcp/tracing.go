package mcp

import (
	"context"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// tracerName is the OTel instrumentation scope for MCP tool spans.
const tracerName = "github.com/claudioed/network-fulfillment/internal/adapters/inbound/mcp"

// traceToolCalls opens one span per tools/call, including calls the SDK
// refuses before a handler runs. The span records that a call failed, never
// its error text, which quotes client arguments.
func traceToolCalls(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		if method != "tools/call" {
			return next(ctx, method, req)
		}
		name := "unknown"
		if p, ok := req.GetParams().(*mcp.CallToolParamsRaw); ok {
			name = spanToolName(p.Name)
		}
		ctx, span := otel.Tracer(tracerName).Start(ctx, "mcp.tool "+name,
			trace.WithAttributes(attribute.String("mcp.tool", name)))
		defer span.End()

		res, err := next(ctx, method, req)
		result, _ := res.(*mcp.CallToolResult)
		if err != nil || (result != nil && result.IsError) {
			span.SetStatus(codes.Error, "tool call failed")
		}
		return res, err
	}
}

// spanToolName bounds the span name's cardinality: the tool name is chosen by
// the client, so anything this server does not offer is "unknown".
func spanToolName(name string) string {
	switch name {
	case "get_network_order", "list_network_orders", "get_acknowledgement_report", "list_capability_offers":
		return name
	default:
		return "unknown"
	}
}
