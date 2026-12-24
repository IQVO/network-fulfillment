package mcp_test

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/claudioed/network-fulfillment/internal/adapters/inbound/mcp"
	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/memory"
	"github.com/claudioed/network-fulfillment/internal/domain/capabilityoffer"
	"github.com/claudioed/network-fulfillment/internal/domain/networkorder"
	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

var fzNow = time.Date(2026, 9, 23, 8, 0, 0, 0, time.UTC)

// fzStates maps a seeded order's network ref to the state it was driven to.
var fzStates = map[string]networkorder.State{
	"po-new": networkorder.StateNew, "po-sub": networkorder.StateSubmitted, "po-ack": networkorder.StateAcknowledged,
	"po-rej": networkorder.StateRejected, "po-cnf": networkorder.StateConfirmed,
}

var fzStateNames = []string{"NEW", "SUBMITTED", "ACKNOWLEDGED", "REJECTED", "CONFIRMED"}

type fzClock struct{}

func (fzClock) Now() time.Time { return fzNow }

// fzSession serves the real MCP server over in-memory transports, with one order in every lifecycle state and
// two capability offers behind it.
func fzSession(t testing.TB) *sdk.ClientSession {
	t.Helper()
	orders := memory.NewNetworkOrderRepo()
	for ref, state := range fzStates {
		line, err := networkorder.NewLine("1", "ASIN-1", "sku-1", 3)
		if err != nil {
			t.Fatalf("NewLine: %v", err)
		}
		o, err := networkorder.Receive(shared.NetworkRef(ref), "site-1", fzNow.Add(24*time.Hour), []networkorder.Line{line}, fzNow.Add(-time.Hour))
		if err != nil {
			t.Fatalf("Receive: %v", err)
		}
		fzDrive(t, o, state)
		if err := orders.Save(context.Background(), o); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}
	offers := memory.NewCapabilityOfferRepo()
	for _, sku := range []string{"sku-1", "sku-2"} {
		o, err := capabilityoffer.Compute(shared.SKU(sku), "site-1", 10, 4, true, fzNow)
		if err != nil {
			t.Fatalf("Compute: %v", err)
		}
		if err := offers.Save(context.Background(), o); err != nil {
			t.Fatalf("Save offer: %v", err)
		}
	}
	server := mcp.NewServer(mcp.Deps{Orders: orders, Offers: offers, Clock: fzClock{}})
	ct, st := sdk.NewInMemoryTransports()
	ctx := context.Background()
	ss, err := server.Connect(ctx, st, nil)
	if err != nil {
		t.Fatalf("server connect: %v", err)
	}
	t.Cleanup(func() { _ = ss.Close() })
	cs, err := sdk.NewClient(&sdk.Implementation{Name: "fuzz", Version: "0"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

func fzDrive(t testing.TB, o *networkorder.NetworkOrder, state networkorder.State) {
	t.Helper()
	var steps []func() error
	switch state {
	case networkorder.StateSubmitted:
		steps = append(steps, o.Submit)
	case networkorder.StateAcknowledged:
		steps = append(steps, o.Acknowledge)
	case networkorder.StateRejected:
		steps = append(steps, o.Reject)
	case networkorder.StateConfirmed:
		steps = append(steps, o.Acknowledge, o.ConfirmShipment)
	}
	for _, step := range steps {
		if err := step(); err != nil {
			t.Fatalf("drive to %s: %v", state, err)
		}
	}
}

func fzStructured(t *testing.T, res *sdk.CallToolResult) map[string]any {
	t.Helper()
	raw, err := json.Marshal(res.StructuredContent)
	if err != nil {
		t.Fatalf("marshal structured content: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode structured content %s: %v", raw, err)
	}
	return out
}

// FuzzGetNetworkOrderRef: any networkRef either finds exactly the seeded order of that ref (no trimming, no
// case folding) or is a tool error (empty or unknown); never a transport error and never a panic.
func FuzzGetNetworkOrderRef(f *testing.F) {
	for _, s := range []string{"po-new", "po-cnf", "", " ", "PO-NEW", " po-new", "nope", "\x00", "po-new\n"} {
		f.Add(s)
	}
	cs := fzSession(f)
	f.Fuzz(func(t *testing.T, ref string) {
		res, err := cs.CallTool(context.Background(), &sdk.CallToolParams{Name: "get_network_order", Arguments: map[string]any{"networkRef": ref}})
		if err != nil {
			t.Fatalf("get_network_order(%q): transport/protocol error: %v", ref, err)
		}
		_, known := fzStates[ref]
		if res.IsError == known {
			t.Fatalf("get_network_order(%q): IsError = %v, but the ref is seeded = %v", ref, res.IsError, known)
		}
		if res.IsError {
			return
		}
		out := fzStructured(t, res)
		if out["networkRef"] != ref || out["state"] != string(fzStates[ref]) {
			t.Fatalf("get_network_order(%q) returned %v", ref, out)
		}
	})
}

// FuzzListNetworkOrdersState: the call fails exactly when the state filter is non-empty and not one of the five
// states (exact spelling); a successful call returns exactly the seeded orders of that state (all of them for
// no filter), each with that state.
func FuzzListNetworkOrdersState(f *testing.F) {
	for _, s := range append([]string{"", " ", "new", "BOGUS", "NEW ", "\x00"}, fzStateNames...) {
		f.Add(s)
	}
	cs := fzSession(f)
	f.Fuzz(func(t *testing.T, state string) {
		res, err := cs.CallTool(context.Background(), &sdk.CallToolParams{Name: "list_network_orders", Arguments: map[string]any{"state": state}})
		if err != nil {
			t.Fatalf("list_network_orders(%q): transport/protocol error: %v", state, err)
		}
		valid := state == "" || slices.Contains(fzStateNames, state)
		if res.IsError == valid {
			t.Fatalf("list_network_orders(%q): IsError = %v, want %v", state, res.IsError, !valid)
		}
		if res.IsError {
			return
		}
		fzCheckListed(t, state, res)
	})
}

// fzCheckListed: a successful list holds exactly the seeded orders of the filter's state (all of them for no
// filter), each in that state.
func fzCheckListed(t *testing.T, state string, res *sdk.CallToolResult) {
	t.Helper()
	want := 0
	for _, s := range fzStates {
		if state == "" || string(s) == state {
			want++
		}
	}
	listed, _ := fzStructured(t, res)["networkOrders"].([]any)
	if len(listed) != want {
		t.Fatalf("list_network_orders(%q) returned %d orders, want %d", state, len(listed), want)
	}
	for _, item := range listed {
		if got, _ := item.(map[string]any)["state"].(string); state != "" && got != state {
			t.Fatalf("filter %q returned a %s order", state, got)
		}
	}
}

// fzTools are the registered tool names plus one that is not; the fuzzer picks one by index.
var fzTools = []string{"get_network_order", "list_network_orders", "get_capability_offer", "list_capability_offers", "no_such_tool"}

// FuzzToolCallRawArguments: any JSON arguments to any tool name never panic the server and never poison the
// session: a well-formed call afterwards still succeeds.
func FuzzToolCallRawArguments(f *testing.F) {
	for i, s := range []string{`{}`, `{"networkRef":"po-new"}`, `{"state":["x"]}`, `{"networkRef":1e999}`, `[]`, `null`, `"x"`, `{"state":null}`, `{"networkRef":{"a":1}}`} {
		f.Add(uint8(i), []byte(s))
	}
	cs := fzSession(f)
	f.Fuzz(func(t *testing.T, toolIdx uint8, args []byte) {
		if !json.Valid(args) {
			t.Skip()
		}
		name := fzTools[int(toolIdx)%len(fzTools)]
		_, _ = cs.CallTool(context.Background(), &sdk.CallToolParams{Name: name, Arguments: json.RawMessage(args)})
		res, err := cs.CallTool(context.Background(), &sdk.CallToolParams{Name: "get_network_order", Arguments: map[string]any{"networkRef": "po-new"}})
		if err != nil || res.IsError {
			t.Fatalf("a well-formed call after %s(%s) failed: %v %+v", name, args, err, res)
		}
	})
}
