package networkorder

import (
	"testing"
	"time"

	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

// Regressions found by TestNetworkOrderModelProp: the aggregate shared memory with its callers. Receive
// kept the caller's line slice (overwriting an element after Receive changed the order's lines) and
// LocalOrderId returned the aggregate's own pointer (writing through it re-linked the order). Lines()
// already returned a copy for exactly this reason; both directions now do.

func TestReceiveKeepsItsOwnCopyOfTheLines(t *testing.T) {
	other, err := NewLine("zz", "zz", "zz", 99)
	if err != nil {
		t.Fatalf("NewLine: %v", err)
	}
	for name, receive := range map[string]func([]Line) (*NetworkOrder, error){
		"Receive": func(l []Line) (*NetworkOrder, error) {
			return Receive("po-1", "site-1", testNow().Add(48*time.Hour), l, testNow())
		},
		"ReceiveBy": func(l []Line) (*NetworkOrder, error) {
			return ReceiveBy("po-1", "site-1", testNow().Add(48*time.Hour), l, testNow(), testNow().Add(time.Hour))
		},
		"Rehydrate": func(l []Line) (*NetworkOrder, error) {
			return Rehydrate("po-1", "site-1", testNow(), testNow(), testNow(), l, StateNew, nil), nil
		},
	} {
		in := []Line{mustLine(t)}
		o, err := receive(in)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		in[0] = other
		if got := o.Lines(); len(got) != 1 || got[0] != mustLine(t) {
			t.Errorf("%s: lines after the caller overwrote its slice = %+v, want the received line", name, got)
		}
	}
}

func TestLocalOrderIdIsACopy(t *testing.T) {
	o := mustReceive(t)
	if err := o.RecordHold("ord-1"); err != nil {
		t.Fatalf("RecordHold: %v", err)
	}
	*o.LocalOrderId() = "tampered"
	if got := o.LocalOrderId(); got == nil || *got != "ord-1" {
		t.Fatalf("LocalOrderId after writing through the returned pointer = %v, want ord-1", got)
	}
	id := shared.LocalOrderId("ord-2")
	r := Rehydrate("po-2", "site-1", testNow(), testNow(), testNow(), []Line{mustLine(t)}, StateSubmitted, &id)
	id = "tampered"
	if got := r.LocalOrderId(); got == nil || *got != "ord-2" {
		t.Fatalf("Rehydrate kept the caller's pointer: LocalOrderId = %v, want ord-2", got)
	}
}
