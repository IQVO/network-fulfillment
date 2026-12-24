package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/network-fulfillment/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/memory"
	"github.com/claudioed/network-fulfillment/internal/domain/networkorder"
	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

// fzHandler is one consumer's decode-and-apply entry point (the part below the retry/dead-letter loop).
type fzHandler struct {
	name string
	// allowed reports whether err is an outcome the run loop classifies without a retry (a deterministic
	// poison message), or the one documented retryable outcome this consumer has with these fakes.
	allowed func(error) bool
	handle  func(ctx context.Context, key string, raw []byte) error
}

func fzPoison(sentinels ...error) func(error) bool {
	return func(err error) bool {
		if err == nil || errors.Is(err, cloudevents.ErrNotCloudEvent) {
			return true
		}
		for _, s := range sentinels {
			if errors.Is(err, s) {
				return true
			}
		}
		return false
	}
}

// fzHandlers builds the three consumers over never-failing fakes. The shipment consumer gets four seeded
// orders (ACKNOWLEDGED, SUBMITTED and REJECTED ones, each with a local order id, and one with none), because
// without a stored order the confirm path is never reached.
func fzHandlers(t *testing.T) []fzHandler {
	spy := &projectionSpy{}
	receipt := &ReceiptConsumer{Projection: spy, Now: func() time.Time { return time.Date(2026, 10, 25, 10, 0, 0, 0, time.UTC) }}
	shipment := fzShipmentFixture(t)
	analytics := &AnalyticsConsumer{Projection: fzProjection{}, Processed: fzProcessed{}}
	return []fzHandler{
		{"receipt", fzPoison(errBadReceiptEvent), receipt.Handle},
		// ErrConfirmBeforeAcknowledge: ShipmentConfirmed for an order the network never took (REJECTED) is a
		// documented operator anomaly: the confirm error stands, is retried within bounds and dead-lettered
		// (see the consumer's doc comment). It is the one retryable outcome; recorded in PBT.md.
		{"shipment-confirmed", fzPoison(errBadShipmentEvent, networkorder.ErrConfirmBeforeAcknowledge), shipment.consumer.Handle},
		// An analytics payload whose data does not decode (a non-time receivedAt, a non-string reason) fails
		// "analytics: decode event data" inside the claim+apply step, which is retried before it is
		// dead-lettered, although it is deterministic. Recorded in PBT.md.
		{"analytics", func(err error) bool {
			return fzPoison()(err) || strings.HasPrefix(err.Error(), "analytics: decode event data: ")
		}, func(ctx context.Context, _ string, raw []byte) error { return analytics.HandleMessage(ctx, raw) }},
	}
}

// fzProjection and fzProcessed never fail. The processed-events fake always grants the claim: a deduping one
// would turn every repeated fuzz id into the "already processed" early return.
type (
	fzProjection struct{}
	fzProcessed  struct{}
)

func (fzProjection) ApplyNetworkOrderReceived(context.Context, string, time.Time) error { return nil }
func (fzProjection) ApplyNetworkOrderAcknowledged(context.Context, string, time.Time, float64) error {
	return nil
}
func (fzProjection) ApplyNetworkOrderRejected(context.Context, string, time.Time, string) error {
	return nil
}
func (fzProcessed) MarkProcessed(context.Context, string) (bool, error) { return true, nil }

func fzShipmentFixture(t *testing.T) *shipmentConsumerFixture {
	f := newShipmentConsumerFixture(t)
	acknowledgedWithLocalOrder(t, f.orders, "po-ack", "ord-ack")
	fzSeed(t, f.orders, "po-sub", "ord-sub", networkorder.StateSubmitted)
	fzSeed(t, f.orders, "po-rej", "ord-rej", networkorder.StateRejected)
	fzSeed(t, f.orders, "po-cnf", "ord-cnf", networkorder.StateConfirmed)
	fzSeed(t, f.orders, "po-new", "", networkorder.StateNew)
	return f
}

func fzSeed(t *testing.T, orders *memory.NetworkOrderRepo, ref shared.NetworkRef, local string, state networkorder.State) {
	t.Helper()
	var id *shared.LocalOrderId
	if local != "" {
		l := shared.LocalOrderId(local)
		id = &l
	}
	o := networkorder.Rehydrate(ref, "site-1",
		time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC), time.Date(2026, 11, 6, 10, 0, 0, 0, time.UTC), time.Date(2026, 11, 6, 8, 0, 0, 0, time.UTC),
		nil, state, id)
	if err := orders.Save(context.Background(), o); err != nil {
		t.Fatalf("seed %s: %v", ref, err)
	}
}

var fzEventTypes = []string{
	TypeReceiptCartonReceived, TypeCartonDiscrepancyRaised, TypeReceiptClosed, TypeShipmentConfirmed,
	TypeNetworkOrderReceived, TypeNetworkOrderSubmitted, TypeNetworkOrderAcknowledged, TypeNetworkOrderAcknowledgedV1, TypeNetworkOrderRejected,
	"com.warehouse.wms.somebody.else.Unrelated",
}

func fzCloudEvent(id, typ, subject string, data []byte) []byte {
	env := map[string]any{
		"specversion": "1.0", "id": id, "source": "/fuzz", "type": typ, "subject": subject,
		"time": "2026-10-08T14:00:00Z", "datacontenttype": "application/json",
	}
	if json.Valid(data) {
		env["data"] = json.RawMessage(data)
	} else {
		env["data"] = string(data)
	}
	b, err := json.Marshal(env)
	if err != nil {
		return nil
	}
	return b
}

// FuzzConsumersHandleEventData: a well-formed CloudEvents 1.0 envelope around ANY data payload never panics a
// consumer and, with never-failing fakes, yields nil or a classified outcome: a deterministic poison message
// (not a CloudEvent, a payload that breaks the producer's contract) or, for the shipment and analytics
// consumers, the one documented retryable error each has (see fzHandlers).
func FuzzConsumersHandleEventData(f *testing.F) {
	f.Add(uint8(0), "ev-1", "ASN-1", []byte(`{"receipt_id":"r1","asn_number":"ASN-1","sscc":"0061414100000000","contents":[{"gtin":"g","qty":2,"condition":"GOOD"}],"received_at":"2026-10-25T09:30:00Z"}`))
	f.Add(uint8(1), "ev-2", "ASN-1", []byte(`{"receipt_id":"r1","kind":"SHORT","expected":"3","actual":"2","at":"2026-10-25T09:30:00Z"}`))
	f.Add(uint8(2), "ev-3", "ASN-1", []byte(`{"receipt_id":"r1","asn_number":"ASN-1","closed_at":"2026-10-25T09:30:00Z"}`))
	f.Add(uint8(3), "ev-4", "load-7", []byte(`{"load_id":"load-7","orders":[{"order_id":"ord-ack","package_count":2},{"order_id":"ord-sub"}],"departed_at":"2026-11-06T16:01:30Z"}`))
	f.Add(uint8(3), "ev-5", "load-8", []byte(`{"orders":[{"order_id":"ord-rej"}]}`))
	f.Add(uint8(3), "ev-6", "", []byte(`{"orders":[{"order_id":""}]}`))
	f.Add(uint8(3), "ev-7", "load-9", []byte(`{"orders":[{"order_id":"ord-ack","package_count":-1}]}`))
	f.Add(uint8(6), "ev-8", "po-1", []byte(`{"receivedAt":"2026-11-06T08:00:00Z"}`))
	f.Add(uint8(6), "ev-9", "po-1", []byte(`{"receivedAt":"yesterday"}`))
	f.Add(uint8(8), "ev-10", "po-1", []byte(`{"reason":42}`))
	f.Add(uint8(9), "", "", []byte(`null`))
	f.Add(uint8(0), "ev-11", "", []byte(`{"sscc":"s"}`))
	f.Add(uint8(0), "ev-12", "ASN-1", []byte(`{"receipt_id":"r1"}`))
	f.Add(uint8(1), "ev-13", "", []byte(`{"kind":"SHORT"}`))
	f.Add(uint8(1), "ev-14", "ASN-1", []byte(`{"at":"not a time"}`))
	f.Add(uint8(2), "ev-15", "", []byte(`{"receipt_id":"r1"}`))
	f.Add(uint8(2), "ev-16", "ASN-1", []byte(`{"closed_at":5}`))
	f.Fuzz(func(t *testing.T, typeIdx uint8, id, subject string, data []byte) {
		typ := fzEventTypes[int(typeIdx)%len(fzEventTypes)]
		raw := fzCloudEvent(id, typ, subject, data)
		if raw == nil {
			t.Skip()
		}
		for _, h := range fzHandlers(t) {
			if err := h.handle(context.Background(), subject, raw); !h.allowed(err) {
				t.Fatalf("%s consumer returned %v for type %s, key %q, data %q", h.name, err, typ, subject, data)
			}
		}
	})
}

// FuzzConsumersHandleRawMessage: any bytes at all on the topic never panic a consumer and are, at worst, a
// message that is not a CloudEvent (a deterministic poison message the loop dead-letters at once, never retried).
func FuzzConsumersHandleRawMessage(f *testing.F) {
	f.Add("k", []byte(`{}`))
	f.Add("k", []byte(`not json`))
	f.Add("load-1", []byte(`{"specversion":"1.0","id":"1","source":"/s","type":"`+TypeShipmentConfirmed+`"}`))
	f.Add("k", []byte(`{"specversion":"0.3","id":"1","source":"/s","type":"x"}`))
	f.Add("k", []byte{0x00, 0xff, '{'})
	f.Add("", []byte(``))
	f.Fuzz(func(t *testing.T, key string, raw []byte) {
		for _, h := range fzHandlers(t) {
			err := h.handle(context.Background(), key, raw)
			if !h.allowed(err) {
				t.Fatalf("%s consumer returned %v for raw %q", h.name, err, raw)
			}
			// Bytes that are not a CloudEvent never reach a payload decoder: the only error is the poison one.
			if _, decodeErr := cloudevents.Decode(raw); decodeErr != nil && !errors.Is(err, cloudevents.ErrNotCloudEvent) {
				t.Fatalf("%s consumer: %q is not a CloudEvent but the outcome is %v", h.name, raw, err)
			}
		}
	})
}

// fzEntry is one orders[] entry of a ShipmentConfirmed, as the property draws it.
type fzEntry struct {
	OrderID  string `json:"order_id"`
	Packages int    `json:"package_count,omitempty"`
}

// TestShipmentConfirmedHandleProp checks ShipmentConfirmedConsumer.Handle against an oracle for random
// loads over five stored orders: entries are applied in order and the first failure stops the load; an
// ACKNOWLEDGED order is confirmed once (label count = the entry's package count, 1 when absent, one
// confirmation to the network, one event) however often it is named or the event is redelivered; a SUBMITTED
// order is not confirmed but notes the first load on it; an order already CONFIRMED (say by the operator's
// manual endpoint, under another shipment reference) is left alone; an order the network never took (REJECTED)
// is the documented confirm error; an unknown order id is skipped; a blank order id or a negative package count is
// a contract breach (poison). A redelivery changes nothing.
func TestShipmentConfirmedHandleProp(tt *testing.T) {
	ids := []string{"ord-ack", "ord-sub", "ord-rej", "ord-cnf", "ord-other", ""}
	entry := rapid.Custom(func(t *rapid.T) fzEntry {
		return fzEntry{OrderID: rapid.SampledFrom(ids).Draw(t, "order"), Packages: rapid.IntRange(-1, 4).Draw(t, "packages")}
	})
	rapid.Check(tt, func(t *rapid.T) {
		loadID := rapid.SampledFrom([]string{"", "load-1", "load-2"}).Draw(t, "loadId")
		key := rapid.SampledFrom([]string{"", "key-1"}).Draw(t, "key")
		entries := rapid.SliceOfN(entry, 0, 5).Draw(t, "orders")
		f := fzShipmentFixture(tt)
		raw := fzCloudEvent("ev-1", TypeShipmentConfirmed, key, mustJSON(t, map[string]any{"load_id": loadID, "orders": entries}))

		want := fzShipmentOracle(loadID, key, entries)
		err := f.consumer.Handle(context.Background(), key, raw)
		if want.err != nil && !errors.Is(err, want.err) || want.err == nil && err != nil {
			t.Fatalf("Handle = %v, want %v (load %q key %q entries %+v)", err, want.err, loadID, key, entries)
		}
		fzCheckShipment(t, f, want)

		// Redelivery: the same outcome, nothing confirmed twice.
		again := f.consumer.Handle(context.Background(), key, raw)
		if want.err != nil && !errors.Is(again, want.err) || want.err == nil && again != nil {
			t.Fatalf("redelivery = %v, want %v", again, want.err)
		}
		fzCheckShipment(t, f, want)
	})
}

func mustJSON(t *rapid.T, v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

// fzWant is what a load must leave behind.
type fzWant struct {
	err       error
	confirmed bool   // po-ack is CONFIRMED
	labelFor  int    // package count the label was asked for, 0 = never asked
	pending   string // shipment ref noted on po-sub, "" = none
	pendCount int
}

func fzShipmentOracle(loadID, key string, entries []fzEntry) fzWant {
	var w fzWant
	load := loadID
	if load == "" {
		load = key
	}
	if load == "" {
		w.err = errBadShipmentEvent
		return w
	}
	for _, e := range entries {
		switch {
		case e.OrderID == "" || e.Packages < 0:
			w.err = errBadShipmentEvent
			return w
		case e.OrderID == "ord-rej":
			w.err = networkorder.ErrConfirmBeforeAcknowledge
			return w
		case e.OrderID == "ord-ack" && !w.confirmed:
			w.confirmed = true
			w.labelFor = max(e.Packages, 1)
		case e.OrderID == "ord-sub" && w.pending == "":
			w.pending, w.pendCount = load, e.Packages
		}
	}
	return w
}

func fzOrder(t *rapid.T, f *shipmentConsumerFixture, ref shared.NetworkRef) *networkorder.NetworkOrder {
	o, err := f.orders.FindByRef(context.Background(), ref)
	if err != nil || o == nil {
		t.Fatalf("find %s: %v %v", ref, o, err)
	}
	return o
}

func fzCheckShipment(t *rapid.T, f *shipmentConsumerFixture, w fzWant) {
	fzCheckAcknowledged(t, f, w)
	sub := fzOrder(t, f, "po-sub")
	pending, has := sub.PendingShipment()
	if sub.State() != networkorder.StateSubmitted || has != (w.pending != "") || (has && (pending.ShipmentRef != w.pending || pending.PackageCount != w.pendCount)) {
		t.Fatalf("po-sub is %s with pending %+v (%v), want SUBMITTED with %q/%d", sub.State(), pending, has, w.pending, w.pendCount)
	}
	// the others are untouched and the network never heard of them
	for ref, st := range map[shared.NetworkRef]networkorder.State{"po-rej": networkorder.StateRejected, "po-new": networkorder.StateNew, "po-cnf": networkorder.StateConfirmed} {
		if f.gateway.submits[ref] != 0 || f.gateway.labels[ref] != 0 {
			t.Fatalf("the network heard about %s (%d confirmations, %d labels)", ref, f.gateway.submits[ref], f.gateway.labels[ref])
		}
		if got := fzOrder(t, f, ref); got.State() != st {
			t.Fatalf("%s is %s, want %s", ref, got.State(), st)
		}
	}
}

// fzCheckAcknowledged: po-ack is CONFIRMED exactly when the load named it, and then the network was asked for
// that many labels and told once, and one event was published.
func fzCheckAcknowledged(t *rapid.T, f *shipmentConsumerFixture, w fzWant) {
	wantState := networkorder.StateAcknowledged
	wantSubmits, wantLabels := 0, []int(nil)
	if w.confirmed {
		wantState, wantSubmits, wantLabels = networkorder.StateConfirmed, 1, []int{w.labelFor}
	}
	if got := fzOrder(t, f, "po-ack").State(); got != wantState {
		t.Fatalf("po-ack is %s, want %s", got, wantState)
	}
	if f.gateway.submits["po-ack"] != wantSubmits || !slices.Equal(f.gateway.packageFor["po-ack"], wantLabels) || len(f.events.events) != wantSubmits {
		t.Fatalf("network saw %d confirmations, labels %v, %d events; want %d, %v, %d",
			f.gateway.submits["po-ack"], f.gateway.packageFor["po-ack"], len(f.events.events), wantSubmits, wantLabels, wantSubmits)
	}
}
