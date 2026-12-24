package http_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	inboundhttp "github.com/claudioed/network-fulfillment/internal/adapters/inbound/http"
	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/memory"
	"github.com/claudioed/network-fulfillment/internal/application/usecases"
	"github.com/claudioed/network-fulfillment/internal/domain/capabilityoffer"
	"github.com/claudioed/network-fulfillment/internal/domain/networkorder"
	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

// fzStates are the orders every fuzz server holds: one per lifecycle state.
var fzStates = map[string]networkorder.State{
	"po-new": networkorder.StateNew, "po-sub": networkorder.StateSubmitted, "po-ack": networkorder.StateAcknowledged,
	"po-rej": networkorder.StateRejected, "po-cnf": networkorder.StateConfirmed,
}

// fzTB is the part of testing.TB both *testing.T and *rapid.T have.
type fzTB interface {
	Helper()
	Fatalf(format string, args ...any)
}

func fzSeedOrder(t fzTB, orders *memory.NetworkOrderRepo, ref string, receivedAgo time.Duration, state networkorder.State) {
	t.Helper()
	line, err := networkorder.NewLine("1", "ASIN-1", "sku-1", 2)
	if err != nil {
		t.Fatalf("NewLine: %v", err)
	}
	o, err := networkorder.Receive(shared.NetworkRef(ref), "site-1", now().Add(48*time.Hour), []networkorder.Line{line}, now().Add(-receivedAgo))
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}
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
			t.Fatalf("drive %s to %s: %v", ref, state, err)
		}
	}
	if err := orders.Save(context.Background(), o); err != nil {
		t.Fatalf("Save %s: %v", ref, err)
	}
}

// fzServer is the whole REST surface over memory stores: every route registered, one order per state, two
// offers, the purchase-order index and the one write endpoint behind the idempotency middleware.
func fzServer(t fzTB) http.Handler {
	orders := memory.NewNetworkOrderRepo()
	for ref, state := range fzStates {
		fzSeedOrder(t, orders, ref, time.Hour, state)
	}
	offers := memory.NewCapabilityOfferRepo()
	for _, sku := range []string{"sku-1", "sku-2"} {
		o, err := capabilityoffer.Compute(shared.SKU(sku), "site-1", 10, 4, true, now())
		if err != nil {
			t.Fatalf("Compute: %v", err)
		}
		if err := offers.Save(context.Background(), o); err != nil {
			t.Fatalf("Save offer: %v", err)
		}
	}
	index := memory.NewPurchaseOrderIndex()
	index.Register("PO-7", "po-new")
	srv := &inboundhttp.Server{
		Orders: orders, Offers: offers, PurchaseOrders: index, Poller: fakeStats{}, Clock: fixedClock{t: now()}, NetworkMode: "stub",
		ConfirmShipment: &usecases.ConfirmNetworkOrderShipment{
			Orders: orders, Gateway: nopGateway{}, Events: nopPublisher{}, Clock: fixedClock{t: now()},
		},
		Idempotency: memory.NewIdempotencyStore(),
	}
	return srv.Routes()
}

// fzDo serves one request with the path and raw query given verbatim (httptest.NewRequest panics on a request
// line it cannot parse, which is not the thing under test).
func fzDo(h http.Handler, method, path, rawQuery string, header map[string]string) *httptest.ResponseRecorder {
	req := (&http.Request{Method: method, URL: &url.URL{Path: path, RawQuery: rawQuery}, Header: http.Header{}, Body: http.NoBody, Host: "example.test"}).
		WithContext(context.Background())
	for k, v := range header {
		req.Header[k] = []string{v}
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// FuzzReadRoutes: any path segment and any raw query string on any read route is answered, never a 5xx and
// never a panic; every non-2xx answer on a routed path is a JSON problem carrying its own status; a keyed read finds exactly the
// seeded order (200) and anything else is a 4xx.
func FuzzReadRoutes(f *testing.F) {
	for i, s := range [][2]string{
		{"po-new", ""}, {"po-cnf", "limit=1"}, {"", "limit=0"}, {"PO-7", "x=1"}, {"nope", "cursor=%00"}, {"%zz", "limit=999999999999999999999"},
		{"a/b", "limit=-1&limit=2"}, {"\x00", "cursor=e30"},
	} {
		f.Add(uint8(i), s[0], s[1])
	}
	f.Fuzz(func(t *testing.T, route uint8, seg, rawQuery string) {
		h := fzServer(t)
		path := fzReadPath(route, seg)
		rec := fzDo(h, http.MethodGet, path, rawQuery, nil)
		if rec.Code >= 500 {
			t.Fatalf("GET %s?%s = %d %s", path, rawQuery, rec.Code, rec.Body.String())
		}
		// An empty segment matches no route: the router answers its own plain-text 404 (Observation in PBT.md).
		unrouted := rec.Code == http.StatusNotFound && strings.TrimSpace(rec.Body.String()) == "404 page not found"
		if rec.Code >= 400 && !unrouted && !fzIsProblem(rec) {
			t.Fatalf("GET %s?%s = %d with a body that is not its problem: %s", path, rawQuery, rec.Code, rec.Body.String())
		}
		if want := fzNULStatus(route, seg, rawQuery); want != 0 && rec.Code != want {
			t.Fatalf("GET %s?%s = %d, want %d (a NUL is refused before routing, ADR 0025)", path, rawQuery, rec.Code, want)
		}
		if _, seeded := fzStates[seg]; route%5 == 0 && rawQuery == "" && (rec.Code == http.StatusOK) != seeded {
			t.Fatalf("GET %s = %d, but the order is seeded = %v", path, rec.Code, seeded)
		}
	})
}

// fzNULStatus is what ADR 0025 says a NUL does: in the path (only the routes that take a segment) a 404, in the
// query string a 400; 0 when there is none.
func fzNULStatus(route uint8, seg, rawQuery string) int {
	switch {
	case (route%5 == 0 || route%5 == 2) && strings.ContainsRune(seg, 0):
		return http.StatusNotFound
	case strings.ContainsRune(rawQuery, 0) || strings.Contains(rawQuery, "%00"):
		return http.StatusBadRequest
	}
	return 0
}

func fzReadPath(route uint8, seg string) string {
	switch route % 5 {
	case 0:
		return "/network-orders/" + seg
	case 1:
		return "/network-orders"
	case 2:
		return "/purchase-orders/" + seg
	case 3:
		return "/capability-offers"
	}
	return "/inbound-status"
}

// fzIsProblem reports whether the answer is a JSON problem carrying the status it was sent with.
func fzIsProblem(rec *httptest.ResponseRecorder) bool {
	var p struct {
		Status int `json:"status"`
	}
	return json.Unmarshal(rec.Body.Bytes(), &p) == nil && p.Status == rec.Code
}

// fzKeyValid restates the documented Idempotency-Key rule: 1..128 printable, non-space ASCII characters.
func fzKeyValid(key string) bool {
	if key == "" || len(key) > 128 {
		return false
	}
	for i := 0; i < len(key); i++ {
		if key[i] < 0x21 || key[i] > 0x7e {
			return false
		}
	}
	return true
}

// FuzzConfirmShipmentRequest: any order ref in the path and any Idempotency-Key header value never produce a
// 5xx; a bad key is a 400 before anything runs; with a valid key the acknowledged order is confirmed (204) and
// confirming it again replays the stored answer, an already confirmed order answers 204 too (idempotent by
// state), and every other order is refused (404 unknown, 409 not yet acknowledged or rejected).
func FuzzConfirmShipmentRequest(f *testing.F) {
	f.Add("po-ack", "k1")
	f.Add("po-new", "k1")
	f.Add("po-cnf", "k1")
	f.Add("nope", "")
	f.Add("po-ack", "bad key")
	f.Add("po-ack", "caf\xc3\xa9")
	f.Fuzz(func(t *testing.T, ref, key string) {
		h := fzServer(t)
		header := map[string]string{}
		if key != "" || ref == "po-ack" {
			header["Idempotency-Key"] = key
		}
		rec := fzDo(h, http.MethodPost, "/network-orders/"+ref+"/shipment-confirmation", "", header)
		if rec.Code >= 500 {
			t.Fatalf("POST %q with key %q = %d %s", ref, key, rec.Code, rec.Body.String())
		}
		if ref == "" || strings.Contains(ref, "/") {
			return // not this route: anything but a 5xx is fine
		}
		if strings.ContainsRune(ref, 0) {
			// ADR 0025: a NUL in the path can never name a resource, answered 404 before anything else runs.
			if rec.Code != http.StatusNotFound {
				t.Fatalf("POST with a NUL in the ref = %d, want 404", rec.Code)
			}
			return
		}
		fzCheckConfirmAnswer(t, h, ref, key, header, rec)
	})
}

// fzCheckConfirmAnswer: a bad key is a 400; with a good one only the acknowledged order (and the one already
// CONFIRMED, idempotent by state) answers 204, and asking again replays that answer.
func fzCheckConfirmAnswer(t *testing.T, h http.Handler, ref, key string, header map[string]string, rec *httptest.ResponseRecorder) {
	t.Helper()
	if !fzKeyValid(key) {
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("POST %q with invalid key %q = %d, want 400", ref, key, rec.Code)
		}
		return
	}
	if (rec.Code == http.StatusNoContent) != (ref == "po-ack" || ref == "po-cnf") {
		t.Fatalf("POST %q with key %q = %d: only the acknowledged (or already confirmed) order may answer 204", ref, key, rec.Code)
	}
	if ref != "po-ack" {
		return
	}
	if again := fzDo(h, http.MethodPost, "/network-orders/po-ack/shipment-confirmation", "", header); again.Code != http.StatusNoContent {
		t.Fatalf("the same confirmation again = %d, want the stored 204", again.Code)
	}
}

// fzUnanswered is one NEW order the walk must meet, with the deadline it is ordered by.
type fzUnanswered struct {
	ackBy time.Time
	ref   string
}

// fzSeedRandomOrders stores up to 25 orders of random refs, ages and states and returns the NEW ones in the
// order the list must return them: (acknowledgeBy, networkRef).
func fzSeedRandomOrders(t *rapid.T, orders *memory.NetworkOrderRepo) []string {
	var unanswered []fzUnanswered
	for i, n := 0, rapid.IntRange(0, 25).Draw(t, "orders"); i < n; i++ {
		ref := fmt.Sprintf("po-%02d", rapid.IntRange(0, 99).Draw(t, "refNo"))
		if o, _ := orders.FindByRef(context.Background(), shared.NetworkRef(ref)); o != nil {
			continue
		}
		ago := time.Duration(rapid.SampledFrom([]int{1, 1, 2, 5, 90}).Draw(t, "agoHours")) * time.Hour
		state := rapid.SampledFrom([]networkorder.State{networkorder.StateNew, networkorder.StateNew, networkorder.StateSubmitted, networkorder.StateRejected}).Draw(t, "state")
		fzSeedOrder(t, orders, ref, ago, state)
		if state == networkorder.StateNew {
			unanswered = append(unanswered, fzUnanswered{ackBy: now().Add(-ago).Add(networkorder.AcknowledgementWindow), ref: ref})
		}
	}
	slices.SortFunc(unanswered, func(a, b fzUnanswered) int {
		if c := a.ackBy.Compare(b.ackBy); c != 0 {
			return c
		}
		return strings.Compare(a.ref, b.ref)
	})
	refs := make([]string, len(unanswered))
	for i, u := range unanswered {
		refs[i] = u.ref
	}
	return refs
}

// fzWalk follows nextCursor from the first page of GET /network-orders until a page has none, and returns the
// refs in the order they came.
func fzWalk(t *rapid.T, h http.Handler, limit, orders int) []string {
	var got []string
	cursor := ""
	for pages := 0; ; pages++ {
		if pages > orders+2 {
			t.Fatalf("still paging after %d pages for %d orders", pages, orders)
		}
		q := url.Values{"limit": {fmt.Sprint(limit)}}
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		rec := fzDo(h, http.MethodGet, "/network-orders", q.Encode(), nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("page %d = %d %s", pages, rec.Code, rec.Body.String())
		}
		var body struct {
			Items      []struct{ NetworkRef string } `json:"items"`
			NextCursor string                        `json:"nextCursor"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("page %d: %v", pages, err)
		}
		if len(body.Items) > limit {
			t.Fatalf("page %d holds %d items for limit %d", pages, len(body.Items), limit)
		}
		for _, it := range body.Items {
			got = append(got, it.NetworkRef)
		}
		if body.NextCursor == "" {
			return got
		}
		cursor = body.NextCursor
	}
}

// TestUnansweredListPagesWalkEveryOrderOnceProp: walking GET /network-orders (the unanswered working set) page
// by page with any limit returns exactly the NEW orders, each once, ordered by (acknowledgeBy, networkRef) even
// when many share a deadline, never more than limit per page, and ends on a page without a cursor; orders in
// any other state never appear.
func TestUnansweredListPagesWalkEveryOrderOnceProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		orders := memory.NewNetworkOrderRepo()
		want := fzSeedRandomOrders(t, orders)
		srv := &inboundhttp.Server{Orders: orders, Poller: fakeStats{}, Clock: fixedClock{t: now()}, NetworkMode: "stub"}
		limit := rapid.IntRange(1, 8).Draw(t, "limit")
		if got := fzWalk(t, srv.Routes(), limit, len(want)); !slices.Equal(got, want) {
			t.Fatalf("limit %d walked %v, want %v", limit, got, want)
		}
	})
}
