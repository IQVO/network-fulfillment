package retailnetwork

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/network-fulfillment/internal/application/contract"
	"github.com/claudioed/network-fulfillment/internal/domain/capabilityoffer"
	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

// TestIdempotencyKeyProp: the key is deterministic per (prefix, subject), never longer than the network's
// 128-character limit, starts with nf-<prefix>-, and is the plain concatenation while it fits; a longer one is
// shortened by hashing the subject, and two different long subjects still get different keys.
func TestIdempotencyKeyProp(t *testing.T) {
	letters := rapid.RuneFrom([]rune("abcdefghijklmnopqrstuvwxyz0123456789-#:"))
	rapid.Check(t, func(t *rapid.T) {
		prefix := rapid.StringMatching(`[a-z]{1,12}`).Draw(t, "prefix")
		head := "nf-" + prefix + "-"
		// lengths around the limit are where the cut-over from the plain key to the hashed one happens
		room := maxIdempotencyKeyLength - len(head)
		n := rapid.OneOf(rapid.IntRange(0, 300), rapid.IntRange(room-1, room+1)).Draw(t, "subjectLen")
		subject := rapid.StringOfN(letters, n, n, -1).Draw(t, "subject")
		key := idempotencyKey(prefix, subject)
		if key != idempotencyKey(prefix, subject) {
			t.Fatal("the key is not deterministic")
		}
		if !strings.HasPrefix(key, head) || len(key) > maxIdempotencyKeyLength {
			t.Fatalf("key %q (len %d) breaks the shape", key, len(key))
		}
		if plain := head + subject; len(plain) <= maxIdempotencyKeyLength {
			if key != plain {
				t.Fatalf("a key that fits was changed: %q vs %q", key, plain)
			}
			return
		}
		if key == head+subject {
			t.Fatalf("a key over the limit was kept: %q", key)
		}
		other := subject + rapid.StringOfN(letters, 1, 5, -1).Draw(t, "suffix")
		if key == idempotencyKey(prefix, other) {
			t.Fatalf("two different long subjects share the key %q", key)
		}
	})
}

// TestAckDecisionProp: an acceptance carries no reason (a reason is refused before any I/O); a rejection
// needs one of the reasons the network is told, mapped to its reason code; the missed window says nothing
// (nothing to send, no error); an unknown or empty reason is refused.
func TestAckDecisionProp(t *testing.T) {
	type outcome struct {
		decision, code string
		send, refused  bool
	}
	rejections := map[shared.RejectionReason]outcome{
		shared.RejectionReasonInfeasibleDeadline:            {decision: decisionReject, code: reasonCannotMeetShipBy, send: true},
		shared.RejectionReasonUntranslatableSKU:             {decision: decisionReject, code: reasonUnknownListing, send: true},
		shared.RejectionReasonAcknowledgementDeadlineMissed: {},
	}
	reasons := []shared.RejectionReason{
		shared.RejectionReasonInfeasibleDeadline, shared.RejectionReasonUntranslatableSKU,
		shared.RejectionReasonAcknowledgementDeadlineMissed, shared.RejectionReasonSubmissionFailed, "", "BOGUS",
	}
	rapid.Check(t, func(t *rapid.T) {
		a := contract.Acknowledgement{Accepted: rapid.Bool().Draw(t, "accepted"), Reason: rapid.SampledFrom(reasons).Draw(t, "reason")}
		want, known := rejections[a.Reason]
		switch {
		case a.Accepted && a.Reason == "":
			want = outcome{decision: decisionAccept, send: true}
		case a.Accepted || !known:
			want = outcome{refused: true}
		}
		d, send, err := ackDecision(a)
		if (err != nil) != want.refused || (want.refused && !errors.Is(err, ErrBadAcknowledgement)) {
			t.Fatalf("%+v -> err %v, want refused = %v", a, err, want.refused)
		}
		if send != want.send || (send && (d.Decision != want.decision || d.ReasonCode != want.code)) {
			t.Fatalf("%+v -> %+v send %v, want %+v", a, d, send, want)
		}
	})
}

func propProfileCutoffs(t *rapid.T) []contract.ProfileCutoff {
	times := rapid.SampledFrom([]string{"00:00", "08:30", "18:00", "23:59", "24:00", "7:00", "18:60", "ab:cd", "18:00 ", ""})
	cutoff := rapid.Custom(func(t *rapid.T) contract.ProfileCutoff {
		return contract.ProfileCutoff{
			LocalTime: times.Draw(t, "localTime"),
			Days:      rapid.SliceOfN(rapid.SampledFrom([]time.Weekday{-1, 0, 1, 2, 6, 7}), 0, 4).Draw(t, "days"),
			MaxOrders: rapid.IntRange(-2, 50).Draw(t, "maxOrders"),
		}
	})
	return rapid.SliceOfN(cutoff, 0, 4).Draw(t, "cutoffs")
}

func propProfileValid(cutoffs []contract.ProfileCutoff) bool {
	if len(cutoffs) == 0 {
		return false
	}
	taken := map[string]bool{}
	for _, c := range cutoffs {
		good := map[string]bool{"00:00": true, "08:30": true, "18:00": true, "23:59": true}
		if !good[c.LocalTime] || c.MaxOrders < 0 || len(c.Days) == 0 {
			return false
		}
		for _, d := range c.Days {
			key := c.LocalTime + "|" + d.String()
			if d < time.Sunday || d > time.Saturday || taken[key] {
				return false
			}
			taken[key] = true
		}
	}
	return true
}

// TestProfileCutoffsToWireProp: cutoffs go on the wire exactly when there is at least one, each has an HH:mm
// time (00:00..23:59), a non-negative ceiling and at least one valid weekday, and no two share a time and a
// weekday; the wire carries them in order, with the weekdays spelled in lowercase English. Anything else is
// ErrBadProfile.
func TestProfileCutoffsToWireProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cutoffs := propProfileCutoffs(t)
		out, err := profileCutoffsToWire(cutoffs)
		if valid := propProfileValid(cutoffs); valid != (err == nil) || (!valid && !errors.Is(err, ErrBadProfile)) {
			t.Fatalf("profileCutoffsToWire(%+v) err = %v, valid = %v", cutoffs, err, valid)
		}
		if err != nil {
			return
		}
		if len(out) != len(cutoffs) {
			t.Fatalf("%d cutoffs on the wire for %d", len(out), len(cutoffs))
		}
		for i, c := range cutoffs {
			names := make([]string, len(c.Days))
			for j, d := range c.Days {
				names[j] = strings.ToLower(d.String())
			}
			if out[i].LocalTime != c.LocalTime || out[i].MaxOrders != c.MaxOrders || !slices.Equal(out[i].Days, names) {
				t.Fatalf("cutoff %d on the wire = %+v, want %+v as %v", i, out[i], c, names)
			}
		}
	})
}

// TestProfileContentRoundTripProp: what the ledger stores of a profile reads back exactly (decode(encode(p))
// == p), whatever the zone, handling time, throughput and cutoffs.
func TestProfileContentRoundTripProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := contract.NodeProfile{
			Timezone:         rapid.String().Draw(t, "tz"),
			HandlingTime:     time.Duration(rapid.Int64().Draw(t, "handling")),
			ThroughputPerDay: rapid.Int().Draw(t, "throughput"),
			Cutoffs:          propProfileCutoffs(t),
		}
		raw, err := encodeProfileContent(p)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		got, err := decodeProfileContent(raw)
		if err != nil {
			t.Fatalf("decode %s: %v", raw, err)
		}
		if got.Timezone != p.Timezone || got.HandlingTime != p.HandlingTime || got.ThroughputPerDay != p.ThroughputPerDay || len(got.Cutoffs) != len(p.Cutoffs) {
			t.Fatalf("round trip: %+v -> %+v", p, got)
		}
		for i := range p.Cutoffs {
			a, b := p.Cutoffs[i], got.Cutoffs[i]
			if a.LocalTime != b.LocalTime || a.MaxOrders != b.MaxOrders || !slices.Equal(a.Days, b.Days) {
				t.Fatalf("cutoff %d: %+v -> %+v", i, a, b)
			}
		}
	})
}

// TestValidateFeedProp: a feed is sendable exactly when it has none of the documented defects (no site, no
// moment, no fingerprint, part 0 or above the parts, parts 0, no lines or more than the network takes, a line
// with no SKU, a negative quantity or a basis the network has no name for); any defect, alone or with others,
// is ErrBadFeed.
func TestValidateFeedProp(t *testing.T) {
	defects := make([]string, 0, len(feedDefects))
	for name := range feedDefects {
		defects = append(defects, name)
	}
	slices.Sort(defects)
	rapid.Check(t, func(t *rapid.T) {
		f := contract.InventoryFeed{
			SiteId: "FC-1", AsOf: time.Date(2026, 11, 2, 9, 0, 0, 0, time.UTC), Fingerprint: "fp", Part: 1, Parts: 1,
			Lines: []contract.FeedLine{
				{SKU: "sku-1", Quantity: 3, Basis: capabilityoffer.BasisPhysical},
				{SKU: "sku-2", Quantity: 0, Basis: capabilityoffer.BasisThroughputConstrained},
			},
		}
		if rapid.Bool().Draw(t, "split") {
			f.Parts = rapid.IntRange(2, 4).Draw(t, "parts")
			f.Part = rapid.IntRange(1, f.Parts).Draw(t, "part")
		}
		picked := rapid.SliceOfNDistinct(rapid.SampledFrom(defects), 0, 3, func(s string) string { return s }).Draw(t, "defects")
		// a defect on the lines needs lines: apply the ones that empty the feed last
		slices.SortStableFunc(picked, func(a, b string) int { return strings.Compare(propDefectRank(a), propDefectRank(b)) })
		for _, d := range picked {
			if len(f.Lines) > 0 || d == "noLines" || d == "tooManyLines" {
				feedDefects[d](&f)
			}
		}
		err := validateFeed(f)
		if len(picked) == 0 && err != nil {
			t.Fatalf("a good feed was refused: %v (%+v)", err, f)
		}
		if len(picked) > 0 && !errors.Is(err, ErrBadFeed) {
			t.Fatalf("defects %v gave %v for %+v, want ErrBadFeed", picked, err, f.Lines[:min(len(f.Lines), 3)])
		}
	})
}

// propDefectRank orders the defects so the ones that replace the lines come first and the ones that edit a line
// come after them (an edit of a missing line is skipped).
func propDefectRank(d string) string {
	if d == "noLines" || d == "tooManyLines" {
		return "0"
	}
	return "1"
}

// feedDefects breaks one thing of a good feed each.
var feedDefects = map[string]func(f *contract.InventoryFeed){
	"noSite":         func(f *contract.InventoryFeed) { f.SiteId = "" },
	"noAsOf":         func(f *contract.InventoryFeed) { f.AsOf = time.Time{} },
	"noFingerprint":  func(f *contract.InventoryFeed) { f.Fingerprint = "" },
	"partZero":       func(f *contract.InventoryFeed) { f.Part = 0 },
	"partAboveParts": func(f *contract.InventoryFeed) { f.Part = f.Parts + 1 },
	"partsZero":      func(f *contract.InventoryFeed) { f.Parts = 0 },
	"noLines":        func(f *contract.InventoryFeed) { f.Lines = nil },
	"tooManyLines": func(f *contract.InventoryFeed) {
		f.Lines = make([]contract.FeedLine, maxInventoryLines+1)
		for i := range f.Lines {
			f.Lines[i] = contract.FeedLine{SKU: "sku", Quantity: 1, Basis: capabilityoffer.BasisPhysical}
		}
	},
	"noSKU":       func(f *contract.InventoryFeed) { f.Lines[0].SKU = "" },
	"negativeQty": func(f *contract.InventoryFeed) { f.Lines[len(f.Lines)-1].Quantity = -1 },
	"badBasis":    func(f *contract.InventoryFeed) { f.Lines[0].Basis = "BOGUS" },
}

// FuzzPageDTOUnmarshal: any bytes either decode into a page or are refused, never a panic; an accepted body
// is a JSON object with an items array (a body in a retired shape, with no items, is an error, never an empty
// page), and its cursor is the object's nextCursor string.
func FuzzPageDTOUnmarshal(f *testing.F) {
	for _, s := range []string{
		`{"items":[],"nextCursor":"c1"}`, `{"items":[{"poNumber":"PO-1"}]}`, `{"purchaseOrders":[]}`, `{"items":null}`,
		`[]`, `null`, ``, `{"items":[{"lines":"x"}]}`, `{"items":[],"nextCursor":7}`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		var page purchaseOrderPageDTO
		err := json.Unmarshal(raw, &page)
		if err != nil {
			return
		}
		var generic struct {
			Items *[]json.RawMessage `json:"items"`
		}
		if json.Unmarshal(raw, &generic) != nil || generic.Items == nil {
			t.Fatalf("accepted %q although it is not an object with an items array", raw)
		}
		if len(page.Items) != len(*generic.Items) {
			t.Fatalf("accepted %q with %d items, the document has %d", raw, len(page.Items), len(*generic.Items))
		}
	})
}

// FuzzDecodeProfileContent: any stored bytes either fail to decode or decode into a profile that survives
// another encode/decode unchanged (so a profile read from the ledger is always one that can be written back),
// and nothing panics.
func FuzzDecodeProfileContent(f *testing.F) {
	for _, s := range []string{
		`{"timezone":"UTC","cutoffs":[{"localTime":"18:00","days":[1,2],"maxOrders":5}],"handlingNanos":3600000000000,"throughputPerDay":10}`,
		`{}`, `null`, `[]`, `{"cutoffs":[{"days":[99]}]}`, `{"handlingNanos":1e30}`, ``, `{"cutoffs":null}`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		p, err := decodeProfileContent(raw)
		if err != nil {
			return
		}
		again, err := encodeProfileContent(p)
		if err != nil {
			t.Fatalf("encode of a decoded profile %+v: %v", p, err)
		}
		q, err := decodeProfileContent(again)
		if err != nil || q.Timezone != p.Timezone || q.HandlingTime != p.HandlingTime || q.ThroughputPerDay != p.ThroughputPerDay || len(q.Cutoffs) != len(p.Cutoffs) {
			t.Fatalf("decode(encode(p)) = %+v, %v; want %+v", q, err, p)
		}
	})
}

// FuzzIdempotencyKey: for any prefix and subject the key keeps the 128-character limit whenever the fixed
// part leaves room for the 64-hex hash, and never panics.
func FuzzIdempotencyKey(f *testing.F) {
	f.Add("ack", "po-1")
	f.Add("inventory", strings.Repeat("x", 300))
	f.Add("", "")
	f.Fuzz(func(t *testing.T, prefix, subject string) {
		if len(prefix) > 40 {
			t.Skip() // the prefixes are this package's own short constants
		}
		key := idempotencyKey(prefix, subject)
		if len(key) > maxIdempotencyKeyLength || !strings.HasPrefix(key, "nf-"+prefix+"-") {
			t.Fatalf("idempotencyKey(%q, %q) = %q", prefix, subject, key)
		}
	})
}
