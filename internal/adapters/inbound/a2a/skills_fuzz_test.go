package a2a

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"pgregory.net/rapid"

	"github.com/claudioed/network-fulfillment/internal/domain/capabilityoffer"
)

// FuzzParseSkillRequestText: a text part holding any string never panics the request parser; an accepted
// request names a skill and came from valid JSON; a rejected one is a 400 malformed-request problem, never a
// half-filled request.
func FuzzParseSkillRequestText(f *testing.F) {
	for _, s := range []string{``, `{}`, `{"skill":"network_demand_status","arguments":{"networkRef":"po-1"}}`, `{"skill":""}`, `{"skill":"x"} {}`, `{"skill":"x","extra":1}`, `[]`, `null`, "\x00"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, text string) {
		ec := &a2asrv.ExecutorContext{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(text))}
		req, p := parseSkillRequest(ec)
		if p != nil {
			if p.Status != 400 || req.Skill != "" || req.Arguments != nil {
				t.Fatalf("rejected %q with %+v and a non-zero request %+v", text, p, req)
			}
			return
		}
		if req.Skill == "" {
			t.Fatalf("accepted %q without a skill", text)
		}
		if !json.Valid([]byte(text)) && strings.TrimSpace(text) != "" {
			t.Fatalf("accepted invalid JSON %q", text)
		}
	})
}

// fzSeededHarness is Deps over four seeded orders (NEW, NEW and overdue, SUBMITTED, REJECTED) and three offers:
// both read sides are wired, so a 503 is never a legitimate answer.
func fzSeededHarness(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t)
	h.seedStandard()
	h.seedOffer("sku-1", "site-1", 5, capabilityoffer.BasisPhysical)
	h.seedOffer("sku-2", "site-1", 7, capabilityoffer.BasisThroughputConstrained)
	h.seedOffer("sku-1", "site-2", 9, capabilityoffer.BasisPhysical)
	return h
}

// FuzzSkillArguments: arbitrary argument bytes to either skill, with the stores wired, never panic and come
// back as nil (an answer) or a 400 (unusable arguments) or a 404 (unknown order): never a 500, never a 503.
func FuzzSkillArguments(f *testing.F) {
	for _, s := range []string{
		``, `{}`, `{"networkRef":"po-1"}`, `{"state":"NEW"}`, `{"state":" new "}`, `{"networkRef":"po-1","state":"NEW"}`, `{"networkRef":null}`,
		`{"sku":"sku-1","siteId":"site-1"}`, `{"sku":" "}`, `{"siteId":null}`, `{"unknown":1}`, `{} {}`, `[]`, `{"state":["NEW"]}`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		h := fzSeededHarness(t)
		_, _, p := h.deps.networkDemandStatus(context.Background(), json.RawMessage(raw))
		if p != nil && p.Status != 400 && p.Status != 404 {
			t.Fatalf("network_demand_status(%q) = %+v, want an answer, a 400 or a 404", raw, p)
		}
		_, _, p = h.deps.advertisedAvailability(context.Background(), json.RawMessage(raw))
		if p != nil && p.Status != 400 {
			t.Fatalf("advertised_availability(%q) = %+v, want an answer or a 400", raw, p)
		}
	})
}

var fzTexts = rapid.SampledFrom([]string{"po-1", "po-3", " po-1 ", "ghost", "", "  ", "NEW", " SUBMITTED ", "REJECTED", "new", "BOGUS", "sku-1", "sku-2", "site-1", "site-2", " sku-1"})

func fzOptional(t *rapid.T, label string) (*string, map[string]any) {
	args := map[string]any{}
	if !rapid.Bool().Draw(t, label+"Present") {
		return nil, args
	}
	v := fzTexts.Draw(t, label)
	return &v, args
}

// TestNetworkDemandStatusArgumentsProp: with the stores wired, network_demand_status answers exactly as its
// contract says. networkRef together with state is a 400; a networkRef is taken verbatim like REST and MCP:
// blank or padded with white space is a 400, an unknown one a 404, a known one exactly that order; a state
// is taken verbatim and must be one of the five (a 400 otherwise, so " NEW " is refused, never trimmed)
// and lists exactly the orders in it, sorted by ref, with a count that matches; neither lists every order.
func TestNetworkDemandStatusArgumentsProp(t *testing.T) {
	h := fzSeededHarness(t)
	states := map[string]string{"po-1": "NEW", "po-2": "NEW", "po-3": "SUBMITTED", "po-4": "REJECTED"}
	rapid.Check(t, func(t *rapid.T) {
		ref, args := fzOptional(t, "networkRef")
		state, _ := fzOptional(t, "state")
		if ref != nil {
			args["networkRef"] = *ref
		}
		if state != nil {
			args["state"] = *state
		}
		raw, err := json.Marshal(args)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		data, _, p := h.deps.networkDemandStatus(context.Background(), raw)
		switch {
		case ref != nil && state != nil:
			fzWantProblem(t, raw, p, 400)
		case ref != nil:
			fzCheckOne(t, raw, *ref, data, p, states)
		default:
			fzCheckFiltered(t, raw, state, data, p, states)
		}
	})
}

func fzCheckOne(t *rapid.T, raw []byte, ref string, data networkDemand, p *problem, states map[string]string) {
	_, known := states[ref]
	switch {
	case strings.TrimSpace(ref) == "" || ref != strings.TrimSpace(ref):
		fzWantProblem(t, raw, p, 400)
	case !known:
		fzWantProblem(t, raw, p, 404)
	case p != nil || data.Count != 1 || len(data.Orders) != 1 || data.Orders[0].NetworkRef != ref || data.Orders[0].State != states[ref]:
		t.Fatalf("%s -> %+v %+v", raw, data, p)
	}
}

func fzCheckFiltered(t *rapid.T, raw []byte, state *string, data networkDemand, p *problem, states map[string]string) {
	want := ""
	if state != nil {
		want = *state
		if !slices.Contains([]string{"NEW", "SUBMITTED", "ACKNOWLEDGED", "REJECTED", "CONFIRMED"}, want) {
			fzWantProblem(t, raw, p, 400)
			return
		}
	}
	fzCheckList(t, raw, data.Count, data.Orders, p, states, want)
}

func fzWantProblem(t *rapid.T, raw []byte, p *problem, status int) {
	if p == nil || p.Status != status {
		t.Fatalf("%s -> %+v, want a %d problem", raw, p, status)
	}
}

func fzCheckList(t *rapid.T, raw []byte, count int, orders []networkOrderDTO, p *problem, states map[string]string, state string) {
	if p != nil {
		t.Fatalf("%s -> %+v, want the list", raw, p)
	}
	var want []string
	for _, ref := range []string{"po-1", "po-2", "po-3", "po-4"} {
		if state == "" || states[ref] == state {
			want = append(want, ref)
		}
	}
	if count != len(want) || len(orders) != len(want) {
		t.Fatalf("%s -> count %d with %d orders, want %v", raw, count, len(orders), want)
	}
	for i, o := range orders {
		if o.NetworkRef != want[i] || o.State != states[want[i]] {
			t.Fatalf("%s -> order %d is %s/%s, want %s/%s", raw, i, o.NetworkRef, o.State, want[i], states[want[i]])
		}
	}
}

// TestAdvertisedAvailabilityArgumentsProp: sku and siteId, when given, must not be blank or padded with white
// space (a 400, never trimmed); each is taken verbatim and narrows the list to exactly the offers with that value; the answer is sorted by sku then site
// and its count matches.
func TestAdvertisedAvailabilityArgumentsProp(t *testing.T) {
	h := fzSeededHarness(t)
	rapid.Check(t, func(t *rapid.T) {
		sku, args := fzOptional(t, "sku")
		site, _ := fzOptional(t, "siteId")
		if sku != nil {
			args["sku"] = *sku
		}
		if site != nil {
			args["siteId"] = *site
		}
		raw, err := json.Marshal(args)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		data, _, p := h.deps.advertisedAvailability(context.Background(), raw)
		if fzBad(sku) || fzBad(site) {
			fzWantProblem(t, raw, p, 400)
			return
		}
		want := fzOffersMatching(sku, site)
		if p != nil || data.Count != len(want) || len(data.Offers) != len(want) {
			t.Fatalf("%s -> %+v %+v, want %v", raw, data, p, want)
		}
		for i, o := range data.Offers {
			if o.SKU != want[i][0] || o.SiteId != want[i][1] {
				t.Fatalf("%s -> offer %d is %s/%s, want %v", raw, i, o.SKU, o.SiteId, want[i])
			}
		}
	})
}

// fzBad: a given value that is blank or has leading or trailing white space.
func fzBad(v *string) bool {
	return v != nil && (strings.TrimSpace(*v) == "" || strings.TrimSpace(*v) != *v)
}

// fzOffersMatching restates the filter over the three seeded offers, in the order they must come back.
func fzOffersMatching(sku, site *string) [][2]string {
	var want [][2]string
	for _, o := range [][2]string{{"sku-1", "site-1"}, {"sku-1", "site-2"}, {"sku-2", "site-1"}} {
		if (sku == nil || o[0] == *sku) && (site == nil || o[1] == *site) {
			want = append(want, o)
		}
	}
	return want
}
