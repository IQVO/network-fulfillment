package capabilityoffer

import (
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

var propComputedAt = time.Date(2026, 11, 2, 9, 30, 0, 0, time.FixedZone("BRT", -3*3600))

// propNewError restates New's documented validation order.
func propNewError(sku, site string, advertised, physical int, basis Basis) error {
	switch {
	case sku == "":
		return ErrEmptySKU
	case site == "":
		return ErrEmptySiteId
	case advertised < 0:
		return ErrNegativeQuantity
	case advertised > physical:
		return ErrAdvertisedExceedsPhysical
	case basis != BasisPhysical && basis != BasisThroughputConstrained:
		return ErrUnknownBasis
	}
	return nil
}

// TestNewValidatesEveryFieldProp: New succeeds exactly when the SKU and site are non-empty, the advertised
// quantity is non-negative and not above the physical availability and the basis is one of the two; otherwise
// it reports the first failing field in the documented order. A built offer carries its inputs and a UTC
// timestamp.
func TestNewValidatesEveryFieldProp(t *testing.T) {
	text := rapid.SampledFrom([]string{"", "sku-1", " "})
	bases := rapid.SampledFrom([]Basis{BasisPhysical, BasisThroughputConstrained, "", "physical", "BOGUS"})
	rapid.Check(t, func(t *rapid.T) {
		sku, site := text.Draw(t, "sku"), text.Draw(t, "site")
		advertised := rapid.IntRange(-3, 100).Draw(t, "advertised")
		physical := rapid.IntRange(-3, 100).Draw(t, "physical")
		basis := bases.Draw(t, "basis")
		want := propNewError(sku, site, advertised, physical, basis)
		o, err := New(shared.SKU(sku), shared.SiteId(site), advertised, physical, basis, propComputedAt)
		if !errors.Is(err, want) || (want == nil && err != nil) {
			t.Fatalf("New(%q,%q,%d,%d,%q) err = %v, want %v", sku, site, advertised, physical, basis, err, want)
		}
		if want != nil {
			if o != (CapabilityOffer{}) {
				t.Fatalf("a refused offer is the zero offer, got %+v", o)
			}
			return
		}
		if string(o.SKU()) != sku || string(o.SiteId()) != site || o.AdvertisedQuantity() != advertised || o.Basis() != basis {
			t.Fatalf("offer %+v does not carry its inputs", o)
		}
		if o.ComputedAt().Location() != time.UTC || !o.ComputedAt().Equal(propComputedAt) {
			t.Fatalf("ComputedAt = %v, want %v in UTC", o.ComputedAt(), propComputedAt)
		}
	})
}

// TestComputeIsTheLesserOfPhysicalAndThroughputProp: ADR 0001's formula. With no known throughput, or a
// feasible figure at or above physical stock, the offer is physical and PHYSICAL. Otherwise it is throughput
// constrained at max(feasible, 0). Either way it is never above physical stock and never negative.
func TestComputeIsTheLesserOfPhysicalAndThroughputProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		physical := rapid.IntRange(0, 500).Draw(t, "physical")
		feasible := rapid.IntRange(-50, 600).Draw(t, "feasible")
		known := rapid.Bool().Draw(t, "known")
		o, err := Compute("sku-1", "site-1", physical, feasible, known, propComputedAt)
		if err != nil {
			t.Fatalf("Compute(%d,%d,%v): %v", physical, feasible, known, err)
		}
		wantQty, wantBasis := physical, BasisPhysical
		if known && feasible < physical {
			wantQty, wantBasis = max(feasible, 0), BasisThroughputConstrained
		}
		if o.AdvertisedQuantity() != wantQty || o.Basis() != wantBasis {
			t.Fatalf("Compute(physical=%d, feasible=%d, known=%v) = %d %s, want %d %s",
				physical, feasible, known, o.AdvertisedQuantity(), o.Basis(), wantQty, wantBasis)
		}
		if o.AdvertisedQuantity() > physical || o.AdvertisedQuantity() < 0 {
			t.Fatalf("advertised %d outside 0..%d", o.AdvertisedQuantity(), physical)
		}
		if known && feasible >= 0 && o.AdvertisedQuantity() != min(physical, feasible) {
			t.Fatalf("advertised %d != min(%d, %d)", o.AdvertisedQuantity(), physical, feasible)
		}
	})
}

// TestComputeRefusesNegativePhysicalProp: stock cannot be negative, so a negative physical availability is
// refused (the advertised quantity would be negative or above the stock) rather than advertised.
func TestComputeRefusesNegativePhysicalProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		physical := rapid.IntRange(-100, -1).Draw(t, "physical")
		feasible := rapid.IntRange(-50, 50).Draw(t, "feasible")
		known := rapid.Bool().Draw(t, "known")
		if o, err := Compute("sku-1", "site-1", physical, feasible, known, propComputedAt); err == nil {
			t.Fatalf("Compute(physical=%d) = %+v, want a refusal", physical, o)
		}
	})
}

// TestParseBasisProp: the closed vocabulary parses exactly its own spelling.
func TestParseBasisProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		raw := rapid.OneOf(rapid.SampledFrom([]string{string(BasisPhysical), string(BasisThroughputConstrained)}), rapid.String()).Draw(t, "raw")
		known := raw == string(BasisPhysical) || raw == string(BasisThroughputConstrained)
		got, err := ParseBasis(raw)
		if known != (err == nil) || (known && string(got) != raw) || (!known && (!errors.Is(err, ErrUnknownBasis) || got != "")) {
			t.Fatalf("ParseBasis(%q) = %q, %v (known %v)", raw, got, err, known)
		}
	})
}
