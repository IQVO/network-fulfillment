// Package memory holds in-memory outbound adapters. They are TEST DOUBLES
// for the unit and BDD tests only: no production binary (cmd/**) may
// import this package, and the architecture sensor
// TestRuntimeBinaryHasNoInMemoryAdapters fails the build if one does.
// The service runs on the Postgres adapters.
package memory

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/claudioed/network-fulfillment/internal/domain/capabilityoffer"
	"github.com/claudioed/network-fulfillment/internal/domain/networkorder"
	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

// NetworkOrderRepo is an in-memory ports.NetworkOrderRepo.
type NetworkOrderRepo struct {
	mu     sync.RWMutex
	orders map[shared.NetworkRef]*networkorder.NetworkOrder
}

func NewNetworkOrderRepo() *NetworkOrderRepo {
	return &NetworkOrderRepo{orders: make(map[shared.NetworkRef]*networkorder.NetworkOrder)}
}

func (r *NetworkOrderRepo) Save(_ context.Context, o *networkorder.NetworkOrder) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	// Same optimistic-locking contract as the Postgres adapter (migration
	// 0013): a write against a version other than the one this aggregate
	// loaded is a lost update, not a silent overwrite. As in Postgres the
	// guard binds only aggregates that have seen a row (LoadedFromStorage):
	// a freshly received aggregate is an intake write the upsert applies
	// as it always did. Because this repo stores the aggregate pointer
	// itself, two live instances of one ref only exist when a test or use
	// case deliberately builds them — exactly the races the conditional
	// UPDATE guards in production.
	if existing := r.orders[o.NetworkRef()]; existing != nil && existing != o &&
		o.LoadedFromStorage() && existing.Version() != o.Version() {
		return networkorder.ErrVersionConflict
	}
	r.orders[o.NetworkRef()] = o
	o.AdvanceVersion()
	return nil
}

// FindByRef returns (nil, nil) when no order has this ref — "not found"
// is the application's concern, not the repository's.
func (r *NetworkOrderRepo) FindByRef(_ context.Context, ref shared.NetworkRef) (*networkorder.NetworkOrder, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.orders[ref], nil
}

// FindByLocalOrderId returns the NetworkOrder whose demand became this
// order-management OrderId (the ShipmentConfirmed join key), or (nil, nil)
// when none does. Deterministic on ref, mirroring the Postgres adapter.
func (r *NetworkOrderRepo) FindByLocalOrderId(_ context.Context, localOrderId shared.LocalOrderId) (*networkorder.NetworkOrder, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var match *networkorder.NetworkOrder
	for _, ref := range r.sortedRefs() {
		if id := r.orders[ref].LocalOrderId(); id != nil && *id == localOrderId {
			match = r.orders[ref]
			break
		}
	}
	return match, nil
}

func (r *NetworkOrderRepo) sortedRefs() []shared.NetworkRef {
	refs := make([]shared.NetworkRef, 0, len(r.orders))
	for ref := range r.orders {
		refs = append(refs, ref)
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i] < refs[j] })
	return refs
}

// ListUnanswered returns every order still in NEW, soonest acknowledgement
// deadline first (ties broken by networkRef so the order is total and
// stable). apis/openapi.yaml promises "soonest deadline first" and the
// Postgres adapter does `ORDER BY acknowledge_by`; this double sorts the
// same way so tests see the same contract. The sweep must still not
// depend on the order — it does not — but the REST surface does.
func (r *NetworkOrderRepo) ListUnanswered(_ context.Context) ([]*networkorder.NetworkOrder, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []*networkorder.NetworkOrder
	for _, o := range r.orders {
		if o.State() == networkorder.StateNew {
			out = append(out, o)
		}
	}
	sortByDeadline(out)
	return out, nil
}

// ListSubmitted returns every order currently SUBMITTED — accepted and
// told to the network, but not yet reconciled. See ListUnanswered's
// comment on iteration order; the same applies here.
func (r *NetworkOrderRepo) ListSubmitted(_ context.Context) ([]*networkorder.NetworkOrder, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []*networkorder.NetworkOrder
	for _, o := range r.orders {
		if o.State() == networkorder.StateSubmitted {
			out = append(out, o)
		}
	}
	return out, nil
}

// ListAll returns every order regardless of state. Iteration order is
// deliberately not specified, for the same reason as ListUnanswered.
func (r *NetworkOrderRepo) ListAll(_ context.Context) ([]*networkorder.NetworkOrder, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*networkorder.NetworkOrder, 0, len(r.orders))
	for _, o := range r.orders {
		out = append(out, o)
	}
	return out, nil
}

// ListOpenHolds returns every order whose order-management hold is recorded
// and has no outcome, in NEW or REJECTED (ADR 0024 §3), oldest acknowledgement
// deadline first so a pass frees the longest-leaked hold first. It matches
// the Postgres query's narrowing, not the orphan rule: the sweep still asks
// the domain whether acknowledgeBy plus the grace has passed.
func (r *NetworkOrderRepo) ListOpenHolds(_ context.Context) ([]*networkorder.NetworkOrder, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []*networkorder.NetworkOrder
	for _, o := range r.orders {
		if !o.HoldOpen() {
			continue
		}
		if o.State() == networkorder.StateNew || o.State() == networkorder.StateRejected {
			out = append(out, o)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].AcknowledgeBy().Equal(out[j].AcknowledgeBy()) {
			return out[i].AcknowledgeBy().Before(out[j].AcknowledgeBy())
		}
		return out[i].NetworkRef() < out[j].NetworkRef()
	})
	return out, nil
}

// ListUnreleasedHolds returns up to limit committed orders (ACKNOWLEDGED or
// CONFIRMED) whose hold is open: never attempted first, then the least
// recently failed, then the oldest acknowledgement deadline, ties by ref. It
// matches the Postgres query's narrowing and ORDER BY.
func (r *NetworkOrderRepo) ListUnreleasedHolds(_ context.Context, limit int) ([]*networkorder.NetworkOrder, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []*networkorder.NetworkOrder
	for _, o := range r.orders {
		if o.ReleasePending() {
			out = append(out, o)
		}
	}
	sortByDeadline(out)
	sort.SliceStable(out, func(i, j int) bool {
		return releaseAttemptBefore(out[i].HoldReleaseAttemptedAt(), out[j].HoldReleaseAttemptedAt())
	})
	return out[:min(len(out), max(limit, 0))], nil
}

// releaseAttemptBefore orders hold_release_attempted_at NULLS FIRST: a zero
// instant (never attempted) before any attempt, then the oldest attempt.
func releaseAttemptBefore(a, b time.Time) bool {
	if a.IsZero() || b.IsZero() {
		return a.IsZero() && !b.IsZero()
	}
	return a.Before(b)
}

// sortByDeadline orders by acknowledgeBy, ties by network ref.
func sortByDeadline(out []*networkorder.NetworkOrder) {
	sort.Slice(out, func(i, j int) bool {
		if !out[i].AcknowledgeBy().Equal(out[j].AcknowledgeBy()) {
			return out[i].AcknowledgeBy().Before(out[j].AcknowledgeBy())
		}
		return out[i].NetworkRef() < out[j].NetworkRef()
	})
}

// ListPendingShipments returns up to limit orders carrying a shipment noted
// before their acknowledgement: those no longer SUBMITTED first, then the
// oldest noted first, ties by ref. It matches the Postgres query's ORDER BY.
func (r *NetworkOrderRepo) ListPendingShipments(_ context.Context, limit int) ([]*networkorder.NetworkOrder, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []*networkorder.NetworkOrder
	for _, o := range r.orders {
		if _, ok := o.PendingShipment(); ok {
			out = append(out, o)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if si, sj := out[i].State() == networkorder.StateSubmitted, out[j].State() == networkorder.StateSubmitted; si != sj {
			return sj
		}
		pi, _ := out[i].PendingShipment()
		pj, _ := out[j].PendingShipment()
		if !pi.NotedAt.Equal(pj.NotedAt) {
			return pi.NotedAt.Before(pj.NotedAt)
		}
		return out[i].NetworkRef() < out[j].NetworkRef()
	})
	if limit < 0 {
		limit = 0
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// CapabilityOfferRepo is an in-memory ports.CapabilityOfferRepo, keyed
// by (SKU, SiteId) so Save genuinely upserts the one current snapshot
// per pair rather than accumulating history.
type CapabilityOfferRepo struct {
	mu     sync.RWMutex
	offers map[capabilityOfferKey]capabilityoffer.CapabilityOffer
}

type capabilityOfferKey struct {
	sku    shared.SKU
	siteId shared.SiteId
}

func NewCapabilityOfferRepo() *CapabilityOfferRepo {
	return &CapabilityOfferRepo{offers: make(map[capabilityOfferKey]capabilityoffer.CapabilityOffer)}
}

func (r *CapabilityOfferRepo) Save(_ context.Context, o capabilityoffer.CapabilityOffer) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.offers[capabilityOfferKey{sku: o.SKU(), siteId: o.SiteId()}] = o
	return nil
}

func (r *CapabilityOfferRepo) ListAll(_ context.Context) ([]capabilityoffer.CapabilityOffer, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]capabilityoffer.CapabilityOffer, 0, len(r.offers))
	for _, o := range r.offers {
		out = append(out, o)
	}
	return out, nil
}
