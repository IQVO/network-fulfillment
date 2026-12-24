package usecases_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/claudioed/network-fulfillment/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/kafka"
	"github.com/claudioed/network-fulfillment/internal/application/contract"
	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

// The doubles of the service model test (service_model_prop_test.go). The repository and the
// shipment-confirmation ledger are the real in-memory adapters; the network and order-management are
// fakes that record every call and answer what the model told them to.

var (
	errSvcRaise   = errors.New("order-management unavailable")
	errSvcRelease = errors.New("order-management release timed out")
	errSvcStatus  = errors.New("transaction status unavailable")
)

type svcClock struct{ t time.Time }

func (c *svcClock) Now() time.Time { return c.t }

func svcLocal(ref shared.NetworkRef) shared.LocalOrderId {
	return shared.LocalOrderId("lo-" + string(ref))
}

// svcPlanner is order-management: the held order of a network ref is always "lo-<ref>" (its
// Idempotency-Key replays the same order), feasibility is per ref, and the raise and the release fail
// while the model says so.
type svcPlanner struct {
	feasible    map[shared.NetworkRef]bool
	raiseFails  bool
	releaseFail bool
	calls       map[string]int
}

func (p *svcPlanner) RaiseHeldOrder(_ context.Context, req contract.HeldOrderRequest) (contract.HeldOrderResult, error) {
	p.calls["raise:"+string(req.NetworkRef)]++
	if p.raiseFails {
		return contract.HeldOrderResult{}, errSvcRaise
	}
	return contract.HeldOrderResult{LocalOrderId: svcLocal(req.NetworkRef), Feasible: p.feasible[req.NetworkRef]}, nil
}

func (p *svcPlanner) ReleaseHeldOrder(_ context.Context, id shared.LocalOrderId) error {
	p.calls["release:"+string(id)]++
	if p.releaseFail {
		return errSvcRelease
	}
	return nil
}

func (p *svcPlanner) CancelHeldOrder(_ context.Context, id shared.LocalOrderId) error {
	p.calls["cancel:"+string(id)]++
	return nil
}

type svcAnswer struct {
	Accepted bool
	Reason   shared.RejectionReason
}

// svcGateway is the retail network: it records every answer, label request and shipment confirmation
// per ref, and reports the transaction status the model chose (an absent verdict is an error).
type svcGateway struct {
	answers  map[shared.NetworkRef][]svcAnswer
	labels   map[shared.NetworkRef][]int
	shipped  map[shared.NetworkRef]int
	verdicts map[shared.NetworkRef]contract.SubmissionStatusValue
}

func newSvcGateway() *svcGateway {
	return &svcGateway{
		answers: map[shared.NetworkRef][]svcAnswer{}, labels: map[shared.NetworkRef][]int{},
		shipped: map[shared.NetworkRef]int{}, verdicts: map[shared.NetworkRef]contract.SubmissionStatusValue{},
	}
}

func (g *svcGateway) PollDemand(context.Context, time.Time) ([]contract.InboundDemand, error) {
	return nil, nil
}

func (g *svcGateway) SubmitAcknowledgement(_ context.Context, ref shared.NetworkRef, a contract.Acknowledgement) error {
	g.answers[ref] = append(g.answers[ref], svcAnswer{Accepted: a.Accepted, Reason: a.Reason})
	return nil
}

func (g *svcGateway) SubmitInventoryFeed(context.Context, contract.InventoryFeed) (contract.FeedResult, error) {
	return contract.FeedResult{}, nil
}

func (g *svcGateway) DeclareNodeProfile(context.Context, contract.NodeProfile) (contract.ProfileResult, error) {
	return contract.ProfileResult{}, nil
}

func (g *svcGateway) RequestLabel(_ context.Context, ref shared.NetworkRef, packages int) ([]contract.LabelResult, error) {
	g.labels[ref] = append(g.labels[ref], packages)
	return []contract.LabelResult{{LabelRef: "label-" + string(ref)}}, nil
}

func (g *svcGateway) SubmissionStatus(_ context.Context, ref shared.NetworkRef) (contract.SubmissionStatusValue, error) {
	v, ok := g.verdicts[ref]
	if !ok {
		return "", errSvcStatus
	}
	return v, nil
}

func (g *svcGateway) SubmitShipmentConfirmation(_ context.Context, ref shared.NetworkRef, _ time.Time) error {
	g.shipped[ref]++
	return nil
}

// svcWire is one published event as a consumer sees it: the CloudEvents type and subject decoded from the
// bytes the real integration-topic encoder produces, plus the domain event that went in.
type svcWire struct {
	Type, Subject string
	Event         any
}

// svcPublisher tees every Publish through kafka.Publisher.Encode (no writer: nothing is sent) and
// cloudevents.Decode, so the test asserts what reaches the wire, not only what the use case built.
type svcPublisher struct {
	enc *kafka.Publisher
	ids map[string]bool
	got []svcWire
}

func newSvcPublisher() *svcPublisher {
	p := &svcPublisher{ids: map[string]bool{}}
	n := 0
	p.enc = &kafka.Publisher{NewId: func() string { n++; return fmt.Sprintf("00000000-0000-4000-8000-%012d", n) }}
	return p
}

func (p *svcPublisher) Publish(ctx context.Context, event any) error {
	de, ok := event.(shared.DomainEvent)
	if !ok {
		return fmt.Errorf("not a domain event: %T", event)
	}
	encoded, err := p.enc.Encode(ctx, de)
	if err != nil {
		return err
	}
	for _, e := range encoded {
		ce, err := cloudevents.Decode(e.Value)
		if err != nil {
			return fmt.Errorf("decode %s: %w", de.EventName(), err)
		}
		if ce.SpecVersion() != "1.0" || p.ids[ce.ID()] {
			return fmt.Errorf("event %s: specversion %q, id %q reused=%v", de.EventName(), ce.SpecVersion(), ce.ID(), p.ids[ce.ID()])
		}
		p.ids[ce.ID()] = true
		p.got = append(p.got, svcWire{Type: ce.Type(), Subject: ce.Subject(), Event: event})
	}
	return nil
}

func (p *svcPublisher) take() []svcWire {
	out := p.got
	p.got = nil
	return out
}

func svcQuietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }
