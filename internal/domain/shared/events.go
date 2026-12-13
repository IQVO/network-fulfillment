package shared

import "time"

// DomainEvent is the minimal shape every event raised by this domain
// implements — mirrors the same lightweight interface used across the
// fleet's other services (see e.g. process-path-management's or
// labor-performance's domain/shared package), which the outbound Kafka
// adapter wraps in a CloudEvents-style envelope, not the domain layer.
//
// Events carry NO serialisation tags: their JSON wire shape lives in the
// adapter (internal/adapters/outbound/eventwire), guarded by the
// no-struct-tags sensor in internal/architecture.
type DomainEvent interface {
	EventName() string
	OccurredAt() time.Time
}

// NetworkOrderReceived is raised the moment demand from the network is
// turned into a NetworkOrder aggregate — whether or not every line could
// be translated. It is the fact "the network sent us this, and the
// acknowledgement clock is now running", independent of how we go on to
// answer it.
type NetworkOrderReceived struct {
	NetworkRef     NetworkRef
	SiteId         SiteId
	RequiredShipBy time.Time
	AcknowledgeBy  time.Time
	// LineCount is the number of lines that were successfully translated
	// into our vocabulary. Zero for demand rejected as untranslatable
	// (ReceiveUntranslatable) — that order is lineless by construction.
	LineCount int
	At        time.Time
}

func (e NetworkOrderReceived) EventName() string     { return "NetworkOrderReceived" }
func (e NetworkOrderReceived) OccurredAt() time.Time { return e.At }

// NetworkOrderSubmitted is raised the moment the order moves to
// SUBMITTED: we decided to fulfil it in full, a local held order exists
// in order-management, and the network has been told yes — but that
// submission is only accepted-for-processing, not yet reconciled against
// the network's transaction status (ADR 0001 §5).
//
// It is exactly what NetworkOrderAcknowledged v1 announced (ADR 0016);
// the fact keeps its truthful name. Consumers must not read it as a
// settled commitment: the settle is NetworkOrderAcknowledged (v2).
type NetworkOrderSubmitted struct {
	NetworkRef   NetworkRef
	SiteId       SiteId
	LocalOrderId LocalOrderId
	// ReceivedAt is carried alongside At so a consumer can compute
	// receipt -> submission latency (At - ReceivedAt) without a second
	// lookup.
	ReceivedAt time.Time
	At         time.Time
}

func (e NetworkOrderSubmitted) EventName() string     { return "NetworkOrderSubmitted" }
func (e NetworkOrderSubmitted) OccurredAt() time.Time { return e.At }

// NetworkOrderAcknowledged is raised when the order SETTLES ACKNOWLEDGED:
// ReconcileSubmittedOrders saw the network's own transaction-status
// record report SUCCESS for the submission (ADR 0001 §5). It is a settled
// commitment, never an in-flight one.
//
// Before ADR 0016 this event was published at SUBMITTED (what
// NetworkOrderSubmitted now announces) and the settle raised nothing; the
// changed meaning is published as the v2 wire type/dataschema (the domain
// type keeps its name — versioning is an adapter concern). A failed
// reconciliation raises NetworkOrderRejected with reason
// SUBMISSION_FAILED instead and never this event.
type NetworkOrderAcknowledged struct {
	NetworkRef   NetworkRef
	SiteId       SiteId
	LocalOrderId LocalOrderId
	// ReceivedAt is carried alongside At so a consumer can compute
	// acknowledgement latency (At - ReceivedAt) without a second lookup —
	// exactly the "Acknowledgement & Translation" report's own metric.
	ReceivedAt time.Time
	At         time.Time
}

func (e NetworkOrderAcknowledged) EventName() string     { return "NetworkOrderAcknowledged" }
func (e NetworkOrderAcknowledged) OccurredAt() time.Time { return e.At }

// RejectionReason distinguishes WHY an order was refused, so a consumer
// (in particular the analytics data product) can split rejections by
// cause rather than treat every "no" the same way — an untranslatable
// product is a catalogue gap, an infeasible deadline is a capacity
// signal, and a missed acknowledgement window is an operational failure.
// These four are exhaustive over every path that calls
// NetworkOrder.Reject() in this codebase today.
type RejectionReason string

const (
	// RejectionReasonUntranslatableSKU: the Anti-Corruption Layer had no
	// SKU mapping for one or more lines (shared.ErrUnknownProduct).
	RejectionReasonUntranslatableSKU RejectionReason = "UNTRANSLATABLE_SKU"

	// RejectionReasonInfeasibleDeadline: order-management's promise
	// policy could not meet the network's requiredShipBy.
	RejectionReasonInfeasibleDeadline RejectionReason = "INFEASIBLE_DEADLINE"

	// RejectionReasonAcknowledgementDeadlineMissed: the 24h
	// acknowledgement window closed with no answer ever sent
	// (SweepAcknowledgementDeadlines).
	RejectionReasonAcknowledgementDeadlineMissed RejectionReason = "ACKNOWLEDGEMENT_DEADLINE_MISSED"

	// RejectionReasonSubmissionFailed: a submitted acknowledgement's
	// transaction-status reconciliation (ADR 0001 §5) reported FAILURE —
	// the network itself refused what we told it we would do
	// (ReconcileSubmittedOrders).
	RejectionReasonSubmissionFailed RejectionReason = "SUBMISSION_FAILED"
)

// NetworkOrderRejected is raised whenever we tell the network no — inside
// the window (untranslatable product, infeasible deadline) or because the
// window itself closed unanswered (the sweep).
type NetworkOrderRejected struct {
	NetworkRef NetworkRef
	SiteId     SiteId
	Reason     RejectionReason
	At         time.Time
}

func (e NetworkOrderRejected) EventName() string     { return "NetworkOrderRejected" }
func (e NetworkOrderRejected) OccurredAt() time.Time { return e.At }

// NetworkOrderShipmentConfirmed is raised once a shipment has been
// confirmed back to the network, closing the order.
//
// It is raised by ConfirmNetworkOrderShipment, which is driven by the
// ShipmentConfirmed consumer of outbound-shipping's events (the primary
// trigger, joined on NetworkOrder.localOrderId) and by the explicit
// POST /network-orders/{networkRef}/shipment-confirmation endpoint (the
// operator fallback), per ADR 0014 and its 2026-11-06 addendum. It is not
// driven by a PackageManifested consumer.
type NetworkOrderShipmentConfirmed struct {
	NetworkRef   NetworkRef
	SiteId       SiteId
	LocalOrderId LocalOrderId
	At           time.Time
}

func (e NetworkOrderShipmentConfirmed) EventName() string     { return "NetworkOrderShipmentConfirmed" }
func (e NetworkOrderShipmentConfirmed) OccurredAt() time.Time { return e.At }

// AcknowledgementRiskPhase says where an at-risk order stands against its
// acknowledgeBy instant (ADR 0040).
type AcknowledgementRiskPhase string

const (
	// AcknowledgementRiskApproaching: still inside the window, within the
	// warning lead (ACK_DEADLINE_WARNING_LEAD) of acknowledgeBy.
	AcknowledgementRiskApproaching AcknowledgementRiskPhase = "APPROACHING"
	// AcknowledgementRiskOverdue: past acknowledgeBy, still unanswered.
	AcknowledgementRiskOverdue AcknowledgementRiskPhase = "OVERDUE"
)

// AcknowledgementDeadlineAtRisk is raised by SweepAcknowledgementDeadlines
// for every order found still NEW within the warning lead of, or past, its
// acknowledgeBy instant (ADR 0001 §6 as amended by ADR 0040; Phase tells
// the two apart). It is a REPORTED FACT, not a state transition: the sweep
// itself never mutates the aggregate, and this event is expected to
// re-fire on every pass for as long as the condition holds true — a
// consumer must not treat it as edge-triggered. RejectOverdueOrders is
// the separate path that performs the actual rejection, with its own
// audit trail (NetworkOrderRejected, reason=ACKNOWLEDGEMENT_DEADLINE_MISSED).
type AcknowledgementDeadlineAtRisk struct {
	NetworkRef    NetworkRef
	SiteId        SiteId
	AcknowledgeBy time.Time
	Phase         AcknowledgementRiskPhase
	At            time.Time
}

func (e AcknowledgementDeadlineAtRisk) EventName() string     { return "AcknowledgementDeadlineAtRisk" }
func (e AcknowledgementDeadlineAtRisk) OccurredAt() time.Time { return e.At }

// HoldAnswer is what order-management answered to the cancel that freed an
// orphaned hold.
type HoldAnswer string

const (
	// HoldAnswerCancelled: a 2xx, the hold was cancelled by this cancel.
	HoldAnswerCancelled HoldAnswer = "CANCELLED"

	// HoldAnswerNotFound: a 404, the hold no longer existed. Done all the
	// same: the reservations the hold stood for are gone.
	HoldAnswerNotFound HoldAnswer = "NOT_FOUND"
)

// OrphanedHoldCancelled is raised by SweepOrphanedHolds once per hold it freed
// (ADR 0024): the order-management order raised for this demand was still held
// past acknowledgeBy plus the grace, nobody decided it, and order-management
// confirmed it is gone. It is a REPORTED FACT about a hold that leaked, not a
// state transition of the protocol: the order keeps its state (RejectOverdueOrders
// owns that). A hold found already released raises nothing: it was not an orphan.
type OrphanedHoldCancelled struct {
	NetworkRef    NetworkRef
	SiteId        SiteId
	LocalOrderId  LocalOrderId
	AcknowledgeBy time.Time
	Answer        HoldAnswer
	At            time.Time
}

func (e OrphanedHoldCancelled) EventName() string     { return "OrphanedHoldCancelled" }
func (e OrphanedHoldCancelled) OccurredAt() time.Time { return e.At }
