package contract

import "errors"

// ErrHeldOrderNotHeld: order-management refused the release because the order
// was not raised held (409 order-not-held). Its lines release themselves at
// allocation, so a retry can never turn this into a release (ADR 0039).
var ErrHeldOrderNotHeld = errors.New("order-management: order was not held at intake")

// HoldReleaseOutcome is the label of the held-order release counter
// (network_fulfillment.held_orders.released, ADR 0039).
type HoldReleaseOutcome string

const (
	// HoldReleaseReleased: order-management released the hold and the
	// RELEASED outcome is recorded.
	HoldReleaseReleased HoldReleaseOutcome = "released"
	// HoldReleaseFailed: the release, or its record, failed; the hold stays
	// open and the release pass retries it.
	HoldReleaseFailed HoldReleaseOutcome = "failed"
	// HoldReleaseTerminal: order-management answered order-not-found or
	// order-not-held. The hold is settled, never retried, never cancelled.
	HoldReleaseTerminal HoldReleaseOutcome = "terminal"
)
