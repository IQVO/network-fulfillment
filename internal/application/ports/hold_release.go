package ports

import (
	"context"

	"github.com/claudioed/network-fulfillment/internal/application/contract"
)

// HoldReleaseMetrics counts what each attempt to release a committed order's
// hold ended as (ADR 0039), one call per attempt, from both the reconcile pass
// and the release pass. A nil implementation is valid: nothing is counted.
type HoldReleaseMetrics interface {
	Released(ctx context.Context, outcome contract.HoldReleaseOutcome)
}
