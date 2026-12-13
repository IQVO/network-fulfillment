package main

import (
	"log/slog"
	"time"
)

// defaultAckDeadlineWarningLead is how long before acknowledgeBy the
// acknowledgement sweep starts reporting an unanswered order (ADR 0040):
// enough for an operator to act inside the 24h window, not after it.
const defaultAckDeadlineWarningLead = 2 * time.Hour

// ackDeadlineWarningLead parses ACK_DEADLINE_WARNING_LEAD (ADR 0040), a Go
// duration. Unset yields the 2h default; "0" (or "0s") reports overdue
// orders only, the behaviour before ADR 0040. A negative or malformed value
// logs a warning and keeps the default.
func ackDeadlineWarningLead(get envFunc, logger *slog.Logger) time.Duration {
	d, _ := switchableInterval(logger, "ACK_DEADLINE_WARNING_LEAD", get("ACK_DEADLINE_WARNING_LEAD"), defaultAckDeadlineWarningLead)
	logger.Info("acknowledgement deadline warning lead", "ack_deadline_warning_lead", d.String())
	return d
}
