package pathcapacitycache

import (
	"github.com/claudioed/network-fulfillment/internal/adapters/safeerr"
)

// Event-derived values (CloudEvent types, payload fields, decode errors) are
// external input: strip CR and LF before they reach a log attribute so a
// crafted event cannot forge a log line.

// sanitizeErr is the CR/LF strip for an error's text ("" for a nil error).
func sanitizeErr(err error) string {
	return safeerr.Describe(err)
}
