package usecases

import (
	"strings"

	"github.com/claudioed/network-fulfillment/internal/application/errdesc"
)

// Event-derived values (CloudEvent ids, types, subjects, payload fields such as
// shipment refs and ASNs, decode and use-case errors) are external input: strip
// CR and LF before they reach a log attribute so a crafted event cannot forge
// a log line.

// sanitizeLog strips CR and LF from s before it is logged.
func sanitizeLog(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "\r", ""), "\n", "")
}

// sanitizeErr is sanitizeLog for an error's text ("" for a nil error).
func sanitizeErr(err error) string {
	return errdesc.Log(err)
}
