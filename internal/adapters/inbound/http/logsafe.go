package http

import "strings"

// sanitizeForLog strips CR/LF from a value before it is logged (CWE-117).
func sanitizeForLog(s string) string {
	return strings.NewReplacer("\n", "", "\r", "").Replace(s)
}
