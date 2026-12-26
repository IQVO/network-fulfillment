package retailnetwork

import (
	"regexp"
	"strings"
)

var (
	apiErrorText = regexp.MustCompile(`retail-network: (\w+): (\d{3}) ([\w.-]*): `)
	errorCode    = regexp.MustCompile(`^([A-Za-z0-9_.-]{1,64}): `)
)

// loggableErrors is what a log line may say of a stored or received error list
// ("code: message; ..." or an APIError's text): the codes, never the network's
// messages, which quote what was sent.
func loggableErrors(list string) string {
	if list == "" {
		return ""
	}
	if m := apiErrorText.FindStringSubmatch(list); m != nil {
		return "retail-network: " + m[1] + ": " + m[2] + " " + m[3]
	}
	var codes []string
	for _, part := range strings.Split(list, "; ") {
		if m := errorCode.FindStringSubmatch(part); m != nil {
			codes = append(codes, m[1])
		}
	}
	if len(codes) == 0 {
		return "redacted"
	}
	return sanitizeLog(strings.Join(codes, "; "))
}
