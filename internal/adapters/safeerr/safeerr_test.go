package safeerr

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	ce "github.com/cloudevents/sdk-go/v2/event"
	"github.com/jackc/pgx/v5/pgconn"
)

const secret = "do-not-repeat"

func TestDataNeverQuotesThePayload(t *testing.T) {
	for name, data := range map[string]string{
		"wrong type": `{"at":7,"n":"` + secret + `"}`,
		"bad time":   `{"at":"` + secret + `"}`,
		"syntax":     `{"n": ` + secret,
	} {
		t.Run(name, func(t *testing.T) {
			e := ce.New()
			e.SetDataContentType(ce.ApplicationJSON)
			e.DataEncoded = []byte(data)
			var dst struct {
				N  int       `json:"n"`
				At time.Time `json:"at"`
			}
			err := Data(e, &dst)
			if err == nil || strings.Contains(err.Error(), secret) {
				t.Fatalf("Data() = %v", err)
			}
		})
	}
}

func TestDescribeDropsQuotedValuesAndKeepsContext(t *testing.T) {
	_, parseErr := time.Parse(time.RFC3339, secret)
	for _, cause := range []error{parseErr, &pgconn.PgError{Message: secret, Code: "22P02"}} {
		got := Describe(fmt.Errorf("apply: %w", cause))
		if strings.Contains(got, secret) || !strings.HasPrefix(got, "apply: ") {
			t.Errorf("Describe() = %q", got)
		}
	}
	if got := Describe(errors.New("a\r\nb")); got != "ab" {
		t.Errorf("Describe() = %q, want CR/LF removed", got)
	}
	if Describe(nil) != "" {
		t.Error("Describe(nil) must be empty")
	}
}
