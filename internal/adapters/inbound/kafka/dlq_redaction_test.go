package kafka

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	kafkago "github.com/segmentio/kafka-go"
)

// A Postgres error text quotes values; the x-dlq-error header must not.
func TestDeadLetterHeaderCarriesNoPostgresErrorText(t *testing.T) {
	const secret = "value-that-must-not-leak"
	cause := fmt.Errorf("save: %w", &pgconn.PgError{Severity: "ERROR", Code: "22P02", Message: `invalid input syntax: "` + secret + `"`})

	for _, h := range deadLetterMessage(kafkago.Message{}, "t", cause, time.Now()).Headers {
		if h.Key != dlqHeaderError {
			continue
		}
		if got := string(h.Value); strings.Contains(got, secret) || !strings.Contains(got, "22P02") {
			t.Errorf("x-dlq-error = %q", got)
		}
		return
	}
	t.Fatal("no x-dlq-error header")
}
