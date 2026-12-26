package pgtrace

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestRedactKeepsClassificationAndDropsText(t *testing.T) {
	const secret = "value-that-must-not-leak"
	pg := &pgconn.PgError{Severity: "ERROR", Code: "23505", Message: secret, Detail: secret}
	var got *pgconn.PgError
	if !errors.As(redact(fmt.Errorf("insert: %w", pg)), &got) || got.Code != "23505" || strings.Contains(got.Error()+got.Detail, secret) {
		t.Errorf("redact(PgError) = %v", got)
	}
	if err := redact(errors.New(secret)); strings.Contains(err.Error(), secret) {
		t.Errorf("redact(other) = %v", err)
	}
	for _, kept := range []error{nil, pgx.ErrNoRows, context.Canceled, context.DeadlineExceeded} {
		if err := redact(kept); !errors.Is(err, kept) {
			t.Errorf("redact(%v) = %v", kept, err)
		}
	}
}
