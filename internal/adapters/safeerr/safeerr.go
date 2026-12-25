// Package safeerr describes errors without the values they quote. JSON, time,
// CloudEvents and Postgres errors repeat the input that failed (the SDK's
// DataAs error carries the whole payload), and that text would reach logs, span
// status and the x-dlq-error header.
package safeerr

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	ce "github.com/cloudevents/sdk-go/v2/event"
	"github.com/jackc/pgx/v5/pgconn"
)

// Data is e.DataAs(dst) with an error that names only the kind, field and
// offset of the failure. dst must be a non-nil pointer.
func Data(e ce.Event, dst any) error {
	if e.DataAs(dst) == nil {
		return nil
	}
	fresh := reflect.New(reflect.TypeOf(dst).Elem()).Interface()
	if reason, ok := decodeReason(json.Unmarshal(e.Data(), fresh)); ok {
		return errors.New(reason)
	}
	return errors.New("cannot decode event data")
}

// Envelope describes why a CloudEvents envelope was rejected.
func Envelope(err error) string {
	var invalid ce.ValidationError
	if errors.As(err, &invalid) {
		names := make([]string, 0, len(invalid))
		for name := range invalid {
			names = append(names, name)
		}
		sort.Strings(names)
		return "invalid attributes: " + strings.Join(names, ", ")
	}
	if reason, ok := decodeReason(err); ok {
		return reason
	}
	return "malformed envelope"
}

// Describe is err's text for a log line or a span: values quoted by a decode
// or database error are replaced by a description, and CR/LF are removed. It
// is "" for a nil error.
func Describe(err error) string {
	if err == nil {
		return ""
	}
	text := err.Error()
	var (
		pgErr    *pgconn.PgError
		parseErr *time.ParseError
		typeErr  *json.UnmarshalTypeError
	)
	if errors.As(err, &pgErr) {
		text = strings.ReplaceAll(text, pgErr.Error(), "database error (SQLSTATE "+pgErr.Code+")")
	}
	if errors.As(err, &parseErr) {
		text = strings.ReplaceAll(text, parseErr.Error(), "invalid timestamp")
	}
	if errors.As(err, &typeErr) {
		reason, _ := decodeReason(typeErr)
		text = strings.ReplaceAll(text, typeErr.Error(), reason)
	}
	return strings.NewReplacer("\r", "", "\n", "").Replace(text)
}

// decodeReason describes a JSON or timestamp decode error; ok is false for any
// other error, including nil.
func decodeReason(err error) (string, bool) {
	var (
		syntaxErr *json.SyntaxError
		typeErr   *json.UnmarshalTypeError
		parseErr  *time.ParseError
	)
	switch {
	case errors.As(err, &syntaxErr):
		return fmt.Sprintf("invalid JSON at offset %d", syntaxErr.Offset), true
	case errors.As(err, &typeErr):
		return fmt.Sprintf("wrong JSON type for field %q at offset %d", typeErr.Field, typeErr.Offset), true
	case errors.As(err, &parseErr):
		return "invalid timestamp", true
	}
	return "", false
}
