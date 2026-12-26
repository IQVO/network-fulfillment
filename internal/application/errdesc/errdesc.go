// Package errdesc describes an error for a log line, a span or a dead-letter
// header without the values its text would otherwise quote: database, JSON,
// timestamp and number errors, request URL queries and upstream answers.
package errdesc

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// sqlStater is implemented by *pgconn.PgError.
type sqlStater interface {
	error
	SQLState() string
}

// logSafer is an error that quotes text it must not log and knows how to say
// the rest.
type logSafer interface {
	error
	LogSafe() string
}

// quoting marks the part of an error's text that came from somewhere else.
type quoting struct {
	error
	quoted, safe string
}

func (q *quoting) Unwrap() error { return q.error }

// LogSafe is the text with the quoted part replaced.
func (q *quoting) LogSafe() string {
	if q.quoted == "" {
		return q.Error()
	}
	return strings.ReplaceAll(q.Error(), q.quoted, q.safe)
}

// Quoting returns err, its text and chain unchanged, such that Log writes safe
// where err's text says quoted (an upstream answer, for example).
func Quoting(err error, quoted, safe string) error {
	return &quoting{error: err, quoted: quoted, safe: safe}
}

var lineBreaks = strings.NewReplacer("\r", "", "\n", "")

// Log is err's text on one line with every quoted value replaced by a
// description of its kind, wherever in the error tree it sits. The wrapping
// context is kept. It is "" for a nil error.
func Log(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	walk(err, func(cause error, desc string) { msg = strings.ReplaceAll(msg, cause.Error(), desc) })
	return lineBreaks.Replace(msg)
}

func walk(err error, replace func(error, string)) {
	if desc, ok := describe(err); ok {
		replace(err, desc)
		return
	}
	switch wrapped := err.(type) { //nolint:errorlint // walks the tree itself
	case interface{ Unwrap() error }:
		if inner := wrapped.Unwrap(); inner != nil {
			walk(inner, replace)
		}
	case interface{ Unwrap() []error }:
		for _, inner := range wrapped.Unwrap() {
			walk(inner, replace)
		}
	}
}

// describe is the replacement text of one node of the tree, if it quotes.
func describe(err error) (string, bool) {
	switch e := err.(type) { //nolint:errorlint // one node at a time
	case logSafer:
		return e.LogSafe(), true
	case sqlStater:
		return "database error (SQLSTATE " + e.SQLState() + ")", true
	case *json.SyntaxError:
		return fmt.Sprintf("invalid JSON at offset %d", e.Offset), true
	case *json.UnmarshalTypeError:
		return fmt.Sprintf("wrong JSON type for field %q at offset %d", e.Field, e.Offset), true
	case *time.ParseError:
		return "invalid timestamp", true
	case *strconv.NumError:
		return "invalid number: " + e.Err.Error(), true
	case *url.Error:
		return fmt.Sprintf("%s %q: %s", e.Op, bareURL(e.URL), Log(e.Err)), true
	}
	return "", false
}

// bareURL is raw without its query, fragment and userinfo.
func bareURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "redacted"
	}
	u.RawQuery, u.Fragment, u.User = "", "", nil
	return u.String()
}
