package errdesc_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/network-fulfillment/internal/application/errdesc"
)

type pgLikeError struct{}

func (pgLikeError) Error() string    { return "ERROR: duplicate key (s3cret)" }
func (pgLikeError) SQLState() string { return "23505" }

func TestLogDropsQuotedValuesAndKeepsTheLineWhole(t *testing.T) {
	_, timeErr := time.Parse(time.RFC3339, "s3cret")
	_, numErr := strconv.Atoi("s3cret")
	var n struct {
		N int `json:"n"`
	}
	typeErr := json.Unmarshal([]byte(`{"n":1.5}`), &n)
	urlErr := &url.Error{Op: "Get", URL: "http://u:s3cret@up/x?email=s3cret", Err: errors.New("refused")}
	for _, cause := range []error{pgLikeError{}, timeErr, numErr, typeErr, urlErr} {
		got := errdesc.Log(fmt.Errorf("load:\r\n %w", cause))
		if strings.Contains(got, "s3cret") || strings.Contains(got, "1.5") || strings.ContainsAny(got, "\r\n") || !strings.HasPrefix(got, "load:") {
			t.Errorf("Log(%T) = %q", cause, got)
		}
	}
	if errdesc.Log(nil) != "" {
		t.Error("Log(nil) must be empty")
	}
}
