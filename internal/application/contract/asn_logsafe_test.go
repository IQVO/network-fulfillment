package contract_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/claudioed/network-fulfillment/internal/application/contract"
	"github.com/claudioed/network-fulfillment/internal/application/errdesc"
)

func TestAsnRefusalDetailIsNotLogged(t *testing.T) {
	err := fmt.Errorf("register: %w", &contract.AsnRefusedError{Problem: "unknown-sku", Detail: "sku s3cret"})
	if got := errdesc.Log(err); strings.Contains(got, "s3cret") || !strings.Contains(got, "unknown-sku") {
		t.Fatalf("Log = %q", got)
	}
	if !strings.Contains(err.Error(), "s3cret") {
		t.Fatal("the error's own text must not change")
	}
}
