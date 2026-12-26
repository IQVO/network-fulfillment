package retailnetwork

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/claudioed/network-fulfillment/internal/application/errdesc"
)

// Neither the network's problem detail nor its error messages reach a log line.
func TestNetworkAnswersAreNotQuotedInLogs(t *testing.T) {
	api := &APIError{Op: "submitInventory", Status: 422, Type: "validation-failed", Detail: "sku s3cret is unknown"}
	refused := fmt.Errorf("%w: %w", ErrWriteRefused, api)
	for _, got := range []string{
		errdesc.Log(refused),
		errdesc.Log(errors.Join(errors.New("other"), refused)),
		loggableErrors(refused.Error()),
		loggableErrors("unknown-sku: sku s3cret; not-listed: s3cret again"),
		loggableErrors("s3cret"),
	} {
		if strings.Contains(got, "s3cret") {
			t.Errorf("logged %q", got)
		}
	}
	if got := loggableErrors("unknown-sku: x; not-listed: y"); got != "unknown-sku; not-listed" {
		t.Errorf("codes = %q", got)
	}
	if !strings.Contains(refused.Error(), "s3cret") {
		t.Error("the error's own text must not change")
	}
}
