package kafka_test

import (
	"context"
	"strings"
	"testing"

	inboundkafka "github.com/claudioed/network-fulfillment/internal/adapters/inbound/kafka"
)

// The handler error reaches the log, the span and the x-dlq-error header.
func TestDecodeErrorsNeverQuoteThePayload(t *testing.T) {
	const secret = "do-not-repeat"
	c := &inboundkafka.ReceiptConsumer{}
	for name, raw := range map[string]string{
		"data": `{"specversion":"1.0","id":"1","source":"s","type":"` + inboundkafka.TypeReceiptClosed +
			`","datacontenttype":"application/json","data":{"closed_at":"` + secret + `"}}`,
		"data type": `{"specversion":"1.0","id":"1","source":"s","type":"` + inboundkafka.TypeReceiptClosed +
			`","datacontenttype":"application/json","data":"` + secret + `"}`,
		"envelope":    `{"specversion":"1.0","id":"1","source":"s","type":"t","time":"` + secret + `"}`,
		"specversion": `{"specversion":"` + secret + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			err := c.Handle(context.Background(), "k", []byte(raw))
			if err == nil || strings.Contains(err.Error(), secret) {
				t.Fatalf("Handle() = %v", err)
			}
		})
	}
}
