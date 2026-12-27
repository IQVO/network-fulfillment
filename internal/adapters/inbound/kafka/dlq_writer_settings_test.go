package kafka

import "testing"

func TestDLQWriterDoesNotWaitForABatchToFill(t *testing.T) {
	w := newDLQWriter([]string{"localhost:9092"}, "t.dlq")
	t.Cleanup(func() { _ = w.Close() })
	if w.BatchSize != 1 {
		t.Fatalf("BatchSize = %d, want 1: a one-message write must not wait for the batch to fill", w.BatchSize)
	}
}
