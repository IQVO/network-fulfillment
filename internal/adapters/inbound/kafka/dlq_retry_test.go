package kafka

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/protocol"
	"github.com/segmentio/kafka-go/protocol/metadata"
	"github.com/segmentio/kafka-go/protocol/produce"
)

// staleMetadataTransport answers the first `stale` metadata lookups as
// kafka-go's Transport does from a cache that does not list the topic yet.
type staleMetadataTransport struct {
	stale    int
	lookups  int
	produced int
}

func (s *staleMetadataTransport) RoundTrip(_ context.Context, _ net.Addr, req protocol.Message) (protocol.Message, error) {
	switch r := req.(type) {
	case *metadata.Request:
		s.lookups++
		topic := metadata.ResponseTopic{Name: r.TopicNames[0], Partitions: []metadata.ResponsePartition{{}}}
		if s.lookups <= s.stale {
			topic = metadata.ResponseTopic{Name: r.TopicNames[0], ErrorCode: int16(kafkago.UnknownTopicOrPartition)}
		}
		return &metadata.Response{Topics: []metadata.ResponseTopic{topic}}, nil
	case *produce.Request:
		s.produced++
		return &produce.Response{Topics: []produce.ResponseTopic{{
			Topic:      r.Topics[0].Topic,
			Partitions: []produce.ResponsePartition{{}},
		}}}, nil
	default:
		return nil, errors.New("unexpected request")
	}
}

func TestWriteDeadLetter_RidesOutStaleTopicMetadata(t *testing.T) {
	transport := &staleMetadataTransport{stale: 3}
	w := newDLQWriter([]string{"broker:9092"}, "events.dlq")
	w.Transport = transport
	w.BatchTimeout = time.Millisecond
	t.Cleanup(func() { _ = w.Close() })

	if err := writeDeadLetter(context.Background(), w, kafkago.Message{Value: []byte("poison")}); err != nil {
		t.Fatalf("writeDeadLetter = %v, want the write to succeed once metadata lists the topic", err)
	}
	if transport.produced != 1 {
		t.Fatalf("produce requests = %d, want 1", transport.produced)
	}
}

func TestWriteDeadLetter_CancelledContextStopsRetrying(t *testing.T) {
	w := newDLQWriter([]string{"broker:9092"}, "events.dlq")
	w.Transport = &staleMetadataTransport{stale: 1 << 30}
	t.Cleanup(func() { _ = w.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	err := writeDeadLetter(ctx, w, kafkago.Message{Value: []byte("poison")})
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, kafkago.UnknownTopicOrPartition) {
		t.Fatalf("writeDeadLetter = %v, want it to stop with the context", err)
	}
	if ctx.Err() == nil {
		t.Fatal("returned before the context ended: it did not retry")
	}
}
