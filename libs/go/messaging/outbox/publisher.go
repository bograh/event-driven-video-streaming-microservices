package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Publisher sends outbox rows to Kafka with the event headers (ADR-0076).
type Publisher struct {
	client       *kgo.Client
	producerName string
	ackTimeout   time.Duration
	log          *slog.Logger
}

// NewPublisher publishes through client, which must be built with producer.Options. producerName is
// the value of the producer header.
func NewPublisher(client *kgo.Client, producerName string, ackTimeout time.Duration, log *slog.Logger) *Publisher {
	if log == nil {
		log = slog.Default()
	}
	return &Publisher{client: client, producerName: producerName, ackTimeout: ackTimeout, log: log}
}

// Publish sends the rows in order and returns the IDs Kafka acknowledged, which are always a prefix of
// rows. It stops at the first failure or when the ack timeout passes; the remaining rows stay unsent for
// a later sweep (ADR-0088).
func (p *Publisher) Publish(ctx context.Context, rows []Row) []int64 {
	if len(rows) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, p.ackTimeout)
	defer cancel() // fails records still buffered after an early stop
	results := make([]chan error, len(rows))
	for i, row := range rows {
		done := make(chan error, 1)
		results[i] = done
		p.client.Produce(ctx, p.record(row), func(_ *kgo.Record, err error) { done <- err })
	}
	acked := make([]int64, 0, len(rows))
	for i, done := range results {
		var err error
		select {
		case err = <-done:
		case <-ctx.Done():
			err = ctx.Err()
		}
		if err != nil {
			p.log.Warn("outbox batch stopped; the remaining rows stay unsent",
				"acknowledged", len(acked), "rows", len(rows), "error", err)
			return acked
		}
		acked = append(acked, rows[i].ID)
	}
	return acked
}

func (p *Publisher) record(r Row) *kgo.Record {
	headers := []kgo.RecordHeader{
		{Key: event.HeaderEventID, Value: []byte(r.EventID.String())},
		{Key: event.HeaderOccurredAt, Value: []byte(r.OccurredAt.UTC().Format(time.RFC3339Nano))},
		{Key: event.HeaderProducer, Value: []byte(p.producerName)},
	}
	if r.EventType != "" { // a tombstone has no event type
		headers = append(headers, kgo.RecordHeader{Key: event.HeaderEventType, Value: []byte(r.EventType)})
	}
	if r.Traceparent != "" {
		headers = append(headers, kgo.RecordHeader{Key: event.HeaderTraceparent, Value: []byte(r.Traceparent)})
	}
	if r.Tracestate != "" {
		headers = append(headers, kgo.RecordHeader{Key: event.HeaderTracestate, Value: []byte(r.Tracestate)})
	}
	return &kgo.Record{Topic: r.Topic, Key: []byte(r.Key), Value: r.Payload, Headers: headers}
}
