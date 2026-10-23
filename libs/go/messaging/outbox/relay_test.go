package outbox

import (
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/producer"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestRelayPublishesWithHeadersAndMarksSent(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "outbox")
	row := newRow(topic, "video-1")
	row.Traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	id := insertRow(t, pool, row)
	relay := NewRelay(pool, NewPublisher(producerClient(t), "video", 10*time.Second, nil))

	n, err := relay.Relay(ctx, []int64{id})
	require.NoError(t, err)
	require.Equal(t, 1, n)

	recs := testkit.ReadAll(t, topic, 1, 30*time.Second)
	require.Len(t, recs, 1)
	r := recs[0]
	header := func(name string) string { v, _ := event.Header(r, name); return v }
	require.Equal(t, "video-1", string(r.Key))
	require.Equal(t, row.Payload, r.Value)
	require.Equal(t, row.EventID.String(), header(event.HeaderEventID))
	require.Equal(t, "test.Event", header(event.HeaderEventType))
	require.Equal(t, "video", header(event.HeaderProducer))
	require.Equal(t, row.Traceparent, header(event.HeaderTraceparent))
	_, hasState := event.Header(r, event.HeaderTracestate)
	require.False(t, hasState, "empty tracestate is not sent")
	at, err := time.Parse(time.RFC3339Nano, header(event.HeaderOccurredAt))
	require.NoError(t, err)
	require.True(t, at.Equal(row.OccurredAt))
	require.NotNil(t, sentAt(t, pool, id))

	n, err = relay.Relay(ctx, []int64{id})
	require.NoError(t, err)
	require.Zero(t, n, "a sent row is not published again")
}

func TestRelaySkipsRowsLockedByAnotherRelay(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "outbox")
	id := insertRow(t, pool, newRow(topic, "video-1"))
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "select id from outbox_events where id = $1 for update", id)
	require.NoError(t, err)

	n, err := NewRelay(pool, NewPublisher(producerClient(t), "video", 10*time.Second, nil)).Relay(ctx, []int64{id})
	require.NoError(t, err)
	require.Zero(t, n)
	require.Nil(t, sentAt(t, pool, id))
}

func TestSweepPublishesOnlyRowsOlderThanTheGracePeriod(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "outbox")
	old := insertRow(t, pool, newRow(topic, "video-1"))
	fresh := insertRow(t, pool, newRow(topic, "video-2"))
	_, err := pool.Exec(ctx, "update outbox_events set created_at = now() - interval '1 minute' where id = $1", old)
	require.NoError(t, err)

	n, err := NewRelay(pool, NewPublisher(producerClient(t), "video", 10*time.Second, nil)).Sweep(ctx, 10*time.Second, 100)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.NotNil(t, sentAt(t, pool, old))
	require.Nil(t, sentAt(t, pool, fresh))
}

// ADR-0088: the acknowledged IDs are the prefix before the first failure, even if later rows got through.
func TestPublishStopsAtTheFirstFailure(t *testing.T) {
	topic := testkit.Topic(t, "outbox")
	cl := testkit.Client(t, producer.Options(producer.Config{DeliveryTimeout: 5 * time.Second, RequestTimeout: 2 * time.Second})...)
	rows := []Row{newRow(topic, "a"), newRow("missing."+uuid.NewString()[:8], "b"), newRow(topic, "c")}
	for i := range rows {
		rows[i].ID = int64(i + 1)
	}

	start := time.Now()
	acked := NewPublisher(cl, "video", 15*time.Second, nil).Publish(ctx, rows)

	require.Equal(t, []int64{1}, acked)
	require.Less(t, time.Since(start), 15*time.Second)
}

// ADR-0088: only the acknowledged prefix is marked sent; rows after the first failure stay unsent.
func TestRelayMarksOnlyTheAcknowledgedPrefixAsSent(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "outbox")
	a := insertRow(t, pool, newRow(topic, "a"))
	b := insertRow(t, pool, newRow("missing."+uuid.NewString()[:8], "b"))
	c := insertRow(t, pool, newRow(topic, "c"))
	cl := testkit.Client(t, producer.Options(producer.Config{DeliveryTimeout: 5 * time.Second, RequestTimeout: 2 * time.Second})...)
	relay := NewRelay(pool, NewPublisher(cl, "video", 15*time.Second, nil))

	n, err := relay.Relay(ctx, []int64{a, b, c})
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.NotNil(t, sentAt(t, pool, a))
	require.Nil(t, sentAt(t, pool, b))
	require.Nil(t, sentAt(t, pool, c))
}

// With Kafka unreachable, a batch costs at most one ack timeout, not one per row.
func TestPublishIsBoundedWhenKafkaIsUnreachable(t *testing.T) {
	opts := append(producer.Options(producer.Config{DeliveryTimeout: 2 * time.Second, RequestTimeout: time.Second}),
		kgo.SeedBrokers("localhost:1"))
	cl, err := kgo.NewClient(opts...)
	require.NoError(t, err)
	defer cl.Close()
	rows := make([]Row, 4)
	for i := range rows {
		rows[i] = newRow("unreachable", "k")
		rows[i].ID = int64(i + 1)
	}

	start := time.Now()
	acked := NewPublisher(cl, "video", 3*time.Second, nil).Publish(ctx, rows)

	require.Empty(t, acked)
	require.Less(t, time.Since(start), 6*time.Second)
}
