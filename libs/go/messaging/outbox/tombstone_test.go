package outbox

import (
	"context"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestATombstoneIsPublishedWithANilValueAndNoEventType(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "state")
	o, err := New(pool, producerClient(t), "video", quietConfig(), nil)
	require.NoError(t, err)
	runInBackground(t, o)

	var eventID uuid.UUID
	require.NoError(t, o.InTx(ctx, func(ctx context.Context, tx *Tx) error {
		var err error
		eventID, err = tx.AppendTombstone(ctx, topic, "video-1")
		return err
	}))

	recs := testkit.ReadAll(t, topic, 1, 30*time.Second)
	require.Len(t, recs, 1)
	r := recs[0]
	require.Equal(t, "video-1", string(r.Key))
	require.Nil(t, r.Value)
	id, _ := event.Header(r, event.HeaderEventID)
	require.Equal(t, eventID.String(), id)
	_, hasType := event.Header(r, event.HeaderEventType)
	require.False(t, hasType)
	m, err := event.ParseMetadata(r)
	require.NoError(t, err)
	require.Empty(t, m.EventType)
}

func TestAnEmptyMessageIsPublishedWithANonNilValue(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "empty")
	o, err := New(pool, producerClient(t), "video", quietConfig(), nil)
	require.NoError(t, err)
	runInBackground(t, o)

	require.NoError(t, o.InTx(ctx, func(ctx context.Context, tx *Tx) error {
		_, err := tx.Append(ctx, topic, "video-1", &wrapperspb.StringValue{})
		return err
	}))

	recs := testkit.ReadAll(t, topic, 1, 30*time.Second)
	require.Len(t, recs, 1)
	require.NotNil(t, recs[0].Value)
	require.Empty(t, recs[0].Value)
	require.False(t, event.IsTombstone(recs[0]))
	eventType, _ := event.Header(recs[0], event.HeaderEventType)
	require.Equal(t, "google.protobuf.StringValue", eventType)
}

func TestTheShapeConstraintRejectsAPayloadWithoutAnEventTypeAndTheReverse(t *testing.T) {
	pool := newDB(t)
	for name, mutate := range map[string]func(*Row){
		"payload without event type": func(r *Row) { r.EventType = "" },
		"event type without payload": func(r *Row) { r.Payload = nil },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRow("any.topic", "k")
			mutate(&r)
			_, err := insert(ctx, pool, r)
			var pgErr *pgconn.PgError
			require.ErrorAs(t, err, &pgErr)
			require.Equal(t, "23514", pgErr.Code)
		})
	}
}
