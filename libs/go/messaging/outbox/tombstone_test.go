package outbox

import (
	"context"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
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
