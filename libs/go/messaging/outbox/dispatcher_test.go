package outbox

import (
	"context"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/stretchr/testify/require"
)

func TestSubmittedRowsArePublished(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "outbox")
	id := insertRow(t, pool, newRow(topic, "video-1"))
	d := NewDispatcher(NewRelay(pool, NewPublisher(producerClient(t), "video", 10*time.Second, nil)), 2, 10, nil)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { d.Run(runCtx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })

	require.True(t, d.Submit([]int64{id}))

	require.Eventually(t, func() bool { return sentAt(t, pool, id) != nil }, 30*time.Second, 50*time.Millisecond)
}

func TestSubmitLeavesRowsForTheSweeperWhenTheQueueIsFull(t *testing.T) {
	d := NewDispatcher(nil, 1, 1, nil) // not running, so nothing drains the queue

	require.True(t, d.Submit([]int64{1}))
	require.False(t, d.Submit([]int64{2}))
}
