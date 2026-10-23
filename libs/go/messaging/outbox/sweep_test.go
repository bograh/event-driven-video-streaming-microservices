package outbox

import (
	"slices"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestTheSweeperPublishesRowsTheDispatcherMissed(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "outbox")
	cfg := quietConfig()
	cfg.SweepInterval = 100 * time.Millisecond
	cfg.GracePeriod = 0
	o, err := New(pool, producerClient(t), "video", cfg, nil)
	require.NoError(t, err)
	id := insertRow(t, pool, newRow(topic, "video-1")) // written but never dispatched

	runInBackground(t, o)

	require.Eventually(t, func() bool { return sentAt(t, pool, id) != nil }, 30*time.Second, 50*time.Millisecond)
}

func TestPurgeDeletesOnlyOldSentRows(t *testing.T) {
	pool := newDB(t)
	o, err := New(pool, producerClient(t), "video", quietConfig(), nil)
	require.NoError(t, err)
	oldSent := insertRow(t, pool, newRow("t", "a"))
	newSent := insertRow(t, pool, newRow("t", "b"))
	oldUnsent := insertRow(t, pool, newRow("t", "c"))
	_, err = pool.Exec(ctx, `update outbox_events set sent_at = now() - interval '4 days' where id = $1`, oldSent)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `update outbox_events set sent_at = now() where id = $1`, newSent)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `update outbox_events set created_at = now() - interval '4 days' where id = $1`, oldUnsent)
	require.NoError(t, err)

	require.NoError(t, o.purge(ctx))

	rows, err := pool.Query(ctx, "select id from outbox_events")
	require.NoError(t, err)
	left, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	require.NoError(t, err)
	slices.Sort(left)
	require.Equal(t, []int64{newSent, oldUnsent}, left)
}
