package inbox

import (
	"context"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/schema"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) { testkit.Main(m) }

var ctx = context.Background()

func newDB(t *testing.T) *pgxpool.Pool {
	pool := testkit.NewDatabase(t)
	require.NoError(t, schema.Migrate(ctx, pool))
	return pool
}

func first(t *testing.T, pool *pgxpool.Pool, group string, id uuid.UUID) bool {
	var ok bool
	require.NoError(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var err error
		ok, err = FirstDelivery(ctx, tx, group, id)
		return err
	}))
	return ok
}

func TestOnlyTheFirstDeliveryPerGroupRuns(t *testing.T) {
	pool := newDB(t)
	id := uuid.New()

	require.True(t, first(t, pool, "billing", id))
	require.False(t, first(t, pool, "billing", id))
	require.True(t, first(t, pool, "search", id), "groups are independent")
}

func TestARolledBackEffectCanRunAgain(t *testing.T) {
	pool := newDB(t)
	id := uuid.New()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	ok, err := FirstDelivery(ctx, tx, "billing", id)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, tx.Rollback(ctx))

	require.True(t, first(t, pool, "billing", id))
}

func TestPurgeDeletesOnlyOldEntries(t *testing.T) {
	pool := newDB(t)
	old, recent := uuid.New(), uuid.New()
	first(t, pool, "billing", old)
	first(t, pool, "billing", recent)
	_, err := pool.Exec(ctx, "update processed_events set processed_at = now() - interval '40 days' where event_id = $1", old)
	require.NoError(t, err)

	n, err := Purge(ctx, pool, time.Now().Add(-DefaultConfig().Retention))
	require.NoError(t, err)

	require.EqualValues(t, 1, n)
	require.True(t, first(t, pool, "billing", old), "a purged entry no longer deduplicates")
	require.False(t, first(t, pool, "billing", recent))
}
