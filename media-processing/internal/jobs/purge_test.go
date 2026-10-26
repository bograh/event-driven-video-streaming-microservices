package jobs

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestThePurgerDeletesOldTombstonesInBatches(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool := openPool(t)
	var old []uuid.UUID
	for i := 0; i < 5; i++ {
		id := uuid.New()
		old = append(old, id)
		require.NoError(t, AddTombstone(ctx, pool, id))
	}
	_, err := pool.Exec(ctx, "update tombstones set deleted_at = now() - interval '40 days'")
	require.NoError(t, err)
	fresh := uuid.New()
	require.NoError(t, AddTombstone(ctx, pool, fresh))

	go RunTombstonePurger(ctx, pool, PurgeConfig{Interval: time.Hour, InitialDelay: 10 * time.Millisecond,
		Retention: 35 * 24 * time.Hour, BatchSize: 2}, slog.Default())

	require.Eventually(t, func() bool {
		var n int
		_ = pool.QueryRow(ctx, "select count(*) from tombstones").Scan(&n)
		return n == 1
	}, 10*time.Second, 50*time.Millisecond)
	kept, err := IsTombstoned(ctx, pool, fresh)
	require.NoError(t, err)
	require.True(t, kept)
}

func TestDefaultPurgeConfigIsADR0096(t *testing.T) {
	c := DefaultPurgeConfig()
	require.Equal(t, 24*time.Hour, c.Interval)
	require.Equal(t, time.Minute, c.InitialDelay)
	require.Equal(t, 35*24*time.Hour, c.Retention)
}
