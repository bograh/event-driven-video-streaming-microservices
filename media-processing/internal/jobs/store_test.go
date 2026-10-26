package jobs

import (
	"context"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/db"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func openPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := db.Open(context.Background(), testenv.DatabaseURL(t), "transcoder")
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func TestUpsertCreatesARunningJobOnceAndKeepsTheFirstValues(t *testing.T) {
	ctx := context.Background()
	pool := openPool(t)
	id := uuid.New()

	job, err := UpsertJob(ctx, pool, id, 2, id.String()+"/source")
	require.NoError(t, err)
	require.Equal(t, Job{VideoID: id, VideoVersion: 2, SourceKey: id.String() + "/source", Status: Running}, job)

	again, err := UpsertJob(ctx, pool, id, 9, "other")
	require.NoError(t, err)
	require.Equal(t, job, again)
}

func TestAttemptsAreCountedAndJobsFinish(t *testing.T) {
	ctx := context.Background()
	pool := openPool(t)
	id := uuid.New()
	_, err := UpsertJob(ctx, pool, id, 2, "k")
	require.NoError(t, err)

	n, err := StartAttempt(ctx, pool, id)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	n, err = StartAttempt(ctx, pool, id)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.NoError(t, RecordError(ctx, pool, id, "ffmpeg exit 1"))
	require.NoError(t, FinishJob(ctx, pool, id, Failed, "gave up"))

	job, err := UpsertJob(ctx, pool, id, 2, "k")
	require.NoError(t, err)
	require.Equal(t, 2, job.Attempts)
	require.Equal(t, Failed, job.Status)
	require.Equal(t, "gave up", job.LastError)
}

func TestTombstonesAreIdempotentAndPurgedByAge(t *testing.T) {
	ctx := context.Background()
	pool := openPool(t)
	old, fresh := uuid.New(), uuid.New()

	require.NoError(t, AddTombstone(ctx, pool, old))
	require.NoError(t, AddTombstone(ctx, pool, old))
	require.NoError(t, AddTombstone(ctx, pool, fresh))
	_, err := pool.Exec(ctx, "update tombstones set deleted_at = now() - interval '36 days' where video_id = $1", old)
	require.NoError(t, err)

	n, err := PurgeTombstones(ctx, pool, time.Now().Add(-35*24*time.Hour), 100)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)

	gone, err := IsTombstoned(ctx, pool, old)
	require.NoError(t, err)
	require.False(t, gone)
	kept, err := IsTombstoned(ctx, pool, fresh)
	require.NoError(t, err)
	require.True(t, kept)
}
