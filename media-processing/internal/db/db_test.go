package db

import (
	"context"
	"sync"
	"testing"

	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) { testenv.Main(m) }

func tablesIn(t *testing.T, url, schema string) []string {
	t.Helper()
	conn, err := pgx.Connect(context.Background(), url)
	require.NoError(t, err)
	defer conn.Close(context.Background())
	rows, err := conn.Query(context.Background(),
		"select table_name from information_schema.tables where table_schema = $1 order by table_name", schema)
	require.NoError(t, err)
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return names
}

func TestEachDeployableGetsItsOwnSchemaWithAllTables(t *testing.T) {
	ctx := context.Background()
	url := testenv.DatabaseURL(t)

	transcoder, err := Open(ctx, url, "transcoder")
	require.NoError(t, err)
	defer transcoder.Close()
	thumbnailer, err := Open(ctx, url, "thumbnailer")
	require.NoError(t, err)
	defer thumbnailer.Close()

	want := []string{"goose_db_version", "goose_db_version_messaging", "jobs", "outbox_events", "processed_events", "tombstones"}
	require.Equal(t, want, tablesIn(t, url, "transcoder"))
	require.Equal(t, want, tablesIn(t, url, "thumbnailer"))
	require.Empty(t, tablesIn(t, url, "public"))
}

func TestPoolsUseTheirSchema(t *testing.T) {
	ctx := context.Background()
	url := testenv.DatabaseURL(t)
	a, err := Open(ctx, url, "transcoder")
	require.NoError(t, err)
	defer a.Close()
	b, err := Open(ctx, url, "thumbnailer")
	require.NoError(t, err)
	defer b.Close()

	_, err = a.Exec(ctx, "insert into tombstones (video_id) values (gen_random_uuid())")
	require.NoError(t, err)

	var n int
	require.NoError(t, b.QueryRow(ctx, "select count(*) from tombstones").Scan(&n))
	require.Zero(t, n)
}

func TestOpeningAgainIsANoOp(t *testing.T) {
	ctx := context.Background()
	url := testenv.DatabaseURL(t)
	first, err := Open(ctx, url, "transcoder")
	require.NoError(t, err)
	first.Close()

	again, err := Open(ctx, url, "transcoder")
	require.NoError(t, err)
	again.Close()
}

func TestRejectsUnsafeSchemaNames(t *testing.T) {
	_, err := Open(context.Background(), "postgres://unused", "x; drop table jobs")
	require.Error(t, err)
}

func TestConcurrentFirstOpensAllSucceed(t *testing.T) {
	ctx := context.Background()
	url := testenv.DatabaseURL(t)
	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := range errs {
		wg.Go(func() {
			pool, err := Open(ctx, url, "transcoder")
			if err == nil {
				pool.Close()
			}
			errs[i] = err
		})
	}
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
}
