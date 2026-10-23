package schema

import (
	"context"
	"testing"
	"testing/fstest"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func tables(t *testing.T, pool *pgxpool.Pool) []string {
	rows, err := pool.Query(context.Background(),
		"select table_name from information_schema.tables where table_schema = 'public'")
	require.NoError(t, err)
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return names
}

func TestMigrateCreatesTheLibraryTablesWithItsOwnHistory(t *testing.T) {
	pool := testkit.NewDatabase(t)
	require.NoError(t, Migrate(context.Background(), pool))

	got := tables(t, pool)
	require.Subset(t, got, []string{"outbox_events", "processed_events", HistoryTable})
	require.NotContains(t, got, "goose_db_version")
}

func TestMigrateAgainIsANoOp(t *testing.T) {
	ctx := context.Background()
	pool := testkit.NewDatabase(t)
	require.NoError(t, Migrate(ctx, pool))
	count := func() (n int) {
		require.NoError(t, pool.QueryRow(ctx, "select count(*) from "+HistoryTable).Scan(&n))
		return n
	}
	before := count()

	require.NoError(t, Migrate(ctx, pool))
	require.Equal(t, before, count())
}

func TestServiceMigrationsThenLibraryMigrations(t *testing.T) {
	ctx := context.Background()
	pool := testkit.NewDatabase(t)
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	service := fstest.MapFS{"00001_service.sql": {Data: []byte(
		"-- +goose Up\ncreate table service_things (id bigint primary key);\n-- +goose Down\ndrop table service_things;\n")}}
	p, err := goose.NewProvider(goose.DialectPostgres, db, service, goose.WithDisableGlobalRegistry(true))
	require.NoError(t, err)
	_, err = p.Up(ctx)
	require.NoError(t, err)

	require.NoError(t, Migrate(ctx, pool))

	require.Subset(t, tables(t, pool), []string{
		"service_things", "goose_db_version", "outbox_events", "processed_events", HistoryTable})
}
