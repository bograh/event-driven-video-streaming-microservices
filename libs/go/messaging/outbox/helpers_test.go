package outbox

import (
	"context"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/producer"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/schema"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestMain(m *testing.M) { testkit.Main(m) }

var ctx = context.Background()

// newDB returns a fresh database with the library's tables.
func newDB(t *testing.T) *pgxpool.Pool {
	pool := testkit.NewDatabase(t)
	require.NoError(t, schema.Migrate(ctx, pool))
	return pool
}

func newRow(topic, key string) Row {
	return Row{EventID: uuid.New(), Topic: topic, Key: key, EventType: "test.Event",
		Payload: []byte("payload-" + key), OccurredAt: time.Now().UTC().Truncate(time.Microsecond)}
}

func insertRow(t *testing.T, pool *pgxpool.Pool, r Row) int64 {
	id, err := insert(ctx, pool, r)
	require.NoError(t, err)
	return id
}

func sentAt(t *testing.T, pool *pgxpool.Pool, id int64) *time.Time {
	var at *time.Time
	require.NoError(t, pool.QueryRow(ctx, "select sent_at from outbox_events where id = $1", id).Scan(&at))
	return at
}

func producerClient(t *testing.T) *kgo.Client {
	return testkit.Client(t, producer.Options(producer.DefaultConfig())...)
}
