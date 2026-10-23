package testkit

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestMain(m *testing.M) { Main(m) }

func TestDatabaseAndBrokerWork(t *testing.T) {
	ctx := context.Background()
	pool := NewDatabase(t)
	var one int
	require.NoError(t, pool.QueryRow(ctx, "select 1").Scan(&one))

	topic := Topic(t, "smoke")
	require.NoError(t, Client(t).ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("v")}).FirstErr())
	require.Len(t, ReadAll(t, topic, 1, 30*time.Second), 1)
}
