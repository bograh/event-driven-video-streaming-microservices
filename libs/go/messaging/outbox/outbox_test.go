package outbox

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// quietConfig keeps the sweeper and purger out of the way, so anything published came from the dispatcher.
func quietConfig() Config {
	cfg := DefaultConfig()
	cfg.SweepInterval = time.Hour
	cfg.PurgeInitialDelay = time.Hour
	return cfg
}

func runInBackground(t *testing.T, o *Outbox) {
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { o.Run(runCtx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
}

func countRows(t *testing.T, pool *pgxpool.Pool) (n int) {
	require.NoError(t, pool.QueryRow(ctx, "select count(*) from outbox_events").Scan(&n))
	return n
}

func TestEventsArePublishedRightAfterCommit(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "outbox")
	o, err := New(pool, producerClient(t), "video", quietConfig(), nil)
	require.NoError(t, err)
	runInBackground(t, o)

	var eventID uuid.UUID
	err = o.InTx(ctx, func(ctx context.Context, tx *Tx) error {
		if _, err := tx.Exec(ctx, "create table videos (id text primary key)"); err != nil {
			return err
		}
		var err error
		eventID, err = tx.Append(ctx, topic, "video-1", wrapperspb.String("hello"))
		return err
	})
	require.NoError(t, err)

	recs := testkit.ReadAll(t, topic, 1, 30*time.Second)
	require.Len(t, recs, 1)
	id, _ := event.Header(recs[0], event.HeaderEventID)
	eventType, _ := event.Header(recs[0], event.HeaderEventType)
	require.Equal(t, eventID.String(), id)
	require.Equal(t, "google.protobuf.StringValue", eventType)
	require.Equal(t, "video-1", string(recs[0].Key))
	var got wrapperspb.StringValue
	require.NoError(t, proto.Unmarshal(recs[0].Value, &got))
	require.Equal(t, "hello", got.GetValue())
}

func TestAFailedTransactionLeavesNoEvent(t *testing.T) {
	pool := newDB(t)
	o, err := New(pool, producerClient(t), "video", quietConfig(), nil)
	require.NoError(t, err)
	boom := errors.New("boom")

	err = o.InTx(ctx, func(ctx context.Context, tx *Tx) error {
		if _, err := tx.Append(ctx, "any.topic", "video-1", wrapperspb.String("x")); err != nil {
			return err
		}
		return boom
	})

	require.ErrorIs(t, err, boom)
	require.Zero(t, countRows(t, pool))
}

func TestAPanicInTheTransactionRollsBack(t *testing.T) {
	pool := newDB(t)
	o, err := New(pool, producerClient(t), "video", quietConfig(), nil)
	require.NoError(t, err)

	require.Panics(t, func() {
		_ = o.InTx(ctx, func(ctx context.Context, tx *Tx) error {
			if _, err := tx.Append(ctx, "any.topic", "video-1", wrapperspb.String("x")); err != nil {
				return err
			}
			panic("boom")
		})
	})

	require.Zero(t, countRows(t, pool))
	require.Zero(t, pool.Stat().AcquiredConns())
}

func TestAppendStoresTheCurrentTraceContext(t *testing.T) {
	prev := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTextMapPropagator(prev) })
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	spanCtx := trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))
	pool := newDB(t)
	o, err := New(pool, producerClient(t), "video", quietConfig(), nil)
	require.NoError(t, err)

	require.NoError(t, o.InTx(spanCtx, func(ctx context.Context, tx *Tx) error {
		_, err := tx.Append(ctx, "any.topic", "video-1", wrapperspb.String("x"))
		return err
	}))

	var traceparent string
	require.NoError(t, pool.QueryRow(ctx, "select traceparent from outbox_events").Scan(&traceparent))
	require.Equal(t, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", traceparent)
}

func TestNewRejectsInvalidConfig(t *testing.T) {
	for name, mutate := range map[string]func(*Config){
		"BatchSize":        func(c *Config) { c.BatchSize = 0 },
		"PublisherWorkers": func(c *Config) { c.PublisherWorkers = 0 },
		"QueueCapacity":    func(c *Config) { c.QueueCapacity = -1 },
		"SweepInterval":    func(c *Config) { c.SweepInterval = 0 },
		"PurgeInterval":    func(c *Config) { c.PurgeInterval = 0 },
		"AckTimeout":       func(c *Config) { c.AckTimeout = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := DefaultConfig()
			mutate(&cfg)
			_, err := New(nil, nil, "video", cfg, nil)
			require.ErrorContains(t, err, "outbox: "+name+" must be")
		})
	}
}
