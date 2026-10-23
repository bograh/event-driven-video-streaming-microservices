package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/periodic"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/tracing"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

// Config holds the outbox settings (ADR-0086, ADR-0088).
type Config struct {
	SweepInterval     time.Duration // how often the sweeper runs
	GracePeriod       time.Duration // how old an unsent row must be before the sweeper takes it
	BatchSize         int           // rows per sweep transaction
	PublisherWorkers  int           // dispatcher goroutines
	QueueCapacity     int           // dispatcher queue; when full, rows wait for the sweeper
	AckTimeout        time.Duration // longest wait for one batch's acknowledgements
	PurgeInterval     time.Duration
	PurgeInitialDelay time.Duration
	Retention         time.Duration // sent rows older than this are purged
}

// DefaultConfig returns the ADR-0086 and ADR-0088 values.
func DefaultConfig() Config {
	return Config{
		SweepInterval:     5 * time.Second,
		GracePeriod:       10 * time.Second,
		BatchSize:         100,
		PublisherWorkers:  4,
		QueueCapacity:     1000,
		AckTimeout:        35 * time.Second, // the producer's 30 s delivery timeout plus a margin
		PurgeInterval:     time.Hour,
		PurgeInitialDelay: time.Minute,
		Retention:         72 * time.Hour,
	}
}

// Outbox writes events in the caller's transaction and publishes them after commit (ADR-0034, ADR-0091).
type Outbox struct {
	pool       *pgxpool.Pool
	cfg        Config
	log        *slog.Logger
	relay      *Relay
	dispatcher *Dispatcher
	now        func() time.Time
}

// New builds the outbox. client must be built with producer.Options; producerName is the value of the
// producer header (the deployable's name). Call Run for the life of the service.
func New(pool *pgxpool.Pool, client *kgo.Client, producerName string, cfg Config, log *slog.Logger) (*Outbox, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if log == nil {
		log = slog.Default()
	}
	relay := NewRelay(pool, NewPublisher(client, producerName, cfg.AckTimeout, log))
	return &Outbox{
		pool:       pool,
		cfg:        cfg,
		log:        log,
		relay:      relay,
		dispatcher: NewDispatcher(relay, cfg.PublisherWorkers, cfg.QueueCapacity, log),
		now:        time.Now,
	}, nil
}

func (c Config) validate() error {
	for _, f := range []struct {
		name string
		bad  bool
		got  any
		want string
	}{
		{"BatchSize", c.BatchSize <= 0, c.BatchSize, "> 0"},
		{"PublisherWorkers", c.PublisherWorkers <= 0, c.PublisherWorkers, "> 0"},
		{"QueueCapacity", c.QueueCapacity < 0, c.QueueCapacity, ">= 0"},
		{"SweepInterval", c.SweepInterval <= 0, c.SweepInterval, "> 0"},
		{"PurgeInterval", c.PurgeInterval <= 0, c.PurgeInterval, "> 0"},
		{"AckTimeout", c.AckTimeout <= 0, c.AckTimeout, "> 0"},
	} {
		if f.bad {
			return fmt.Errorf("outbox: %s must be %s but was %v", f.name, f.want, f.got)
		}
	}
	return nil
}

// Tx is the caller's transaction. Change state with its pgx.Tx methods and record events with Append.
// fn must not Commit or Rollback the transaction itself, because InTx does.
type Tx struct {
	pgx.Tx
	o   *Outbox
	ids []int64
}

// Append writes an event to the outbox in this transaction and returns its event ID. key is the entity
// ID, which decides the partition (ADR-0033).
func (t *Tx) Append(ctx context.Context, topic, key string, msg proto.Message) (uuid.UUID, error) {
	payload, err := proto.Marshal(msg)
	if err != nil {
		return uuid.Nil, err
	}
	if payload == nil {
		payload = []byte{} // an empty message is not a tombstone: nil would store NULL and break the shape check
	}
	return t.appendRow(ctx, Row{
		EventID:    uuid.New(),
		Topic:      topic,
		Key:        key,
		EventType:  string(msg.ProtoReflect().Descriptor().FullName()),
		Payload:    payload,
		OccurredAt: t.o.now().UTC(),
	})
}

// AppendTombstone writes a tombstone for key to a compacted state topic (ADR-0065). It is published as
// a nil-value record with no event-type header. Call it in the transaction that deletes the entity.
func (t *Tx) AppendTombstone(ctx context.Context, topic, key string) (uuid.UUID, error) {
	return t.appendRow(ctx, Row{EventID: uuid.New(), Topic: topic, Key: key, OccurredAt: t.o.now().UTC()})
}

// appendRow captures the trace context, inserts row and records its ID for publishing after commit.
func (t *Tx) appendRow(ctx context.Context, row Row) (uuid.UUID, error) {
	row.Traceparent, row.Tracestate = tracing.Capture(ctx)
	id, err := insert(ctx, t.Tx, row)
	if err != nil {
		return uuid.Nil, err
	}
	t.ids = append(t.ids, id)
	return row.EventID, nil
}

// InTx runs fn in a new transaction and commits it if fn succeeds, otherwise rolls it back. After a
// successful commit, the events appended in it are handed to the dispatcher for immediate publishing.
// The caller can respond as soon as InTx returns (ADR-0082).
func (o *Outbox) InTx(ctx context.Context, fn func(ctx context.Context, tx *Tx) error) error {
	ptx, err := o.pool.Begin(ctx)
	if err != nil {
		return err
	}
	// No-op after a successful commit; covers errors and panics, and works even if ctx is cancelled.
	defer ptx.Rollback(context.WithoutCancel(ctx))
	tx := &Tx{Tx: ptx, o: o}
	if err := fn(ctx, tx); err != nil {
		return err
	}
	if err := ptx.Commit(ctx); err != nil {
		return err
	}
	if len(tx.ids) > 0 {
		o.dispatcher.Submit(tx.ids)
	}
	return nil
}

const purgeBatch = 1000

// Run publishes committed events, sweeps rows left unsent and purges old sent rows, until ctx is done.
func (o *Outbox) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Go(func() { o.dispatcher.Run(ctx) })
	wg.Go(func() { periodic.Run(ctx, "outbox-sweeper", o.cfg.SweepInterval, o.cfg.SweepInterval, o.sweep, o.log) })
	wg.Go(func() {
		periodic.Run(ctx, "outbox-purger", o.cfg.PurgeInitialDelay, o.cfg.PurgeInterval, o.purge, o.log)
	})
	wg.Wait()
}

// sweep drains: it keeps sweeping while full batches come back (ADR-0081).
func (o *Outbox) sweep(ctx context.Context) error {
	for {
		n, err := o.relay.Sweep(ctx, o.cfg.GracePeriod, o.cfg.BatchSize)
		if err != nil || n < o.cfg.BatchSize {
			return err
		}
	}
}

// purge deletes sent rows older than the retention period, in batches (ADR-0084).
func (o *Outbox) purge(ctx context.Context) error {
	for {
		n, err := purgeSentBefore(ctx, o.pool, o.now().Add(-o.cfg.Retention), purgeBatch)
		if err != nil || n < purgeBatch {
			return err
		}
	}
}
