package outbox

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Relay locks unsent rows, publishes them and marks the acknowledged ones sent, in one short transaction.
type Relay struct {
	pool      *pgxpool.Pool
	publisher *Publisher
	now       func() time.Time
}

func NewRelay(pool *pgxpool.Pool, publisher *Publisher) *Relay {
	return &Relay{pool: pool, publisher: publisher, now: time.Now}
}

// Relay publishes the given rows unless they are already sent or locked by another relay, and returns
// how many were sent.
func (r *Relay) Relay(ctx context.Context, ids []int64) (int, error) {
	return r.publishLocked(ctx, func(tx pgx.Tx) ([]Row, error) { return lockUnsentByIDs(ctx, tx, ids) })
}

// Sweep publishes up to batchSize unsent rows created more than grace ago (ADR-0081).
func (r *Relay) Sweep(ctx context.Context, grace time.Duration, batchSize int) (int, error) {
	return r.publishLocked(ctx, func(tx pgx.Tx) ([]Row, error) {
		return lockSweepBatch(ctx, tx, r.now().Add(-grace), batchSize)
	})
}

func (r *Relay) publishLocked(ctx context.Context, lock func(pgx.Tx) ([]Row, error)) (int, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) // no-op after commit
	rows, err := lock(tx)
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, tx.Commit(ctx)
	}
	acked := r.publisher.Publish(ctx, rows)
	if err := markSent(ctx, tx, acked, r.now()); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(acked), nil
}
