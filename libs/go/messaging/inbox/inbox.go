// Package inbox deduplicates database side effects per consumer group (ADR-0035, ADR-0085).
package inbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/periodic"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Config holds the purge settings. Retention must exceed DLT retention (30 days), so a replayed record
// is still recognised (ADR-0085, ADR-0086).
type Config struct {
	PurgeInterval     time.Duration
	PurgeInitialDelay time.Duration
	Retention         time.Duration
}

// DefaultConfig returns the ADR-0086 and ADR-0088 values.
func DefaultConfig() Config {
	return Config{PurgeInterval: 24 * time.Hour, PurgeInitialDelay: time.Minute, Retention: 35 * 24 * time.Hour}
}

// FirstDelivery records the event for group in tx and reports whether this is its first delivery.
// Run the effect only when it returns true, in the same transaction, so both commit or neither does.
func FirstDelivery(ctx context.Context, tx pgx.Tx, group string, eventID uuid.UUID) (bool, error) {
	tag, err := tx.Exec(ctx,
		`insert into processed_events (consumer_group, event_id) values ($1, $2) on conflict do nothing`,
		group, eventID)
	return tag.RowsAffected() == 1, err
}

const purgeBatch = 1000

// Purge deletes entries processed before the cutoff, in batches, and returns how many it deleted.
func Purge(ctx context.Context, pool *pgxpool.Pool, before time.Time) (int64, error) {
	var total int64
	for {
		tag, err := pool.Exec(ctx, `delete from processed_events where (consumer_group, event_id) in (
			select consumer_group, event_id from processed_events where processed_at < $1 limit $2)`,
			before, purgeBatch)
		if err != nil {
			return total, err
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < purgeBatch {
			return total, nil
		}
	}
}

// RunPurger purges entries older than the retention period on cfg's schedule, until ctx is done.
func RunPurger(ctx context.Context, pool *pgxpool.Pool, cfg Config, log *slog.Logger) {
	if log == nil {
		log = slog.Default()
	}
	periodic.Run(ctx, "inbox-purger", cfg.PurgeInitialDelay, cfg.PurgeInterval, func(ctx context.Context) error {
		_, err := Purge(ctx, pool, time.Now().Add(-cfg.Retention))
		return err
	}, log)
}
