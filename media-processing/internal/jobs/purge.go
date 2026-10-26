package jobs

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PurgeConfig controls the tombstone purge (ADR-0096).
type PurgeConfig struct {
	Interval     time.Duration
	InitialDelay time.Duration
	Retention    time.Duration
	BatchSize    int
}

// DefaultPurgeConfig: daily, first after 1 minute (ADR-0088), 35-day retention (ADR-0096).
func DefaultPurgeConfig() PurgeConfig {
	return PurgeConfig{Interval: 24 * time.Hour, InitialDelay: time.Minute, Retention: 35 * 24 * time.Hour, BatchSize: 1000}
}

// RunTombstonePurger deletes old tombstones in batches until ctx is done.
func RunTombstonePurger(ctx context.Context, pool *pgxpool.Pool, cfg PurgeConfig, log *slog.Logger) {
	timer := time.NewTimer(cfg.InitialDelay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		cutoff := time.Now().Add(-cfg.Retention)
		for {
			n, err := PurgeTombstones(ctx, pool, cutoff, cfg.BatchSize)
			if err != nil {
				if ctx.Err() == nil {
					log.Warn("tombstone purge failed; will retry next interval", "err", err)
				}
				break
			}
			if n < int64(cfg.BatchSize) {
				break
			}
		}
		timer.Reset(cfg.Interval)
	}
}
