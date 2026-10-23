// Package periodic runs a function on a fixed delay.
package periodic

import (
	"context"
	"log/slog"
	"time"
)

// Run calls fn after initialDelay and then interval after each run finishes, until ctx is done. Errors
// are logged and the next run happens as scheduled.
func Run(ctx context.Context, name string, initialDelay, interval time.Duration, fn func(context.Context) error, log *slog.Logger) {
	timer := time.NewTimer(initialDelay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if err := fn(ctx); err != nil && ctx.Err() == nil {
			log.Warn(name+" failed; will retry next interval", "error", err)
		}
		timer.Reset(interval)
	}
}
