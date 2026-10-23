package outbox

import (
	"context"
	"log/slog"
	"sync"
)

// Dispatcher relays rows right after their transaction commits, on a bounded pool of goroutines.
// When its queue is full the rows are left for the sweeper (ADR-0082, ADR-0086).
type Dispatcher struct {
	relay   *Relay
	workers int
	queue   chan []int64
	log     *slog.Logger
}

func NewDispatcher(relay *Relay, workers, capacity int, log *slog.Logger) *Dispatcher {
	if log == nil {
		log = slog.Default()
	}
	return &Dispatcher{relay: relay, workers: workers, queue: make(chan []int64, capacity), log: log}
}

// Submit queues the IDs without blocking and reports whether they were accepted.
func (d *Dispatcher) Submit(ids []int64) bool {
	select {
	case d.queue <- ids:
		return true
	default:
		d.log.Debug("outbox dispatch queue full; rows left for the sweeper", "rows", len(ids))
		return false
	}
}

// Run relays queued rows until ctx is done. Rows still queued then are left for the sweeper.
func (d *Dispatcher) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for range d.workers {
		wg.Go(func() {
			for {
				select {
				case <-ctx.Done():
					return
				case ids := <-d.queue:
					if _, err := d.relay.Relay(ctx, ids); err != nil && ctx.Err() == nil {
						d.log.Warn("outbox dispatch failed; rows left for the sweeper", "rows", len(ids), "error", err)
					}
				}
			}
		})
	}
	wg.Wait()
}
