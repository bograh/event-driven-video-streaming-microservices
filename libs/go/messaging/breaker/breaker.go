// Package breaker wraps a failsafe-go circuit breaker with the project defaults (ADR-0038, ADR-0086).
// Consumers pause their partitions while a breaker is open (consumer.PauseWhileOpen, ADR-0036).
package breaker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/failsafe-go/failsafe-go"
	"github.com/failsafe-go/failsafe-go/circuitbreaker"
)

// ErrOpen is returned by Run, without calling the function, while the breaker is open.
var ErrOpen = circuitbreaker.ErrOpen

// Config holds the breaker thresholds.
type Config struct {
	FailureThreshold  uint          // failures that open the breaker…
	FailureCapacity   uint          // …within this many most recent calls
	SlowCall          time.Duration // successes slower than this count as failures
	OpenDelay         time.Duration // time open before a trial call is allowed
	HalfOpenSuccesses uint          // trial successes that close the breaker…
	HalfOpenCalls     uint          // …within this many trial calls
}

// DefaultConfig returns the failsafe-go equivalent of the ADR-0086 defaults.
func DefaultConfig() Config {
	return Config{FailureThreshold: 10, FailureCapacity: 20, SlowCall: 5 * time.Second,
		OpenDelay: 30 * time.Second, HalfOpenSuccesses: 2, HalfOpenCalls: 3}
}

// errSlowCall reports a slow success to the breaker as a failure.
var errSlowCall = errors.New("slow call")

// errCancelled marks a call that failed because its ctx was cancelled; the breaker does not count it.
var errCancelled = errors.New("call cancelled")

// Breaker guards calls to one dependency.
type Breaker struct {
	name string
	cfg  Config
	cb   circuitbreaker.CircuitBreaker[any]

	mu        sync.Mutex
	listeners []func(circuitbreaker.State)
}

func New(name string, cfg Config, log *slog.Logger) *Breaker {
	if log == nil {
		log = slog.Default()
	}
	b := &Breaker{name: name, cfg: cfg}
	b.cb = circuitbreaker.NewBuilder[any]().
		WithFailureThresholdRatio(cfg.FailureThreshold, cfg.FailureCapacity).
		WithSuccessThresholdRatio(cfg.HalfOpenSuccesses, cfg.HalfOpenCalls).
		WithDelay(cfg.OpenDelay).
		HandleIf(func(_ any, err error) bool { return err != nil && !errors.Is(err, errCancelled) }).
		OnStateChanged(func(e circuitbreaker.StateChangedEvent) {
			log.Info("circuit breaker state changed", "breaker", name, "from", e.OldState, "to", e.NewState)
			b.notify(e.NewState)
		}).
		Build()
	return b
}

// Run calls fn through the breaker. While the breaker is open it returns ErrOpen without calling fn.
func (b *Breaker) Run(ctx context.Context, fn func(context.Context) error) error {
	err := failsafe.With(b.cb).WithContext(ctx).Run(func() error {
		start := time.Now()
		err := fn(ctx)
		if err == nil && time.Since(start) > b.cfg.SlowCall {
			return errSlowCall
		}
		if err != nil && ctx.Err() != nil {
			return errCancelled // a rebalance or shutdown is not the dependency's fault
		}
		return err
	})
	if errors.Is(err, errSlowCall) {
		return nil
	}
	if errors.Is(err, errCancelled) {
		return ctx.Err()
	}
	return err
}

func (b *Breaker) State() circuitbreaker.State { return b.cb.State() }

func (b *Breaker) OpenDelay() time.Duration { return b.cfg.OpenDelay }

// OnStateChange registers fn to be called with the new state after every transition.
func (b *Breaker) OnStateChange(fn func(circuitbreaker.State)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.listeners = append(b.listeners, fn)
}

func (b *Breaker) notify(s circuitbreaker.State) {
	b.mu.Lock()
	listeners := append([]func(circuitbreaker.State){}, b.listeners...)
	b.mu.Unlock()
	for _, fn := range listeners {
		fn(s)
	}
}
