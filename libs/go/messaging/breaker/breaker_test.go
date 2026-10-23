package breaker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/failsafe-go/failsafe-go/circuitbreaker"
	"github.com/stretchr/testify/require"
)

var (
	ctx  = context.Background()
	fail = func(context.Context) error { return errors.New("down") }
	ok   = func(context.Context) error { return nil }
)

func TestCancelledCallsDoNotOpenTheBreaker(t *testing.T) {
	cfg := DefaultConfig()
	cfg.FailureThreshold, cfg.FailureCapacity = 1, 1
	b := New("dependency", cfg, nil)
	cctx, cancel := context.WithCancel(ctx)
	cancel()

	for range 3 {
		err := b.Run(cctx, func(c context.Context) error { return c.Err() })
		require.ErrorIs(t, err, context.Canceled)
	}
	require.Equal(t, circuitbreaker.ClosedState, b.State())
}

func TestOpensAfterTenFailuresAndClosesAfterTrialSuccesses(t *testing.T) {
	cfg := DefaultConfig()
	cfg.OpenDelay = 200 * time.Millisecond
	b := New("dependency", cfg, nil)
	var mu sync.Mutex
	var states []circuitbreaker.State
	b.OnStateChange(func(s circuitbreaker.State) { mu.Lock(); states = append(states, s); mu.Unlock() })

	for range 9 {
		require.Error(t, b.Run(ctx, fail))
	}
	require.Equal(t, circuitbreaker.ClosedState, b.State(), "fewer than 10 failures keep it closed")
	require.Error(t, b.Run(ctx, fail))
	require.Equal(t, circuitbreaker.OpenState, b.State())

	called := false
	require.ErrorIs(t, b.Run(ctx, func(context.Context) error { called = true; return nil }), ErrOpen)
	require.False(t, called, "an open breaker does not call the dependency")

	time.Sleep(250 * time.Millisecond)
	for range 3 {
		require.NoError(t, b.Run(ctx, ok))
	}
	require.Equal(t, circuitbreaker.ClosedState, b.State())
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(states) == 3
	}, time.Second, 10*time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []circuitbreaker.State{circuitbreaker.OpenState, circuitbreaker.HalfOpenState, circuitbreaker.ClosedState}, states)
}

func TestSlowSuccessesCountAsFailuresButStillSucceed(t *testing.T) {
	cfg := DefaultConfig()
	cfg.FailureThreshold, cfg.FailureCapacity = 2, 2
	cfg.SlowCall = 20 * time.Millisecond
	b := New("dependency", cfg, nil)
	slow := func(context.Context) error { time.Sleep(40 * time.Millisecond); return nil }

	require.NoError(t, b.Run(ctx, slow))
	require.NoError(t, b.Run(ctx, slow))

	require.Equal(t, circuitbreaker.OpenState, b.State())
}

func TestDefaults(t *testing.T) {
	require.Equal(t, Config{FailureThreshold: 10, FailureCapacity: 20, SlowCall: 5 * time.Second,
		OpenDelay: 30 * time.Second, HalfOpenSuccesses: 2, HalfOpenCalls: 3}, DefaultConfig())
	require.Equal(t, 30*time.Second, New("d", DefaultConfig(), nil).OpenDelay())
}
