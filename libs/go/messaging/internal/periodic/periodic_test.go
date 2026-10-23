package periodic

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRunWaitsForTheInitialDelayThenRepeats(t *testing.T) {
	var runs atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go Run(ctx, "t", 300*time.Millisecond, 20*time.Millisecond,
		func(context.Context) error { runs.Add(1); return nil }, slog.Default())

	time.Sleep(150 * time.Millisecond)
	require.Zero(t, runs.Load())
	require.Eventually(t, func() bool { return runs.Load() >= 3 }, 5*time.Second, 10*time.Millisecond)
}

func TestRunKeepsGoingAfterErrors(t *testing.T) {
	var runs atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go Run(ctx, "t", 10*time.Millisecond, 10*time.Millisecond,
		func(context.Context) error { runs.Add(1); return errors.New("boom") }, slog.Default())

	require.Eventually(t, func() bool { return runs.Load() >= 3 }, 5*time.Second, 10*time.Millisecond)
}

func TestRunReturnsWhenTheContextIsDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		Run(ctx, "t", time.Hour, time.Hour, func(context.Context) error { return nil }, slog.Default())
		close(done)
	}()

	cancel()
	require.Eventually(t, func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}, 5*time.Second, 10*time.Millisecond)
}
