package ffmpeg

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLimiterRunsAtMostNAtOnce(t *testing.T) {
	l := NewLimiter(1)
	var running, peak atomic.Int32
	done := make(chan struct{})
	for i := 0; i < 3; i++ {
		go func() {
			_ = l.Do(context.Background(), func() error {
				n := running.Add(1)
				for {
					p := peak.Load()
					if n <= p || peak.CompareAndSwap(p, n) {
						break
					}
				}
				time.Sleep(20 * time.Millisecond)
				running.Add(-1)
				return nil
			})
			done <- struct{}{}
		}()
	}
	for i := 0; i < 3; i++ {
		<-done
	}
	require.Equal(t, int32(1), peak.Load())
}

func TestLimiterGivesUpWhenTheContextEnds(t *testing.T) {
	l := NewLimiter(1)
	release := make(chan struct{})
	go func() { _ = l.Do(context.Background(), func() error { <-release; return nil }) }()
	time.Sleep(10 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	err := l.Do(ctx, func() error { t.Fatal("must not run"); return nil })

	require.ErrorIs(t, err, context.DeadlineExceeded)
	close(release)
}
