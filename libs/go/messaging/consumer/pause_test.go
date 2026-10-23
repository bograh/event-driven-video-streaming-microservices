package consumer

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/topics"
	"github.com/failsafe-go/failsafe-go/circuitbreaker"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

// idle returns a consumer that is never run; its client never connects.
func idle(t *testing.T) *Consumer {
	cfg := DefaultConfig("g1", "orders.v1")
	cfg.ClientOptions = []kgo.Opt{kgo.SeedBrokers("localhost:1")}
	c, err := New(cfg, func(context.Context, *kgo.Record) error { return nil }, nil)
	require.NoError(t, err)
	t.Cleanup(c.client.Close)
	return c
}

func paused(c *Consumer) []string {
	p := c.client.PauseFetchTopics() // no arguments: just report what is paused
	slices.Sort(p)
	return p
}

// apply feeds a state straight to applyBreakerState, holding pauseMu as the real callers do.
func (c *Consumer) apply(b *breaker.Breaker, s circuitbreaker.State) {
	c.pauseMu.Lock()
	defer c.pauseMu.Unlock()
	c.applyBreakerState(b, s)
}

func TestFetchingPausesWhileAnyBreakerIsOpen(t *testing.T) {
	c := idle(t)
	a := breaker.New("a", breaker.DefaultConfig(), nil)
	b := breaker.New("b", breaker.DefaultConfig(), nil)

	c.apply(a, circuitbreaker.OpenState)
	require.Equal(t, []string{"orders.v1", "orders.v1.g1.redrive"}, paused(c))

	c.apply(b, circuitbreaker.OpenState)
	c.apply(a, circuitbreaker.ClosedState)
	require.NotEmpty(t, paused(c), "b is still open")

	c.apply(b, circuitbreaker.HalfOpenState)
	require.Empty(t, paused(c))
}

func TestFetchingResumesWhenTheOpenDelayElapses(t *testing.T) {
	c := idle(t)
	cfg := breaker.DefaultConfig()
	cfg.OpenDelay = 100 * time.Millisecond
	b := breaker.New("a", cfg, nil)

	c.apply(b, circuitbreaker.OpenState)
	require.NotEmpty(t, paused(c))

	require.Eventually(t, func() bool { return len(paused(c)) == 0 }, 5*time.Second, 10*time.Millisecond)
}

func TestPauseWhileOpenFollowsTheBreaker(t *testing.T) {
	cfg := breaker.DefaultConfig()
	cfg.FailureThreshold, cfg.FailureCapacity = 1, 1
	fail := func(context.Context) error { return errors.New("down") }

	alreadyOpen := breaker.New("a", cfg, nil)
	require.Error(t, alreadyOpen.Run(context.Background(), fail))
	c := idle(t)
	c.PauseWhileOpen(alreadyOpen)
	require.NotEmpty(t, paused(c), "a breaker that is already open pauses at once")

	later := breaker.New("b", cfg, nil)
	d := idle(t)
	d.PauseWhileOpen(later)
	require.Empty(t, paused(d))
	require.Error(t, later.Run(context.Background(), fail))
	require.Eventually(t, func() bool { return len(paused(d)) > 0 }, 5*time.Second, 10*time.Millisecond)
}

func TestALateClosedNotificationDoesNotResumeAnOpenBreaker(t *testing.T) {
	c := idle(t)
	b := breaker.New("a", breaker.Config{FailureThreshold: 1, FailureCapacity: 1, SlowCall: time.Second,
		OpenDelay: 30 * time.Second, HalfOpenSuccesses: 1, HalfOpenCalls: 1}, nil)
	require.Error(t, b.Run(context.Background(), func(context.Context) error { return errors.New("down") }))
	require.Equal(t, circuitbreaker.OpenState, b.State())
	c.breakerChanged(b)
	require.NotEmpty(t, paused(c))

	// A stale Closed cue arrives while the breaker is really open.
	c.breakerChanged(b)
	require.NotEmpty(t, paused(c), "the breaker's current state decides, not the notification")
}

func TestAConsumerWaitsOutAnOutageWithoutDeadLettering(t *testing.T) {
	topic, group := setup(t)
	b := breaker.New("dependency", breaker.Config{FailureThreshold: 2, FailureCapacity: 2,
		SlowCall: 5 * time.Second, OpenDelay: 2 * time.Second, HalfOpenSuccesses: 1, HalfOpenCalls: 1}, nil)
	var down atomic.Bool
	down.Store(true)
	var done collector
	cfg := DefaultConfig(group, topic)
	cfg.Retry = fastRetry()
	cfg.Retry.MaxAttempts = 5
	c, _ := run(t, cfg, func(ctx context.Context, r *kgo.Record) error {
		return b.Run(ctx, func(context.Context) error {
			if down.Load() {
				return errors.New("dependency down")
			}
			done.add(string(r.Value))
			return nil
		})
	})
	c.PauseWhileOpen(b)

	produce(t, topic, "k", "1", "k", "2", "k", "3", "k", "4", "k", "5")
	require.Eventually(t, func() bool { return slices.Contains(paused(c), topic) }, 60*time.Second, 20*time.Millisecond)

	down.Store(false)

	require.Eventually(t, func() bool { return len(done.snapshot()) == 5 }, 60*time.Second, 50*time.Millisecond)
	require.Equal(t, []string{"1", "2", "3", "4", "5"}, done.snapshot())
	require.Empty(t, testkit.ReadAll(t, topics.DLT(topic, group), 1, 3*time.Second))
	require.Eventually(t, func() bool { return len(paused(c)) == 0 }, 10*time.Second, 20*time.Millisecond)
}
