package consumer

import (
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
	"github.com/failsafe-go/failsafe-go/circuitbreaker"
)

// PauseWhileOpen pauses fetching from all the consumer's topics while b is open (ADR-0036). Fetching
// resumes when b leaves the open state or its open delay elapses, so a trial call can reach the
// dependency; if the trial fails, b opens again and fetching pauses again. Records already fetched are
// retried meanwhile and are never dead-lettered because of the breaker. Wrap the handler's calls to the
// dependency in b.Run.
func (c *Consumer) PauseWhileOpen(b *breaker.Breaker) {
	b.OnStateChange(func(circuitbreaker.State) { c.breakerChanged(b) })
	c.breakerChanged(b)
}

// breakerChanged treats a state-change notification only as a cue: failsafe calls listeners after
// releasing its lock, so notifications can arrive out of order. The decision comes from b's current
// state, read under pauseMu.
func (c *Consumer) breakerChanged(b *breaker.Breaker) {
	c.pauseMu.Lock()
	defer c.pauseMu.Unlock()
	c.applyBreakerState(b, b.State())
}

// applyBreakerState records b as open, or forgets it, according to s, and pauses or resumes fetching.
// c.pauseMu must be held.
func (c *Consumer) applyBreakerState(b *breaker.Breaker, s circuitbreaker.State) {
	wasPaused := len(c.openBreakers) > 0
	if s == circuitbreaker.OpenState {
		c.breakerGen++
		gen := c.breakerGen
		c.openBreakers[b] = gen
		time.AfterFunc(b.OpenDelay(), func() { c.openDelayElapsed(b, gen) })
	} else {
		delete(c.openBreakers, b)
	}
	c.applyPause(wasPaused)
}

// openDelayElapsed treats b as no longer open, unless it has opened again since.
func (c *Consumer) openDelayElapsed(b *breaker.Breaker, gen uint64) {
	c.pauseMu.Lock()
	defer c.pauseMu.Unlock()
	wasPaused := len(c.openBreakers) > 0
	if c.openBreakers[b] == gen {
		delete(c.openBreakers, b)
	}
	c.applyPause(wasPaused)
}

// applyPause pauses or resumes fetching when the set of open breakers becomes non-empty or empty.
// c.pauseMu must be held.
func (c *Consumer) applyPause(wasPaused bool) {
	switch isPaused := len(c.openBreakers) > 0; {
	case isPaused && !wasPaused:
		c.client.PauseFetchTopics(c.topics...)
		c.log.Warn("circuit breaker open; consumption paused", "group", c.cfg.Group)
	case !isPaused && wasPaused:
		c.client.ResumeFetchTopics(c.topics...)
		c.log.Info("consumption resumed", "group", c.cfg.Group)
	}
}
