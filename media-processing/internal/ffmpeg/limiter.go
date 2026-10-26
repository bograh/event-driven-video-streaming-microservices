package ffmpeg

import "context"

// Limiter is the bulkhead on concurrent FFmpeg processes (ADR-0105).
type Limiter struct{ slots chan struct{} }

func NewLimiter(n int) *Limiter { return &Limiter{slots: make(chan struct{}, n)} }

// Do runs fn once a slot is free, or returns the context's cause if ctx ends first.
func (l *Limiter) Do(ctx context.Context, fn func() error) error {
	select {
	case l.slots <- struct{}{}:
		defer func() { <-l.slots }()
		return fn()
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}
