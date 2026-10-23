// Package consumer runs franz-go group consumers with the project's error handling: classified retries,
// per-group dead-letter topics, redrive topics and pausing on open circuit breakers (ADR-0036,
// ADR-0055, ADR-0056, ADR-0089, ADR-0090, ADR-0093).
package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/topics"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/tracing"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Handler processes one record. Return:
//   - nil when the record is handled;
//   - an error marked with event.Permanent (or a Protobuf parse error) when retrying cannot help;
//   - breaker.ErrOpen (from breaker.Run) to wait out a failing dependency;
//   - any other error to retry.
//
// ctx carries the record's trace context and is cancelled when the partition is revoked or the
// consumer stops.
// Handlers must honour ctx: a revoke waits for the current call to return.
type Handler func(ctx context.Context, r *kgo.Record) error

// RetryConfig holds the consumer's retry settings (ADR-0086).
type RetryConfig struct {
	InitialInterval     time.Duration
	Multiplier          float64
	MaxInterval         time.Duration
	Jitter              time.Duration // at the initial interval; scales with the delay (±20 % by default)
	MaxAttempts         int           // deliveries in total, including the first
	OpenBreakerInterval time.Duration // retry interval while a breaker is open
}

// DefaultRetryConfig returns the ADR-0086 values.
func DefaultRetryConfig() RetryConfig {
	return RetryConfig{InitialInterval: 500 * time.Millisecond, Multiplier: 2, MaxInterval: 10 * time.Second,
		Jitter: 100 * time.Millisecond, MaxAttempts: 5, OpenBreakerInterval: time.Second}
}

const maxErrorMessageBytes = 4000

// processor applies the error handling to one record at a time.
type processor struct {
	group   string
	handler Handler
	retry   RetryConfig
	publish func(context.Context, *kgo.Record) error // dead-letter publishing
	sleep   func(context.Context, time.Duration) bool
	now     func() time.Time
	log     *slog.Logger
}

// process handles r until it succeeds or is dead-lettered, and then returns true: the record can be
// marked for commit. It returns false when ctx ends first, and the record must not be marked.
func (p *processor) process(ctx context.Context, r *kgo.Record) bool {
	attempt := 1
	for {
		err := p.call(ctx, r)
		switch {
		case err == nil:
			return true
		case ctx.Err() != nil:
			return false
		case errors.Is(err, breaker.ErrOpen):
			// The partitions are paused (PauseWhileOpen). Like Spring when the exception type
			// changes, restart the count, so an outage never dead-letters a record.
			attempt = 1
			if !p.sleep(ctx, p.retry.OpenBreakerInterval) {
				return false
			}
		case event.IsPermanent(err) || attempt >= p.retry.MaxAttempts:
			return p.deadLetter(ctx, r, err, attempt)
		default:
			p.log.Debug("record failed; retrying", "topic", r.Topic, "partition", r.Partition,
				"offset", r.Offset, "attempt", attempt, "error", err)
			if !p.sleep(ctx, p.backoff(attempt)) {
				return false
			}
			attempt++
		}
	}
}

func (p *processor) call(ctx context.Context, r *kgo.Record) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("handler panicked: %v", v)
		}
	}()
	return p.handler(tracing.Extract(ctx, r), r)
}

// backoff returns the delay after the given attempt: the initial interval times the multiplier to the
// power attempt-1, randomised by the jitter (scaled with the delay), and capped at the maximum.
func (p *processor) backoff(attempt int) time.Duration {
	d := float64(p.retry.InitialInterval) * math.Pow(p.retry.Multiplier, float64(attempt-1))
	if p.retry.Jitter > 0 && p.retry.InitialInterval > 0 {
		spread := d * float64(p.retry.Jitter) / float64(p.retry.InitialInterval)
		d += (rand.Float64()*2 - 1) * spread
	}
	return time.Duration(min(d, float64(p.retry.MaxInterval)))
}

// deadLetter publishes r to the group's DLT, retrying until it succeeds or ctx ends.
func (p *processor) deadLetter(ctx context.Context, r *kgo.Record, cause error, attempts int) bool {
	dlt := p.deadLetterRecord(r, cause, attempts)
	for retry := 1; ; retry++ {
		err := p.publish(ctx, dlt)
		if err == nil {
			p.log.Warn("record dead-lettered", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset,
				"dlt", dlt.Topic, "attempts", attempts, "error", cause)
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		p.log.Error("publishing to the DLT failed; retrying", "dlt", dlt.Topic, "error", err)
		if !p.sleep(ctx, p.backoff(min(retry, p.retry.MaxAttempts))) {
			return false
		}
	}
}

// deadLetterRecord copies r for the DLT, keeping its key, value and headers and replacing any dlt-*
// headers with this failure's (ADR-0093).
func (p *processor) deadLetterRecord(r *kgo.Record, cause error, attempts int) *kgo.Record {
	headers := make([]kgo.RecordHeader, 0, len(r.Headers)+8)
	for _, h := range r.Headers {
		if !strings.HasPrefix(h.Key, event.HeaderDLTPrefix) {
			headers = append(headers, h)
		}
	}
	msg := strings.ToValidUTF8(cause.Error(), "")
	if len(msg) > maxErrorMessageBytes {
		msg = strings.ToValidUTF8(msg[:maxErrorMessageBytes], "") // the cut may split a rune
	}
	add := func(key, value string) { headers = append(headers, kgo.RecordHeader{Key: key, Value: []byte(value)}) }
	add(event.HeaderDLTOriginalTopic, r.Topic)
	add(event.HeaderDLTOriginalPartition, strconv.Itoa(int(r.Partition)))
	add(event.HeaderDLTOriginalOffset, strconv.FormatInt(r.Offset, 10))
	add(event.HeaderDLTConsumerGroup, p.group)
	add(event.HeaderDLTErrorClass, fmt.Sprintf("%T", event.Cause(cause)))
	add(event.HeaderDLTErrorMessage, msg)
	add(event.HeaderDLTAttempts, strconv.Itoa(attempts))
	add(event.HeaderDLTFailedAt, p.now().UTC().Format(time.RFC3339Nano))
	return &kgo.Record{
		Topic:   topics.DLT(topics.Original(r.Topic, p.group), p.group),
		Key:     r.Key,
		Value:   r.Value,
		Headers: headers,
	}
}

// sleepCtx waits for d and reports false if ctx ended first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
