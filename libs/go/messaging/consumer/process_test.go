package consumer

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type fakeDLT struct {
	mu        sync.Mutex
	records   []*kgo.Record
	failFirst int
}

func (f *fakeDLT) publish(_ context.Context, r *kgo.Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failFirst > 0 {
		f.failFirst--
		return errors.New("broker down")
	}
	f.records = append(f.records, r)
	return nil
}

// scripted returns a handler that returns errs in order, then nil, and counts its calls.
func scripted(errs ...error) (Handler, *int) {
	calls := 0
	return func(context.Context, *kgo.Record) error {
		calls++
		if calls <= len(errs) {
			return errs[calls-1]
		}
		return nil
	}, &calls
}

func newProcessor(h Handler, dlt *fakeDLT) (*processor, *[]time.Duration) {
	var slept []time.Duration
	p := &processor{
		group: "g1", handler: h, retry: DefaultRetryConfig(), publish: dlt.publish,
		sleep: func(ctx context.Context, d time.Duration) bool { slept = append(slept, d); return ctx.Err() == nil },
		now:   func() time.Time { return time.Date(2026, 10, 23, 9, 0, 0, 0, time.UTC) },
		log:   slog.Default(),
	}
	return p, &slept
}

func record() *kgo.Record {
	return &kgo.Record{Topic: "orders.v1", Partition: 2, Offset: 41, Key: []byte("order-1"), Value: []byte{1},
		Headers: []kgo.RecordHeader{{Key: event.HeaderEventID, Value: []byte("e1")}}}
}

func header(r *kgo.Record, name string) string { v, _ := event.Header(r, name); return v }

var ctx = context.Background()

func TestSuccessNeedsNoRetry(t *testing.T) {
	dlt := &fakeDLT{}
	h, calls := scripted()
	p, slept := newProcessor(h, dlt)

	require.True(t, p.process(ctx, record()))
	require.Equal(t, 1, *calls)
	require.Empty(t, *slept)
	require.Empty(t, dlt.records)
}

func TestTransientFailuresAreRetriedWithBackoff(t *testing.T) {
	dlt := &fakeDLT{}
	h, calls := scripted(errors.New("blip"), errors.New("blip"))
	p, slept := newProcessor(h, dlt)

	require.True(t, p.process(ctx, record()))
	require.Equal(t, 3, *calls)
	require.Len(t, *slept, 2)
	require.InDelta(t, 500*time.Millisecond, (*slept)[0], float64(100*time.Millisecond))
	require.InDelta(t, time.Second, (*slept)[1], float64(200*time.Millisecond))
	require.Empty(t, dlt.records)
}

func TestExhaustedRetriesGoToTheGroupDLTWithMetadata(t *testing.T) {
	dlt := &fakeDLT{}
	fail := errors.New("db timeout")
	p, _ := newProcessor(func(context.Context, *kgo.Record) error { return fail }, dlt)

	require.True(t, p.process(ctx, record()))

	require.Len(t, dlt.records, 1)
	d := dlt.records[0]
	require.Equal(t, "orders.v1.g1.dlt", d.Topic)
	require.Equal(t, []byte("order-1"), d.Key)
	require.Equal(t, []byte{1}, d.Value)
	require.Equal(t, "e1", header(d, event.HeaderEventID), "original headers are kept")
	require.Equal(t, "orders.v1", header(d, event.HeaderDLTOriginalTopic))
	require.Equal(t, "2", header(d, event.HeaderDLTOriginalPartition))
	require.Equal(t, "41", header(d, event.HeaderDLTOriginalOffset))
	require.Equal(t, "g1", header(d, event.HeaderDLTConsumerGroup))
	require.Equal(t, "*errors.errorString", header(d, event.HeaderDLTErrorClass))
	require.Equal(t, "db timeout", header(d, event.HeaderDLTErrorMessage))
	require.Equal(t, "5", header(d, event.HeaderDLTAttempts))
	require.Equal(t, "2026-10-23T09:00:00Z", header(d, event.HeaderDLTFailedAt))
}

func TestInvalidUTF8InAnErrorMessageIsSanitised(t *testing.T) {
	dlt := &fakeDLT{}
	h, _ := scripted(event.Permanent(errors.New("bad\xff")))
	p, _ := newProcessor(h, dlt)

	require.True(t, p.process(ctx, record()))
	msg := header(dlt.records[0], event.HeaderDLTErrorMessage)
	require.True(t, utf8.ValidString(msg))
	require.Equal(t, "bad", msg)
}

func TestPermanentFailuresSkipRetries(t *testing.T) {
	dlt := &fakeDLT{}
	h, calls := scripted(event.Permanent(errors.New("bad payload")))
	p, slept := newProcessor(h, dlt)

	require.True(t, p.process(ctx, record()))

	require.Equal(t, 1, *calls)
	require.Empty(t, *slept)
	require.Len(t, dlt.records, 1)
	require.Equal(t, "1", header(dlt.records[0], event.HeaderDLTAttempts))
	require.Equal(t, "*errors.errorString", header(dlt.records[0], event.HeaderDLTErrorClass))
	require.Equal(t, "bad payload", header(dlt.records[0], event.HeaderDLTErrorMessage))
}

func TestProtobufParseErrorsArePermanent(t *testing.T) {
	dlt := &fakeDLT{}
	p, _ := newProcessor(func(context.Context, *kgo.Record) error {
		return proto.Unmarshal([]byte{0xff}, &wrapperspb.StringValue{})
	}, dlt)

	require.True(t, p.process(ctx, record()))
	require.Equal(t, "1", header(dlt.records[0], event.HeaderDLTAttempts))
}

func TestFailuresFromTheRedriveTopicGoToTheOriginalDLT(t *testing.T) {
	dlt := &fakeDLT{}
	p, _ := newProcessor(func(context.Context, *kgo.Record) error { return event.Permanent(errors.New("bad")) }, dlt)
	r := record()
	r.Topic = "orders.v1.g1.redrive"
	r.Headers = append(r.Headers,
		kgo.RecordHeader{Key: event.HeaderDLTAttempts, Value: []byte("5")},
		kgo.RecordHeader{Key: event.HeaderDLTErrorMessage, Value: []byte("old")})

	require.True(t, p.process(ctx, r))

	d := dlt.records[0]
	require.Equal(t, "orders.v1.g1.dlt", d.Topic)
	require.Equal(t, "orders.v1.g1.redrive", header(d, event.HeaderDLTOriginalTopic))
	attempts := 0
	for _, h := range d.Headers {
		if h.Key == event.HeaderDLTAttempts {
			attempts++
		}
	}
	require.Equal(t, 1, attempts, "earlier dlt-* headers are replaced")
	require.Equal(t, "bad", header(d, event.HeaderDLTErrorMessage))
}

func TestAnOpenBreakerIsWaitedOutAndRestartsTheCount(t *testing.T) {
	dlt := &fakeDLT{}
	blip := errors.New("blip")
	h, calls := scripted(blip, blip, breaker.ErrOpen, blip, blip)
	p, slept := newProcessor(h, dlt)
	p.retry.MaxAttempts = 3

	require.True(t, p.process(ctx, record()))

	require.Equal(t, 6, *calls)
	require.Empty(t, dlt.records, "without the restart, the 4th call would have dead-lettered")
	require.Equal(t, time.Second, (*slept)[2])
}

func TestStopsWithoutDeadLetteringWhenTheContextEnds(t *testing.T) {
	dlt := &fakeDLT{}
	runCtx, cancel := context.WithCancel(ctx)
	p, _ := newProcessor(func(context.Context, *kgo.Record) error { cancel(); return errors.New("interrupted") }, dlt)

	require.False(t, p.process(runCtx, record()))
	require.Empty(t, dlt.records)
}

func TestDLTPublishingIsRetried(t *testing.T) {
	dlt := &fakeDLT{failFirst: 2}
	p, _ := newProcessor(func(context.Context, *kgo.Record) error { return event.Permanent(errors.New("bad")) }, dlt)

	require.True(t, p.process(ctx, record()))
	require.Len(t, dlt.records, 1)
}

func TestAPanicIsATransientFailure(t *testing.T) {
	dlt := &fakeDLT{}
	calls := 0
	p, slept := newProcessor(func(context.Context, *kgo.Record) error {
		calls++
		if calls == 1 {
			panic("nil map")
		}
		return nil
	}, dlt)

	require.True(t, p.process(ctx, record()))
	require.Len(t, *slept, 1)
}

func TestLongErrorMessagesAreTruncated(t *testing.T) {
	dlt := &fakeDLT{}
	p, _ := newProcessor(func(context.Context, *kgo.Record) error {
		return event.Permanent(errors.New(strings.Repeat("é", 3000))) // 6,000 bytes
	}, dlt)

	require.True(t, p.process(ctx, record()))
	msg := header(dlt.records[0], event.HeaderDLTErrorMessage)
	require.LessOrEqual(t, len(msg), 4000)
	require.True(t, strings.HasPrefix(strings.Repeat("é", 3000), msg))
}

func TestBackoff(t *testing.T) {
	p, _ := newProcessor(nil, &fakeDLT{})
	p.retry.Jitter = 0
	want := []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 10 * time.Second}
	for i, w := range want {
		require.Equal(t, w, p.backoff(i+1), "attempt %d", i+1)
	}

	p.retry.Jitter = 100 * time.Millisecond // ±20 %
	for range 100 {
		require.InDelta(t, 500*time.Millisecond, p.backoff(1), float64(100*time.Millisecond))
		require.InDelta(t, 4*time.Second, p.backoff(4), float64(800*time.Millisecond))
		require.LessOrEqual(t, p.backoff(6), 10*time.Second)
	}
}
