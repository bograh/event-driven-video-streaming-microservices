package jobs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	commonv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/common/v1"
	mediaprocessingv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/mediaprocessing/v1"
	videov1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/video/v1"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/outbox"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/producer"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/ffmpeg"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

const (
	completedTopic = "media-processing.transcoding-completed.v1"
	failedTopic    = "media-processing.transcoding-failed.v1"
)

type fakeMedia struct {
	mu       sync.Mutex
	prefixes []string
}

func (m *fakeMedia) DeletePrefix(_ context.Context, prefix string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.prefixes = append(m.prefixes, prefix)
	return nil
}

func (m *fakeMedia) deleted() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.prefixes...)
}

type harness struct {
	pool   *pgxpool.Pool
	media  *fakeMedia
	runner *Runner
	calls  atomic.Int32
}

// newHarness builds a runner whose Work is work. Results are written to the outbox and published to
// the real pipeline topics.
func newHarness(t *testing.T, work func(ctx context.Context, job Job) (Result, error)) *harness {
	t.Helper()
	testenv.CreatePipelineTopics(t)
	pool := openPool(t)
	client := testenv.Client(t, producer.Options(producer.DefaultConfig())...)
	ob, err := outbox.New(pool, client, "transcoder", outbox.DefaultConfig(), slog.Default())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go ob.Run(ctx)
	h := &harness{pool: pool, media: &fakeMedia{}}
	spec := Spec{
		Name:         "transcoder",
		MaxAttempts:  3,
		OutputPrefix: func(id uuid.UUID) string { return id.String() + "/hls/" },
		Work: func(ctx context.Context, job Job) (Result, error) {
			h.calls.Add(1)
			return work(ctx, job)
		},
		Failure: func(job Job, reason commonv1.FailureReason, detail string, attempts int) Result {
			return Result{Topic: failedTopic, Message: &mediaprocessingv1.TranscodingFailed{
				VideoId: job.VideoID.String(), VideoVersion: job.VideoVersion, Reason: reason, Detail: detail,
				Attempts: int32(attempts)}}
		},
	}
	h.runner = NewRunner(spec, pool, ob, h.media, slog.Default())
	return h
}

func succeed(_ context.Context, job Job) (Result, error) {
	return Result{Topic: completedTopic, Message: &mediaprocessingv1.TranscodingCompleted{
		VideoId: job.VideoID.String(), VideoVersion: job.VideoVersion, MasterPlaylistKey: job.VideoID.String() + "/hls/master.m3u8"}}, nil
}

func record(t *testing.T, topic string, msg proto.Message) *kgo.Record {
	t.Helper()
	value, err := proto.Marshal(msg)
	require.NoError(t, err)
	return &kgo.Record{Topic: topic, Value: value, Headers: []kgo.RecordHeader{
		{Key: event.HeaderEventID, Value: []byte(uuid.NewString())},
		{Key: event.HeaderEventType, Value: []byte(msg.ProtoReflect().Descriptor().FullName())},
		{Key: event.HeaderOccurredAt, Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
		{Key: event.HeaderProducer, Value: []byte("video")},
	}}
}

func uploaded(t *testing.T, id uuid.UUID) *kgo.Record {
	return record(t, "video.video-uploaded.v1", &videov1.VideoUploaded{
		Video: &videov1.Video{VideoId: id.String(), Version: 2}, SourceKey: id.String() + "/source"})
}

func deleted(t *testing.T, id uuid.UUID) *kgo.Record {
	return record(t, "video.video-deleted.v1", &videov1.VideoDeleted{Video: &videov1.Video{VideoId: id.String(), Version: 3}})
}

func (h *harness) outboxRows(t *testing.T, topic string, id uuid.UUID) int {
	t.Helper()
	var n int
	require.NoError(t, h.pool.QueryRow(context.Background(),
		"select count(*) from outbox_events where topic = $1 and message_key = $2", topic, id.String()).Scan(&n))
	return n
}

func (h *harness) job(t *testing.T, id uuid.UUID) Job {
	t.Helper()
	j, err := UpsertJob(context.Background(), h.pool, id, 0, "")
	require.NoError(t, err)
	return j
}

func TestASuccessfulJobPublishesItsResultAndSucceeds(t *testing.T) {
	h := newHarness(t, succeed)
	id := uuid.New()

	require.NoError(t, h.runner.HandleUploaded(context.Background(), uploaded(t, id)))

	recs := testenv.ReadUntil(t, completedTopic, id.String(), 1, 30*time.Second)
	require.Len(t, recs, 1)
	var got mediaprocessingv1.TranscodingCompleted
	require.NoError(t, proto.Unmarshal(recs[0].Value, &got))
	require.Equal(t, int64(2), got.VideoVersion)
	j := h.job(t, id)
	require.Equal(t, Succeeded, j.Status)
	require.Equal(t, 1, j.Attempts)
}

func TestARedeliveryAfterSuccessDoesNoWork(t *testing.T) {
	h := newHarness(t, succeed)
	id := uuid.New()
	require.NoError(t, h.runner.HandleUploaded(context.Background(), uploaded(t, id)))

	require.NoError(t, h.runner.HandleUploaded(context.Background(), uploaded(t, id)))

	require.Equal(t, int32(1), h.calls.Load())
	require.Equal(t, 1, h.outboxRows(t, completedTopic, id))
}

func TestATombstonedVideoIsSkipped(t *testing.T) {
	h := newHarness(t, succeed)
	id := uuid.New()
	require.NoError(t, AddTombstone(context.Background(), h.pool, id))

	require.NoError(t, h.runner.HandleUploaded(context.Background(), uploaded(t, id)))

	require.Zero(t, h.calls.Load())
	require.Zero(t, h.outboxRows(t, completedTopic, id))
}

func TestAnInputErrorFailsImmediatelyWithItsReason(t *testing.T) {
	h := newHarness(t, func(context.Context, Job) (Result, error) {
		return Result{}, InputErrorFor(errors.Join(ffmpeg.ErrInvalidInput, errors.New("moov atom not found")))
	})
	id := uuid.New()

	require.NoError(t, h.runner.HandleUploaded(context.Background(), uploaded(t, id)))

	recs := testenv.ReadUntil(t, failedTopic, id.String(), 1, 30*time.Second)
	require.Len(t, recs, 1)
	var got mediaprocessingv1.TranscodingFailed
	require.NoError(t, proto.Unmarshal(recs[0].Value, &got))
	require.Equal(t, commonv1.FailureReason_FAILURE_REASON_INVALID_INPUT, got.Reason)
	require.Contains(t, got.Detail, "moov atom not found")
	require.Equal(t, int32(1), got.Attempts)
	require.Equal(t, Failed, h.job(t, id).Status)
}

func TestTransientErrorsAreRetriedUntilAttemptsAreExhausted(t *testing.T) {
	h := newHarness(t, func(context.Context, Job) (Result, error) { return Result{}, errors.New("ffmpeg exit 1") })
	id := uuid.New()

	for i := 1; i <= 3; i++ {
		err := h.runner.HandleUploaded(context.Background(), uploaded(t, id))
		require.Error(t, err)
		require.False(t, event.IsPermanent(err))
		require.Equal(t, i, h.job(t, id).Attempts)
		require.Equal(t, "ffmpeg exit 1", h.job(t, id).LastError)
	}
	require.NoError(t, h.runner.HandleUploaded(context.Background(), uploaded(t, id)))

	require.Equal(t, int32(3), h.calls.Load())
	recs := testenv.ReadUntil(t, failedTopic, id.String(), 1, 30*time.Second)
	require.Len(t, recs, 1)
	var got mediaprocessingv1.TranscodingFailed
	require.NoError(t, proto.Unmarshal(recs[0].Value, &got))
	require.Equal(t, commonv1.FailureReason_FAILURE_REASON_ATTEMPTS_EXHAUSTED, got.Reason)
	require.Equal(t, int32(3), got.Attempts)
	require.Contains(t, got.Detail, "ffmpeg exit 1")
	require.Equal(t, Failed, h.job(t, id).Status)
}

func TestDeletingAVideoCancelsItsRunningJobAndPublishesNothing(t *testing.T) {
	started := make(chan struct{})
	h := newHarness(t, func(ctx context.Context, job Job) (Result, error) {
		close(started)
		<-ctx.Done()
		return Result{}, ctx.Err()
	})
	id := uuid.New()
	done := make(chan error, 1)
	go func() { done <- h.runner.HandleUploaded(context.Background(), uploaded(t, id)) }()
	<-started

	require.NoError(t, h.runner.HandleDeleted(context.Background(), deleted(t, id)))

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the running job was not cancelled")
	}
	require.Zero(t, h.outboxRows(t, completedTopic, id)+h.outboxRows(t, failedTopic, id))
	require.Contains(t, h.media.deleted(), id.String()+"/hls/")
	tombstoned, err := IsTombstoned(context.Background(), h.pool, id)
	require.NoError(t, err)
	require.True(t, tombstoned)
}

func TestAJobFinishingAfterADeletionElsewhereDeletesItsOutput(t *testing.T) {
	var h *harness
	h = newHarness(t, func(ctx context.Context, job Job) (Result, error) {
		// Another instance handled VideoDeleted while this one was working.
		require.NoError(t, AddTombstone(ctx, h.pool, job.VideoID))
		return succeed(ctx, job)
	})
	id := uuid.New()

	require.NoError(t, h.runner.HandleUploaded(context.Background(), uploaded(t, id)))

	require.Zero(t, h.outboxRows(t, completedTopic, id))
	require.Equal(t, []string{id.String() + "/hls/"}, h.media.deleted())
}

func TestDeletingTwiceIsFine(t *testing.T) {
	h := newHarness(t, succeed)
	id := uuid.New()

	require.NoError(t, h.runner.HandleDeleted(context.Background(), deleted(t, id)))
	require.NoError(t, h.runner.HandleDeleted(context.Background(), deleted(t, id)))
}

func TestMalformedRecordsArePermanent(t *testing.T) {
	h := newHarness(t, succeed)
	bad := uploaded(t, uuid.New())
	bad.Value = []byte{0xff, 0x01}
	noHeaders := uploaded(t, uuid.New())
	noHeaders.Headers = nil
	badID := record(t, "video.video-uploaded.v1", &videov1.VideoUploaded{Video: &videov1.Video{VideoId: "not-a-uuid"}})
	nilValue := uploaded(t, uuid.New())
	nilValue.Value = nil

	for name, r := range map[string]*kgo.Record{"payload": bad, "headers": noHeaders, "video id": badID, "nil value": nilValue} {
		require.True(t, event.IsPermanent(h.runner.HandleUploaded(context.Background(), r)), name)
		require.True(t, event.IsPermanent(h.runner.HandleDeleted(context.Background(), r)), name)
	}
	require.Zero(t, h.calls.Load())
}

func TestInputErrorForMapsFFmpegErrors(t *testing.T) {
	var ie *InputError
	require.ErrorAs(t, InputErrorFor(errors.Join(ffmpeg.ErrUnsupportedFormat, errors.New("x"))), &ie)
	require.Equal(t, commonv1.FailureReason_FAILURE_REASON_UNSUPPORTED_FORMAT, ie.Reason)
	plain := errors.New("disk full")
	require.Same(t, plain, InputErrorFor(plain))
}

func TestABreakerOutageDoesNotBurnAttempts(t *testing.T) {
	var outage atomic.Bool
	outage.Store(true)
	h := newHarness(t, func(ctx context.Context, job Job) (Result, error) {
		if outage.Load() {
			return Result{}, fmt.Errorf("download: %w", breaker.ErrOpen)
		}
		return succeed(ctx, job)
	})
	id := uuid.New()

	for i := 0; i < 5; i++ {
		err := h.runner.HandleUploaded(context.Background(), uploaded(t, id))
		require.ErrorIs(t, err, breaker.ErrOpen)
	}
	j := h.job(t, id)
	require.Equal(t, Running, j.Status)
	require.Equal(t, 0, j.Attempts)
	require.Zero(t, h.outboxRows(t, completedTopic, id)+h.outboxRows(t, failedTopic, id))

	outage.Store(false)
	require.NoError(t, h.runner.HandleUploaded(context.Background(), uploaded(t, id)))
	require.Equal(t, 1, h.job(t, id).Attempts)
	require.Equal(t, 1, h.outboxRows(t, completedTopic, id))
}

func TestNotReadyReturnsTheErrorWithoutCreatingAJob(t *testing.T) {
	h := newHarness(t, succeed)
	h.runner.spec.Ready = func() error { return breaker.ErrOpen }
	id := uuid.New()

	err := h.runner.HandleUploaded(context.Background(), uploaded(t, id))

	require.ErrorIs(t, err, breaker.ErrOpen)
	require.Zero(t, h.calls.Load())
	var n int
	require.NoError(t, h.pool.QueryRow(context.Background(), "select count(*) from jobs where video_id = $1", id).Scan(&n))
	require.Zero(t, n)
}
