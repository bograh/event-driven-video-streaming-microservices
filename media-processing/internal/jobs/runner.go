package jobs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	commonv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/common/v1"
	videov1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/video/v1"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/outbox"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/ffmpeg"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"google.golang.org/protobuf/proto"
)

// ErrDeleted is the cancellation cause of a job whose video was deleted.
var ErrDeleted = errors.New("video deleted")

// maxDetail bounds the failure detail and last_error (they are for humans, ADR-0094).
const maxDetail = 2000

// Result is the event a job publishes.
type Result struct {
	Topic   string
	Message proto.Message
}

// InputError means the source itself is bad: retrying cannot help, so a failure is published at once.
type InputError struct {
	Reason commonv1.FailureReason
	Detail string
}

func (e *InputError) Error() string { return fmt.Sprintf("%s: %s", e.Reason, e.Detail) }

// InputErrorFor turns ffmpeg's input errors into an *InputError and returns other errors unchanged.
func InputErrorFor(err error) error {
	switch {
	case errors.Is(err, ffmpeg.ErrUnsupportedFormat):
		return &InputError{Reason: commonv1.FailureReason_FAILURE_REASON_UNSUPPORTED_FORMAT, Detail: truncate(err.Error())}
	case errors.Is(err, ffmpeg.ErrInvalidInput):
		return &InputError{Reason: commonv1.FailureReason_FAILURE_REASON_INVALID_INPUT, Detail: truncate(err.Error())}
	default:
		return err
	}
}

// Spec is what differs between the transcoder and the thumbnailer.
type Spec struct {
	Name         string
	MaxAttempts  int
	OutputPrefix func(videoID uuid.UUID) string
	Work         func(ctx context.Context, job Job) (Result, error)
	Failure      func(job Job, reason commonv1.FailureReason, detail string, attempts int) Result
	// Ready, when set, is checked before an attempt is counted. A non-nil error is returned as is and
	// the job is left untouched (used to wait out a storage outage without burning attempts).
	Ready func() error
}

// Media deletes a deployable's outputs.
type Media interface {
	DeletePrefix(ctx context.Context, prefix string) error
}

// Runner handles VideoUploaded and VideoDeleted for one deployable.
type Runner struct {
	spec    Spec
	pool    *pgxpool.Pool
	ob      *outbox.Outbox
	media   Media
	running *registry
	log     *slog.Logger
}

func NewRunner(spec Spec, pool *pgxpool.Pool, ob *outbox.Outbox, media Media, log *slog.Logger) *Runner {
	return &Runner{spec: spec, pool: pool, ob: ob, media: media, running: newRegistry(), log: log}
}

// HandleUploaded runs the job for one VideoUploaded (spec §5.3, §5.4).
func (r *Runner) HandleUploaded(ctx context.Context, rec *kgo.Record) error {
	var msg videov1.VideoUploaded
	id, err := parse(rec, &msg, func() string { return msg.GetVideo().GetVideoId() })
	if err != nil {
		return err
	}
	ctx, span := otel.Tracer("media-processing/jobs").Start(ctx, r.spec.Name+" job")
	defer span.End()

	if r.spec.Ready != nil {
		if err := r.spec.Ready(); err != nil {
			return err
		}
	}
	job, proceed, err := r.begin(ctx, id, msg.GetVideo().GetVersion(), msg.GetSourceKey())
	if err != nil || !proceed {
		return err
	}
	jobCtx, cancel := context.WithCancelCause(ctx)
	reg := r.running.register(id, cancel)
	defer func() {
		r.running.unregister(id, reg)
		cancel(nil)
	}()

	result, workErr := r.spec.Work(jobCtx, job)
	if errors.Is(context.Cause(jobCtx), ErrDeleted) {
		r.log.Info("job cancelled because the video was deleted", "deployable", r.spec.Name, "video_id", id)
		return r.discard(ctx, id)
	}
	var input *InputError
	switch {
	case errors.As(workErr, &input):
		r.log.Info("input rejected", "deployable", r.spec.Name, "video_id", id, "reason", input.Reason.String())
		return r.publish(ctx, job, Failed, input.Error(), r.spec.Failure(job, input.Reason, input.Detail, job.Attempts))
	case errors.Is(workErr, breaker.ErrOpen):
		// A storage outage is not the job's fault: give the attempt back and let the consumer's
		// open-breaker retry apply.
		if err := RefundAttempt(context.WithoutCancel(ctx), r.pool, id); err != nil {
			r.log.Warn("could not refund the attempt", "video_id", id, "err", err)
		}
		return fmt.Errorf("%s attempt %d for video %s: %w", r.spec.Name, job.Attempts, id, workErr)
	case workErr != nil:
		if ctx.Err() == nil {
			if err := RecordError(ctx, r.pool, id, truncate(workErr.Error())); err != nil {
				r.log.Warn("could not record the job error", "video_id", id, "err", err)
			}
		}
		return fmt.Errorf("%s attempt %d for video %s: %w", r.spec.Name, job.Attempts, id, workErr)
	default:
		return r.publish(ctx, job, Succeeded, "", result)
	}
}

// HandleDeleted records the tombstone, cancels a local job and deletes this deployable's outputs
// (spec §5.5). Every step is idempotent.
func (r *Runner) HandleDeleted(ctx context.Context, rec *kgo.Record) error {
	var msg videov1.VideoDeleted
	id, err := parse(rec, &msg, func() string { return msg.GetVideo().GetVideoId() })
	if err != nil {
		return err
	}
	if err := AddTombstone(ctx, r.pool, id); err != nil {
		return err
	}
	if r.running.cancel(id) {
		r.log.Info("cancelled the running job of a deleted video", "deployable", r.spec.Name, "video_id", id)
	}
	return r.discard(ctx, id)
}

// begin counts an attempt and commits it before any work (ADR-0044). It returns proceed=false when
// there is nothing to do: tombstoned, already finished, or attempts exhausted (published here).
func (r *Runner) begin(ctx context.Context, id uuid.UUID, version int64, sourceKey string) (Job, bool, error) {
	var job Job
	proceed := false
	err := r.ob.InTx(ctx, func(ctx context.Context, tx *outbox.Tx) error {
		tombstoned, err := IsTombstoned(ctx, tx, id)
		if err != nil || tombstoned {
			return err
		}
		if job, err = UpsertJob(ctx, tx, id, version, sourceKey); err != nil {
			return err
		}
		if job.Status != Running {
			return nil // a redelivery of a finished job
		}
		if job.Attempts >= r.spec.MaxAttempts {
			detail := fmt.Sprintf("gave up after %d attempts", job.Attempts)
			if job.LastError != "" {
				detail += ": " + job.LastError
			}
			detail = truncate(detail)
			res := r.spec.Failure(job, commonv1.FailureReason_FAILURE_REASON_ATTEMPTS_EXHAUSTED, detail, job.Attempts)
			if err := FinishJob(ctx, tx, id, Failed, detail); err != nil {
				return err
			}
			_, err := tx.Append(ctx, res.Topic, id.String(), res.Message)
			return err
		}
		if job.Attempts, err = StartAttempt(ctx, tx, id); err != nil {
			return err
		}
		proceed = true
		return nil
	})
	return job, proceed && err == nil, err
}

// publish finishes the job and writes its result, unless the video was deleted meanwhile: then it
// publishes nothing and deletes the outputs (spec §5.3 step 7).
func (r *Runner) publish(ctx context.Context, job Job, status Status, lastError string, res Result) error {
	deleted := false
	err := r.ob.InTx(ctx, func(ctx context.Context, tx *outbox.Tx) error {
		tombstoned, err := IsTombstoned(ctx, tx, job.VideoID)
		if err != nil {
			return err
		}
		if tombstoned {
			deleted = true
			return nil
		}
		if err := FinishJob(ctx, tx, job.VideoID, status, truncate(lastError)); err != nil {
			return err
		}
		_, err = tx.Append(ctx, res.Topic, job.VideoID.String(), res.Message)
		return err
	})
	if err != nil {
		return err
	}
	if deleted {
		return r.discard(ctx, job.VideoID)
	}
	return nil
}

func (r *Runner) discard(ctx context.Context, id uuid.UUID) error {
	return r.media.DeletePrefix(ctx, r.spec.OutputPrefix(id))
}

// parse validates the headers, the value and the video ID; every failure is permanent.
func parse(rec *kgo.Record, msg proto.Message, videoID func() string) (uuid.UUID, error) {
	if _, err := event.ParseMetadata(rec); err != nil {
		return uuid.Nil, err
	}
	if event.IsTombstone(rec) {
		return uuid.Nil, event.Permanent(fmt.Errorf("unexpected nil value on %s", rec.Topic))
	}
	if err := proto.Unmarshal(rec.Value, msg); err != nil {
		return uuid.Nil, event.Permanent(fmt.Errorf("unparseable %s: %w", rec.Topic, err))
	}
	id, err := uuid.Parse(videoID())
	if err != nil {
		return uuid.Nil, event.Permanent(fmt.Errorf("invalid video_id %q on %s: %w", videoID(), rec.Topic, err))
	}
	return id, nil
}

func truncate(s string) string {
	if len(s) <= maxDetail {
		return s
	}
	return strings.ToValidUTF8(s[:maxDetail], "")
}
