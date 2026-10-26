// Package transcode is the transcoder's work: download the source, probe it, encode the HLS ladder
// and upload it (spec §5.3, ADR-0045, ADR-0095, ADR-0098).
package transcode

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	commonv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/common/v1"
	mediaprocessingv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/mediaprocessing/v1"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/app"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/ffmpeg"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/jobs"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/storage"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/topic"
	"github.com/google/uuid"
)

type Transcoder struct {
	Uploads       *storage.Bucket
	Media         *storage.Bucket
	Limiter       *ffmpeg.Limiter
	WorkDir       string
	MinTimeout    time.Duration
	TimeoutFactor float64
}

// OutputPrefix is the transcoder's prefix in the media bucket; deletion removes it (spec §5.5).
func OutputPrefix(id uuid.UUID) string { return id.String() + "/hls/" }

func MasterKey(id uuid.UUID) string { return OutputPrefix(id) + "master.m3u8" }

// Spec plugs the transcoder into the job runner.
func (t *Transcoder) Spec(maxAttempts int) jobs.Spec {
	return jobs.Spec{Name: "transcoder", MaxAttempts: maxAttempts, OutputPrefix: OutputPrefix, Work: t.Work, Failure: Failure}
}

// Timeout is max(MinTimeout, TimeoutFactor × duration) (ADR-0095).
func (t *Transcoder) Timeout(durationSeconds float64) time.Duration {
	return max(t.MinTimeout, time.Duration(durationSeconds*t.TimeoutFactor*float64(time.Second)))
}

// Work transcodes one source. Input faults come back as *jobs.InputError; everything else is
// transient, so the consumer retries (ADR-0095).
func (t *Transcoder) Work(ctx context.Context, job jobs.Job) (jobs.Result, error) {
	dir, err := os.MkdirTemp(t.WorkDir, "transcode-")
	if err != nil {
		return jobs.Result{}, err
	}
	defer os.RemoveAll(dir)
	src := filepath.Join(dir, "source")
	if err := t.Uploads.Download(ctx, job.SourceKey, src); err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return jobs.Result{}, &jobs.InputError{Reason: commonv1.FailureReason_FAILURE_REASON_INVALID_INPUT,
				Detail: "the source object is missing"}
		}
		return jobs.Result{}, err
	}
	probe, err := ffmpeg.ProbeFile(ctx, src)
	if err != nil {
		return jobs.Result{}, jobs.InputErrorFor(err)
	}
	rungs := ffmpeg.Ladder(probe)
	timeout := t.Timeout(probe.DurationSeconds)
	out := filepath.Join(dir, "hls")
	// The timeout starts once a bulkhead slot is held: waiting for a slot does not count against it.
	if err := t.Limiter.Do(ctx, func() error {
		encodeCtx, cancel := context.WithTimeoutCause(ctx, timeout, fmt.Errorf("transcoding timed out after %s", timeout))
		defer cancel()
		return ffmpeg.TranscodeHLS(encodeCtx, src, out, probe, rungs)
	}); err != nil {
		return jobs.Result{}, fmt.Errorf("transcode: %w", err)
	}
	if err := t.Media.UploadDir(ctx, out, OutputPrefix(job.VideoID)); err != nil {
		return jobs.Result{}, err
	}
	renditions := make([]*commonv1.Rendition, 0, len(rungs))
	for _, r := range rungs {
		renditions = append(renditions, &commonv1.Rendition{Name: r.Name, Width: int32(r.Width),
			Height: int32(r.Height), BandwidthBps: int32(r.Bandwidth(probe.HasAudio))})
	}
	return jobs.Result{Topic: topic.TranscodingCompleted, Message: &mediaprocessingv1.TranscodingCompleted{
		VideoId: job.VideoID.String(), VideoVersion: job.VideoVersion, MasterPlaylistKey: MasterKey(job.VideoID),
		Renditions: renditions, DurationSeconds: probe.DurationSeconds}}, nil
}

// Failure builds TranscodingFailed.
func Failure(job jobs.Job, reason commonv1.FailureReason, detail string, attempts int) jobs.Result {
	return jobs.Result{Topic: topic.TranscodingFailed, Message: &mediaprocessingv1.TranscodingFailed{
		VideoId: job.VideoID.String(), VideoVersion: job.VideoVersion, Reason: reason, Detail: detail,
		Attempts: int32(attempts)}}
}

// Deployable is the transcoder binary's configuration.
func Deployable() app.Deployable {
	return app.Deployable{Name: "transcoder", Spec: func(d app.Deps) jobs.Spec {
		t := &Transcoder{Uploads: d.Uploads, Media: d.Media, Limiter: d.Limiter, WorkDir: d.Config.WorkDir,
			MinTimeout: d.Config.TranscodeMinTimeout, TimeoutFactor: d.Config.TranscodeTimeoutFactor}
		return t.Spec(d.Config.MaxAttempts)
	}}
}
