// Package thumbnail is the thumbnailer's work: one JPEG poster frame per video (spec §5.4, ADR-0099).
package thumbnail

import (
	"context"
	"errors"
	"fmt"
	"image/jpeg"
	"image/png"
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

const (
	MaxWidth    = 1280 // ADR-0099
	JPEGQuality = 85   // ADR-0099
)

type Thumbnailer struct {
	Uploads *storage.Bucket
	Media   *storage.Bucket
	Limiter *ffmpeg.Limiter
	WorkDir string
	Timeout time.Duration
}

func OutputPrefix(id uuid.UUID) string { return id.String() + "/thumbnails/" }

func PosterKey(id uuid.UUID) string { return OutputPrefix(id) + "poster.jpg" }

func (t *Thumbnailer) Spec(maxAttempts int) jobs.Spec {
	return jobs.Spec{Name: "thumbnailer", MaxAttempts: maxAttempts, OutputPrefix: OutputPrefix, Work: t.Work, Failure: Failure}
}

// Work extracts the poster frame with ffmpeg and encodes it as JPEG with Go, so the quality is exact.
func (t *Thumbnailer) Work(ctx context.Context, job jobs.Job) (jobs.Result, error) {
	dir, err := os.MkdirTemp(t.WorkDir, "thumbnail-")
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
	frame := filepath.Join(dir, "frame.png")
	// The timeout starts once a bulkhead slot is held: waiting for a slot does not count against it.
	if err := t.Limiter.Do(ctx, func() error {
		frameCtx, cancel := context.WithTimeoutCause(ctx, t.Timeout, fmt.Errorf("thumbnail timed out after %s", t.Timeout))
		defer cancel()
		return ffmpeg.ExtractFrame(frameCtx, src, frame, ffmpeg.PosterTime(probe.DurationSeconds), MaxWidth)
	}); err != nil {
		return jobs.Result{}, fmt.Errorf("thumbnail: %w", err)
	}
	poster := filepath.Join(dir, "poster.jpg")
	w, h, err := encodeJPEG(frame, poster)
	if err != nil {
		return jobs.Result{}, err
	}
	if err := t.Media.UploadFile(ctx, poster, PosterKey(job.VideoID), "image/jpeg"); err != nil {
		return jobs.Result{}, err
	}
	return jobs.Result{Topic: topic.ThumbnailGenerated, Message: &mediaprocessingv1.ThumbnailGenerated{
		VideoId: job.VideoID.String(), VideoVersion: job.VideoVersion, ThumbnailKey: PosterKey(job.VideoID),
		Width: int32(w), Height: int32(h)}}, nil
}

// Failure builds ThumbnailFailed. ThumbnailFailed has no attempts field.
func Failure(job jobs.Job, reason commonv1.FailureReason, detail string, _ int) jobs.Result {
	return jobs.Result{Topic: topic.ThumbnailFailed, Message: &mediaprocessingv1.ThumbnailFailed{
		VideoId: job.VideoID.String(), VideoVersion: job.VideoVersion, Reason: reason, Detail: detail}}
}

func encodeJPEG(srcPNG, dst string) (int, int, error) {
	in, err := os.Open(srcPNG)
	if err != nil {
		return 0, 0, err
	}
	defer in.Close()
	img, err := png.Decode(in)
	if err != nil {
		return 0, 0, fmt.Errorf("thumbnail: decode frame: %w", err)
	}
	out, err := os.Create(dst)
	if err != nil {
		return 0, 0, err
	}
	if err := jpeg.Encode(out, img, &jpeg.Options{Quality: JPEGQuality}); err != nil {
		out.Close()
		return 0, 0, err
	}
	return img.Bounds().Dx(), img.Bounds().Dy(), out.Close()
}

// Deployable is the thumbnailer binary's configuration.
func Deployable() app.Deployable {
	return app.Deployable{Name: "thumbnailer", Spec: func(d app.Deps) jobs.Spec {
		t := &Thumbnailer{Uploads: d.Uploads, Media: d.Media, Limiter: d.Limiter, WorkDir: d.Config.WorkDir,
			Timeout: d.Config.ThumbnailTimeout}
		return t.Spec(d.Config.MaxAttempts)
	}}
}
