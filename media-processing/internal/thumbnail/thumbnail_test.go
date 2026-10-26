package thumbnail

import (
	"context"
	"image/jpeg"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	commonv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/common/v1"
	mediaprocessingv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/mediaprocessing/v1"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/ffmpeg"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/jobs"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/storage"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/topic"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) { testenv.Main(m) }

func newThumbnailer(t *testing.T) *Thumbnailer {
	t.Helper()
	testenv.CreateBuckets(t)
	c := storage.New(storage.Config{Endpoint: testenv.S3Endpoint(t), Region: "us-east-1",
		AccessKey: testenv.AccessKey, SecretKey: testenv.SecretKey}, breaker.New("storage", breaker.DefaultConfig(), slog.Default()))
	return &Thumbnailer{Uploads: c.Bucket(testenv.UploadsBucket), Media: c.Bucket(testenv.MediaBucket),
		Limiter: ffmpeg.NewLimiter(1), WorkDir: t.TempDir(), Timeout: 2 * time.Minute}
}

func uploadSource(t *testing.T, id uuid.UUID, path string) string {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	key := id.String() + "/source"
	_, err = testenv.S3(t).PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String(testenv.UploadsBucket), Key: aws.String(key), Body: f})
	require.NoError(t, err)
	return key
}

func posterSize(t *testing.T, id uuid.UUID) (int, int, string) {
	t.Helper()
	out, err := testenv.S3(t).GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String(testenv.MediaBucket), Key: aws.String(PosterKey(id))})
	require.NoError(t, err)
	defer out.Body.Close()
	img, err := jpeg.Decode(out.Body)
	require.NoError(t, err)
	return img.Bounds().Dx(), img.Bounds().Dy(), aws.ToString(out.ContentType)
}

func TestWorkUploadsAJPEGPosterScaledTo1280(t *testing.T) {
	th := newThumbnailer(t)
	id := uuid.New()
	src := testenv.MakeVideo(t, t.TempDir(), testenv.VideoSpec{Seconds: 5, Width: 1920, Height: 1080})

	res, err := th.Work(context.Background(), jobs.Job{VideoID: id, VideoVersion: 2, SourceKey: uploadSource(t, id, src)})

	require.NoError(t, err)
	require.Equal(t, topic.ThumbnailGenerated, res.Topic)
	got := res.Message.(*mediaprocessingv1.ThumbnailGenerated)
	require.Equal(t, id.String()+"/thumbnails/poster.jpg", got.ThumbnailKey)
	require.Equal(t, int32(1280), got.Width)
	require.Equal(t, int32(720), got.Height)
	w, h, ct := posterSize(t, id)
	require.Equal(t, 1280, w)
	require.Equal(t, 720, h)
	require.Equal(t, "image/jpeg", ct)
}

func TestASmallSourceKeepsItsSize(t *testing.T) {
	th := newThumbnailer(t)
	id := uuid.New()
	src := testenv.MakeVideo(t, t.TempDir(), testenv.VideoSpec{Seconds: 0.5, Width: 320, Height: 240})

	res, err := th.Work(context.Background(), jobs.Job{VideoID: id, SourceKey: uploadSource(t, id, src)})

	require.NoError(t, err)
	got := res.Message.(*mediaprocessingv1.ThumbnailGenerated)
	require.Equal(t, int32(320), got.Width)
	require.Equal(t, int32(240), got.Height)
}

func TestANonVideoIsInvalidInput(t *testing.T) {
	th := newThumbnailer(t)
	id := uuid.New()
	path := t.TempDir() + "/notes.txt"
	require.NoError(t, os.WriteFile(path, []byte("not a video"), 0o644))

	_, err := th.Work(context.Background(), jobs.Job{VideoID: id, SourceKey: uploadSource(t, id, path)})

	var input *jobs.InputError
	require.ErrorAs(t, err, &input)
	require.Equal(t, commonv1.FailureReason_FAILURE_REASON_INVALID_INPUT, input.Reason)
}

func TestFailureBuildsThumbnailFailed(t *testing.T) {
	id := uuid.New()
	res := Failure(jobs.Job{VideoID: id, VideoVersion: 4}, commonv1.FailureReason_FAILURE_REASON_PROCESSING_ERROR, "x", 1)

	require.Equal(t, topic.ThumbnailFailed, res.Topic)
	got := res.Message.(*mediaprocessingv1.ThumbnailFailed)
	require.Equal(t, id.String(), got.VideoId)
	require.Equal(t, int64(4), got.VideoVersion)
	require.Equal(t, "x", got.Detail)
}
