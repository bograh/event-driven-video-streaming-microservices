package transcode

import (
	"context"
	"log/slog"
	"os"
	"strings"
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

func newTranscoder(t *testing.T) *Transcoder {
	t.Helper()
	testenv.CreateBuckets(t)
	c := storage.New(storage.Config{Endpoint: testenv.S3Endpoint(t), Region: "us-east-1",
		AccessKey: testenv.AccessKey, SecretKey: testenv.SecretKey}, breaker.New("storage", breaker.DefaultConfig(), slog.Default()))
	return &Transcoder{Uploads: c.Bucket(testenv.UploadsBucket), Media: c.Bucket(testenv.MediaBucket),
		Limiter: ffmpeg.NewLimiter(1), WorkDir: t.TempDir(), MinTimeout: 10 * time.Minute, TimeoutFactor: 3}
}

// uploadSource puts the file at path into the uploads bucket as the video's source.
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

func mediaKeys(t *testing.T, prefix string) []string {
	t.Helper()
	out, err := testenv.S3(t).ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{
		Bucket: aws.String(testenv.MediaBucket), Prefix: aws.String(prefix)})
	require.NoError(t, err)
	var keys []string
	for _, o := range out.Contents {
		keys = append(keys, aws.ToString(o.Key))
	}
	return keys
}

func TestTimeoutIsTheLargerOfTheMinimumAndThreeTimesTheDuration(t *testing.T) {
	tr := &Transcoder{MinTimeout: 10 * time.Minute, TimeoutFactor: 3}
	require.Equal(t, 10*time.Minute, tr.Timeout(60))
	require.Equal(t, 30*time.Minute, tr.Timeout(600))
}

func TestWorkUploadsTheLadderAndReportsIt(t *testing.T) {
	tr := newTranscoder(t)
	id := uuid.New()
	src := testenv.MakeVideo(t, t.TempDir(), testenv.VideoSpec{Seconds: 8, Width: 1280, Height: 720, Audio: true})
	job := jobs.Job{VideoID: id, VideoVersion: 2, SourceKey: uploadSource(t, id, src), Attempts: 1}

	res, err := tr.Work(context.Background(), job)

	require.NoError(t, err)
	require.Equal(t, topic.TranscodingCompleted, res.Topic)
	got := res.Message.(*mediaprocessingv1.TranscodingCompleted)
	require.Equal(t, id.String(), got.VideoId)
	require.Equal(t, int64(2), got.VideoVersion)
	require.Equal(t, id.String()+"/hls/master.m3u8", got.MasterPlaylistKey)
	require.InDelta(t, 8.0, got.DurationSeconds, 0.3)
	require.Len(t, got.Renditions, 2)
	require.Equal(t, "360p", got.Renditions[0].Name)
	require.Equal(t, int32(640), got.Renditions[0].Width)
	require.Equal(t, int32(856_000+128_000), got.Renditions[0].BandwidthBps)
	require.Equal(t, "720p", got.Renditions[1].Name)
	keys := mediaKeys(t, id.String()+"/hls/")
	require.Contains(t, keys, id.String()+"/hls/master.m3u8")
	require.Contains(t, keys, id.String()+"/hls/360p/index.m3u8")
	require.Contains(t, keys, id.String()+"/hls/720p/index.m3u8")
	segments := 0
	for _, k := range keys {
		if strings.HasSuffix(k, ".m4s") {
			segments++
		}
	}
	require.GreaterOrEqual(t, segments, 4)
}

func TestANonVideoIsInvalidInput(t *testing.T) {
	tr := newTranscoder(t)
	id := uuid.New()
	path := t.TempDir() + "/notes.txt"
	require.NoError(t, os.WriteFile(path, []byte("not a video"), 0o644))

	_, err := tr.Work(context.Background(), jobs.Job{VideoID: id, SourceKey: uploadSource(t, id, path)})

	var input *jobs.InputError
	require.ErrorAs(t, err, &input)
	require.Equal(t, commonv1.FailureReason_FAILURE_REASON_INVALID_INPUT, input.Reason)
}

func TestAMissingSourceIsInvalidInput(t *testing.T) {
	tr := newTranscoder(t)
	id := uuid.New()

	_, err := tr.Work(context.Background(), jobs.Job{VideoID: id, SourceKey: id.String() + "/source"})

	var input *jobs.InputError
	require.ErrorAs(t, err, &input)
	require.Equal(t, commonv1.FailureReason_FAILURE_REASON_INVALID_INPUT, input.Reason)
}

func TestAnEncoderTimeoutIsATransientError(t *testing.T) {
	tr := newTranscoder(t)
	tr.MinTimeout, tr.TimeoutFactor = 200*time.Millisecond, 0.001
	id := uuid.New()
	src := testenv.MakeVideo(t, t.TempDir(), testenv.VideoSpec{Seconds: 30, Width: 1920, Height: 1080})

	_, err := tr.Work(context.Background(), jobs.Job{VideoID: id, SourceKey: uploadSource(t, id, src)})

	require.Error(t, err)
	var input *jobs.InputError
	require.NotErrorAs(t, err, &input)
	require.Contains(t, err.Error(), "timed out")
}

func TestFailureBuildsTranscodingFailed(t *testing.T) {
	id := uuid.New()
	res := Failure(jobs.Job{VideoID: id, VideoVersion: 4}, commonv1.FailureReason_FAILURE_REASON_ATTEMPTS_EXHAUSTED, "gave up", 3)

	require.Equal(t, topic.TranscodingFailed, res.Topic)
	got := res.Message.(*mediaprocessingv1.TranscodingFailed)
	require.Equal(t, id.String(), got.VideoId)
	require.Equal(t, int64(4), got.VideoVersion)
	require.Equal(t, int32(3), got.Attempts)
	require.Equal(t, "gave up", got.Detail)
}
