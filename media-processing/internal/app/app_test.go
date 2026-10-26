package app_test

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	commonv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/common/v1"
	mediaprocessingv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/mediaprocessing/v1"
	videov1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/video/v1"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/app"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/config"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/thumbnail"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/topic"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/transcode"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestMain(m *testing.M) { testenv.Main(m) }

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

func mediaCount(t *testing.T, prefix string) int {
	t.Helper()
	out, err := testenv.S3(t).ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{
		Bucket: aws.String(testenv.MediaBucket), Prefix: aws.String(prefix)})
	require.NoError(t, err)
	return len(out.Contents)
}

func one[T proto.Message](t *testing.T, topicName, key string, msg T) T {
	t.Helper()
	recs := testenv.ReadUntil(t, topicName, key, 1, 3*time.Minute)
	require.Len(t, recs, 1, "no %s for %s", topicName, key)
	require.NoError(t, proto.Unmarshal(recs[0].Value, msg))
	return msg
}

// Both deployables run against real Postgres, Kafka and SeaweedFS, as in compose.
func TestThePipelineEndToEnd(t *testing.T) {
	testenv.RequireFFmpeg(t)
	testenv.CreatePipelineTopics(t)
	testenv.CreateBuckets(t)
	cfg := config.Config{
		KafkaBrokers: []string{testenv.Brokers(t)}, DatabaseURL: testenv.DatabaseURL(t),
		S3Endpoint: testenv.S3Endpoint(t), S3Region: "us-east-1", S3AccessKey: testenv.AccessKey, S3SecretKey: testenv.SecretKey,
		UploadsBucket: testenv.UploadsBucket, MediaBucket: testenv.MediaBucket,
		FFmpegConcurrency: 1, MaxAttempts: 3, TranscodeMinTimeout: 5 * time.Minute, TranscodeTimeoutFactor: 3,
		ThumbnailTimeout: time.Minute, WorkDir: t.TempDir(), HTTPAddr: "127.0.0.1:0",
	}
	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, 2)
	for _, d := range []app.Deployable{transcode.Deployable(), thumbnail.Deployable()} {
		go func() { errs <- app.Run(ctx, cfg, d, slog.Default()) }()
	}
	defer func() {
		cancel()
		for i := 0; i < 2; i++ {
			select {
			case err := <-errs:
				require.NoError(t, err)
			case <-time.After(60 * time.Second):
				t.Fatal("a deployable did not stop")
			}
		}
	}()

	t.Run("a video is transcoded and gets a poster, then deletion removes both", func(t *testing.T) {
		id := uuid.New()
		src := testenv.MakeVideo(t, t.TempDir(), testenv.VideoSpec{Seconds: 8, Width: 1280, Height: 720, Audio: true})
		testenv.Publish(t, topic.VideoUploaded, id.String(), &videov1.VideoUploaded{
			Video: &videov1.Video{VideoId: id.String(), Version: 2}, SourceKey: uploadSource(t, id, src)})

		done := one(t, topic.TranscodingCompleted, id.String(), &mediaprocessingv1.TranscodingCompleted{})
		require.Equal(t, int64(2), done.VideoVersion)
		require.Len(t, done.Renditions, 2)
		poster := one(t, topic.ThumbnailGenerated, id.String(), &mediaprocessingv1.ThumbnailGenerated{})
		require.Equal(t, int32(1280), poster.Width)
		require.Positive(t, mediaCount(t, id.String()+"/hls/"))
		require.Equal(t, 1, mediaCount(t, id.String()+"/thumbnails/"))

		testenv.Publish(t, topic.VideoDeleted, id.String(), &videov1.VideoDeleted{
			Video: &videov1.Video{VideoId: id.String(), Version: 3}})

		require.Eventually(t, func() bool { return mediaCount(t, id.String()+"/") == 0 }, time.Minute, 500*time.Millisecond)
	})

	t.Run("a non-video fails both deployables with INVALID_INPUT", func(t *testing.T) {
		id := uuid.New()
		path := t.TempDir() + "/notes.txt"
		require.NoError(t, os.WriteFile(path, []byte("not a video"), 0o644))
		testenv.Publish(t, topic.VideoUploaded, id.String(), &videov1.VideoUploaded{
			Video: &videov1.Video{VideoId: id.String(), Version: 2}, SourceKey: uploadSource(t, id, path)})

		tf := one(t, topic.TranscodingFailed, id.String(), &mediaprocessingv1.TranscodingFailed{})
		require.Equal(t, commonv1.FailureReason_FAILURE_REASON_INVALID_INPUT, tf.Reason)
		thf := one(t, topic.ThumbnailFailed, id.String(), &mediaprocessingv1.ThumbnailFailed{})
		require.Equal(t, commonv1.FailureReason_FAILURE_REASON_INVALID_INPUT, thf.Reason)
	})
}
