package storage

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) { testenv.Main(m) }

func newBucket(t *testing.T, name string) (*Bucket, *breaker.Breaker) {
	t.Helper()
	testenv.CreateBuckets(t)
	b := breaker.New("storage", breaker.DefaultConfig(), slog.Default())
	c := New(Config{Endpoint: testenv.S3Endpoint(t), Region: "us-east-1",
		AccessKey: testenv.AccessKey, SecretKey: testenv.SecretKey}, b)
	return c.Bucket(name), b
}

func put(t *testing.T, bucket, key, body string) {
	t.Helper()
	_, err := testenv.S3(t).PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader(body)})
	require.NoError(t, err)
}

func get(t *testing.T, bucket, key string) (string, string, bool) {
	t.Helper()
	out, err := testenv.S3(t).GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		return "", "", false
	}
	defer out.Body.Close()
	b, err := io.ReadAll(out.Body)
	require.NoError(t, err)
	return string(b), aws.ToString(out.ContentType), true
}

func TestDownloadWritesTheObjectToAFile(t *testing.T) {
	uploads, _ := newBucket(t, testenv.UploadsBucket)
	key := uuid.NewString() + "/source"
	put(t, testenv.UploadsBucket, key, "video bytes")
	path := filepath.Join(t.TempDir(), "source")

	require.NoError(t, uploads.Download(context.Background(), key, path))

	b, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "video bytes", string(b))
}

func TestDownloadingAMissingKeyIsNotFoundAndNotABreakerFailure(t *testing.T) {
	uploads, b := newBucket(t, testenv.UploadsBucket)

	for i := 0; i < 15; i++ {
		err := uploads.Download(context.Background(), uuid.NewString()+"/source", filepath.Join(t.TempDir(), "x"))
		require.True(t, errors.Is(err, ErrNotFound), "got %v", err)
	}

	require.Equal(t, "closed", strings.ToLower(b.State().String()))
}

func TestUploadDirKeepsTheLayoutAndSetsContentTypes(t *testing.T) {
	media, _ := newBucket(t, testenv.MediaBucket)
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "360p"), 0o755))
	for name, body := range map[string]string{
		"master.m3u8": "#EXTM3U", "360p/index.m3u8": "#EXTM3U", "360p/init.mp4": "init", "360p/seg_00001.m4s": "seg",
	} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644))
	}
	prefix := uuid.NewString() + "/hls/"

	require.NoError(t, media.UploadDir(context.Background(), dir, prefix))

	for key, want := range map[string][2]string{
		"master.m3u8":        {"#EXTM3U", "application/vnd.apple.mpegurl"},
		"360p/index.m3u8":    {"#EXTM3U", "application/vnd.apple.mpegurl"},
		"360p/init.mp4":      {"init", "video/mp4"},
		"360p/seg_00001.m4s": {"seg", "video/iso.segment"},
	} {
		body, ct, ok := get(t, testenv.MediaBucket, prefix+key)
		require.True(t, ok, key)
		require.Equal(t, want[0], body, key)
		require.Equal(t, want[1], ct, key)
	}
}

func TestDeletePrefixRemovesOnlyThatPrefix(t *testing.T) {
	media, _ := newBucket(t, testenv.MediaBucket)
	id := uuid.NewString()
	put(t, testenv.MediaBucket, id+"/hls/master.m3u8", "x")
	put(t, testenv.MediaBucket, id+"/hls/360p/seg_00001.m4s", "x")
	put(t, testenv.MediaBucket, id+"/thumbnails/poster.jpg", "x")

	require.NoError(t, media.DeletePrefix(context.Background(), id+"/hls/"))
	require.NoError(t, media.DeletePrefix(context.Background(), id+"/hls/")) // again: nothing to delete

	_, _, ok := get(t, testenv.MediaBucket, id+"/hls/master.m3u8")
	require.False(t, ok)
	_, _, ok = get(t, testenv.MediaBucket, id+"/hls/360p/seg_00001.m4s")
	require.False(t, ok)
	_, _, ok = get(t, testenv.MediaBucket, id+"/thumbnails/poster.jpg")
	require.True(t, ok)
}

func TestContentTypes(t *testing.T) {
	require.Equal(t, "image/jpeg", ContentType("poster.jpg"))
	require.Equal(t, "application/octet-stream", ContentType("x.bin"))
}
