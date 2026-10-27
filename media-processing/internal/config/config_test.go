package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestDefaultsPointAtTheLocalStack(t *testing.T) {
	c, err := Load(env(nil))
	require.NoError(t, err)

	require.Equal(t, []string{"localhost:29092"}, c.KafkaBrokers)
	require.Equal(t, "postgres://media:media@localhost:15432/media?sslmode=disable", c.DatabaseURL)
	require.Equal(t, "http://localhost:8333", c.S3Endpoint)
	require.Equal(t, "us-east-1", c.S3Region)
	require.Equal(t, "devaccesskey", c.S3AccessKey)
	require.Equal(t, "devsecretkey", c.S3SecretKey)
	require.Equal(t, "uploads", c.UploadsBucket)
	require.Equal(t, "media", c.MediaBucket)
	require.Equal(t, 1, c.FFmpegConcurrency)
	require.Equal(t, 3, c.MaxAttempts)
	require.Equal(t, 10*time.Minute, c.TranscodeMinTimeout)
	require.Equal(t, 3.0, c.TranscodeTimeoutFactor)
	require.Equal(t, 2*time.Minute, c.ThumbnailTimeout)
	require.Equal(t, ":8080", c.HTTPAddr)
	require.NotEmpty(t, c.WorkDir)
}

func TestOverrides(t *testing.T) {
	c, err := Load(env(map[string]string{
		"KAFKA_BROKERS": "kafka:9092, other:9092", "FFMPEG_CONCURRENCY": "2", "MAX_ATTEMPTS": "4",
		"TRANSCODE_MIN_TIMEOUT": "1m", "TRANSCODE_TIMEOUT_FACTOR": "1.5", "THUMBNAIL_TIMEOUT": "30s",
		"WORK_DIR": "/work",
	}))
	require.NoError(t, err)

	require.Equal(t, []string{"kafka:9092", "other:9092"}, c.KafkaBrokers)
	require.Equal(t, 2, c.FFmpegConcurrency)
	require.Equal(t, 4, c.MaxAttempts)
	require.Equal(t, time.Minute, c.TranscodeMinTimeout)
	require.Equal(t, 1.5, c.TranscodeTimeoutFactor)
	require.Equal(t, 30*time.Second, c.ThumbnailTimeout)
	require.Equal(t, "/work", c.WorkDir)
}

func TestInvalidValuesAreErrors(t *testing.T) {
	for k, v := range map[string]string{
		"FFMPEG_CONCURRENCY": "0", "MAX_ATTEMPTS": "x", "TRANSCODE_MIN_TIMEOUT": "soon", "TRANSCODE_TIMEOUT_FACTOR": "-1",
	} {
		_, err := Load(env(map[string]string{k: v}))
		require.Error(t, err, k)
	}
}

func TestMaxAttemptsAboveTheConsumersDeliveriesIsRejected(t *testing.T) {
	_, err := Load(env(map[string]string{"MAX_ATTEMPTS": "5"}))
	require.ErrorContains(t, err, "MAX_ATTEMPTS")
}
