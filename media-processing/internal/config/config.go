// Package config reads the deployables' settings from the environment. The defaults match the local
// compose stack's host ports (Kafka 29092, Postgres 15432, SeaweedFS 8333).
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// maxAttemptsLimit is the most attempts the consumer's delivery limit leaves room for (ADR-0086).
const maxAttemptsLimit = 4

// Config holds every setting. Durations use Go syntax ("10m", "30s").
type Config struct {
	KafkaBrokers           []string      // KAFKA_BROKERS, comma-separated
	DatabaseURL            string        // DATABASE_URL
	S3Endpoint             string        // S3_ENDPOINT
	S3Region               string        // S3_REGION
	S3AccessKey            string        // S3_ACCESS_KEY
	S3SecretKey            string        // S3_SECRET_KEY
	UploadsBucket          string        // UPLOADS_BUCKET
	MediaBucket            string        // MEDIA_BUCKET
	FFmpegConcurrency      int           // FFMPEG_CONCURRENCY: the bulkhead (ADR-0105)
	MaxAttempts            int           // MAX_ATTEMPTS (ADR-0095)
	TranscodeMinTimeout    time.Duration // TRANSCODE_MIN_TIMEOUT (ADR-0095)
	TranscodeTimeoutFactor float64       // TRANSCODE_TIMEOUT_FACTOR × source duration (ADR-0095)
	ThumbnailTimeout       time.Duration // THUMBNAIL_TIMEOUT (spec §5.4)
	WorkDir                string        // WORK_DIR: temporary files
	HTTPAddr               string        // HTTP_ADDR: /healthz
}

// Load reads the configuration through getenv (os.Getenv in main).
func Load(getenv func(string) string) (Config, error) {
	get := func(key, def string) string {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
		return def
	}
	var errs []string
	positiveInt := func(key, def string) int {
		n, err := strconv.Atoi(get(key, def))
		if err != nil || n < 1 {
			errs = append(errs, fmt.Sprintf("%s must be a positive integer", key))
		}
		return n
	}
	duration := func(key, def string) time.Duration {
		d, err := time.ParseDuration(get(key, def))
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Sprintf("%s must be a positive duration", key))
		}
		return d
	}
	var brokers []string
	for _, b := range strings.Split(get("KAFKA_BROKERS", "localhost:29092"), ",") {
		if b = strings.TrimSpace(b); b != "" {
			brokers = append(brokers, b)
		}
	}
	factor, err := strconv.ParseFloat(get("TRANSCODE_TIMEOUT_FACTOR", "3"), 64)
	if err != nil || factor <= 0 {
		errs = append(errs, "TRANSCODE_TIMEOUT_FACTOR must be a positive number")
	}
	c := Config{
		KafkaBrokers:           brokers,
		DatabaseURL:            get("DATABASE_URL", "postgres://media:media@localhost:15432/media?sslmode=disable"),
		S3Endpoint:             get("S3_ENDPOINT", "http://localhost:8333"),
		S3Region:               get("S3_REGION", "us-east-1"),
		S3AccessKey:            get("S3_ACCESS_KEY", "devaccesskey"),
		S3SecretKey:            get("S3_SECRET_KEY", "devsecretkey"),
		UploadsBucket:          get("UPLOADS_BUCKET", "uploads"),
		MediaBucket:            get("MEDIA_BUCKET", "media"),
		FFmpegConcurrency:      positiveInt("FFMPEG_CONCURRENCY", "1"),
		MaxAttempts:            positiveInt("MAX_ATTEMPTS", "3"),
		TranscodeMinTimeout:    duration("TRANSCODE_MIN_TIMEOUT", "10m"),
		TranscodeTimeoutFactor: factor,
		ThumbnailTimeout:       duration("THUMBNAIL_TIMEOUT", "2m"),
		WorkDir:                get("WORK_DIR", os.TempDir()),
		HTTPAddr:               get("HTTP_ADDR", ":8080"),
	}
	if c.MaxAttempts > maxAttemptsLimit {
		errs = append(errs, fmt.Sprintf("MAX_ATTEMPTS must be at most %d: the consumer delivers a record at most %d times and ATTEMPTS_EXHAUSTED is published on delivery MAX_ATTEMPTS+1 (ADR-0086)",
			maxAttemptsLimit, maxAttemptsLimit+1))
	}
	if len(brokers) == 0 {
		errs = append(errs, "KAFKA_BROKERS must list at least one broker")
	}
	if len(errs) > 0 {
		return Config{}, fmt.Errorf("config: %s", strings.Join(errs, "; "))
	}
	return c, nil
}
