# Phase 1c — Media Processing Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build Media Processing (spec `docs/superpowers/specs/2026-10-23-phase-1-video-pipeline-design.md` §5): one Go module with the `transcoder` and `thumbnailer` binaries. They turn each `VideoUploaded` into an HLS ladder or a poster JPEG, publish their results through the outbox, and clean up when a video is deleted.

**Architecture:**
* `media-processing/` is one Go module. Shared code lives in `internal/`:
  * `config`, `db` (a schema per deployable through `search_path`), `storage` (S3 behind a breaker), `ffmpeg` (CLI runner, probe, ladder, HLS, frame), `jobs` (the generic job runner, deletion handling and the tombstone purge), `telemetry`, and `app` (the wiring);
  * the work functions live in `transcode` and `thumbnail`.
* Each binary runs two consumers:
  * `<name>` on `video.video-uploaded.v1`;
  * `<name>-cleanup` on `video.video-deleted.v1`.

  It also runs its outbox, the tombstone purge and a `/healthz` endpoint.

**Tech Stack:**
* Go 1.26, franz-go 1.22.2 through `libs/go/messaging`, pgx 5.11.0 and goose 3.29.0.
* aws-sdk-go-v2 (`service/s3` 1.114.5).
* The OTel SDK 1.47.0 with the OTLP HTTP exporters.
* FFmpeg CLI (`ffprobe`, `ffmpeg`).
* testcontainers-go 0.44.0 (Postgres 18.6, Kafka 4.4.0, SeaweedFS 4.48).

## Global Constraints

* Module `github.com/bograh/event-driven-video-streaming-microservices/media-processing`, `go 1.26.0`. It uses the contracts and messaging modules through `replace` directives (`../contracts/go`, `../libs/go/messaging`).
* Deployables `transcoder` and `thumbnailer`. Each one's Postgres schema, consumer group and outbox `producer` name equal its name. Its cleanup group is `<name>-cleanup`.
* Database `media`, user `media`, password `media`. Each deployable creates its schema if it is missing, then connects with `search_path=<name>`. Its goose migrations, its goose history and the messaging library's tables all live in that schema (spec §5.2).
* Tables per schema:
  * `jobs(video_id uuid pk, video_version bigint, source_key text, attempts int, status RUNNING|SUCCEEDED|FAILED, last_error text, created_at, updated_at)`;
  * `tombstones(video_id uuid pk, deleted_at timestamptz)`, purged daily (first after 1 min) after **35 days** (ADR-0096).
* Buckets: `uploads` holds sources at the event's `source_key` (`{id}/source`). `media` holds outputs:
  * `{id}/hls/master.m3u8`, plus per rendition `{id}/hls/{name}/…` (playlists, init segment, media segments);
  * `{id}/thumbnails/poster.jpg`.
* S3 client: path-style addressing, checksum calculation and validation `WHEN_REQUIRED`. Every S3 call goes through `breaker.Breaker` (`breaker.DefaultConfig()`), and S3 4xx answers are **not** breaker failures. Both consumers call `PauseWhileOpen(storageBreaker)`.
* Attempts (ADR-0095):
  * The attempt counter is committed before work starts.
  * At most **3** attempts. At the 4th delivery, the job becomes FAILED with `ATTEMPTS_EXHAUSTED`.
  * Transcode timeout `max(10 min, 3 × duration)`. Thumbnail timeout **2 min**.
* Input faults are published immediately and never retried: a missing source, an `ffprobe` failure or no video stream → `INVALID_INPUT`; a video stream with an unknown codec or zero size → `UNSUPPORTED_FORMAT`. FFmpeg errors and timeouts are transient: the handler returns an error, and the consumer retries.
* HLS (ADR-0045, ADR-0098):
  * fMP4 segments of 6 s, keyframes every 2 s with scene-cut keyframes off, a VOD playlist with relative URIs.
  * H.264 High, preset `veryfast`, `yuv420p`.
  * The ladder:

    | Rendition | Video | Max rate |
    |---|---|---|
    | 360p | 800k | 856k |
    | 720p | 2,800k | 2,996k |
    | 1080p | 5,000k | 5,350k |

    The buffer is 2 × max rate. The ladder is capped at the source height. A source below 360p gets one rendition at its own (even) size with the 360p bitrates.
  * Audio, when the source has it: AAC-LC 128k, stereo, 48 kHz, in every rendition.
  * A rendition's `bandwidth_bps` is its max rate plus 128,000 when it has audio.
* Thumbnail (ADR-0099):
  * One frame at 10 % of the duration, but no earlier than 1 s (0 s if the source is shorter than 1 s).
  * Scaled to at most 1280 px wide, never upscaled, aspect kept.
  * JPEG quality 85, encoded by Go's `image/jpeg` from a PNG frame.
* FFmpeg runs through `exec.CommandContext`: cancelling the context kills it. A bulkhead (`FFMPEG_CONCURRENCY`, default 1) limits concurrent `ffmpeg` processes (ADR-0105).
* Deletion (spec §5.5):
  1. Insert the tombstone.
  2. Cancel any job running in this process for that video, with cause `jobs.ErrDeleted`.
  3. Delete this deployable's own prefix (`{id}/hls/` or `{id}/thumbnails/`).

  Before publishing, a job checks for a tombstone. If it finds one, it deletes its prefix and publishes nothing.
* Topics: `video.video-uploaded.v1`, `video.video-deleted.v1`, `media-processing.transcoding-completed.v1`, `media-processing.transcoding-failed.v1`, `media-processing.thumbnail-generated.v1`, `media-processing.thumbnail-failed.v1`. All of them, with each group's `.dlt` and `.redrive`, are already in `deploy/compose/kafka/topics.conf`.
* Consumers start at the earliest offset, which is franz-go's default (ADR-0107).
* Configuration comes from environment variables, with local-stack defaults (Task 1).
* Logs are JSON through `log/slog`. Never stage or commit anything under `.superpowers/`.

### Details this plan fixes (within the spec, no ADR needed)

* **`UNSUPPORTED_FORMAT`:** `ffprobe` succeeds, but the video stream's codec is empty or `unknown`, or its size is 0.
* **Missing source:** a source missing from `uploads` is `INVALID_INPUT`.
* **Rotation:** a rotated source (±90°) has its width and height swapped before the ladder is chosen, because ffmpeg auto-rotates.
* **Rendition sizes:** a rendition's width is computed by us as `srcW × h / srcH` rounded down to an even number, and passed to ffmpeg explicitly, so the reported sizes are exact.
* **Download vs breaker:** the download's `GetObject` call runs inside the breaker, and the body is copied outside it. Otherwise a large file would count as a slow call.
* **Revokes cost an attempt:** a revoke or shutdown during work kills ffmpeg and counts as a used attempt.
* **Health:** each binary serves `GET /healthz` on `HTTP_ADDR` (default `:8080`) for compose health checks.
* **Telemetry:** OTel export is on only when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. The W3C propagator is always set, so `traceparent` flows through the outbox (ADR-0068).
* **CI:** the CI workflow installs `ffmpeg` with apt. Locally, `ffmpeg` and `ffprobe` must be on `PATH`.

### Building and running tests

From `media-processing/`: `go test -race -count=1 -p 1 ./...` (Docker running, `ffmpeg` installed). One package: `go test -race -count=1 ./internal/jobs/`. One test: add `-run TestName`. Run `go vet ./...` and `gofmt -l .` before every commit.

## File structure

```
media-processing/
  go.mod, go.sum, Dockerfile, README.md
  cmd/transcoder/main.go, cmd/thumbnailer/main.go
  internal/config/      config.go (+ test)
  internal/db/          db.go, migrations/00001_jobs.sql (+ test)
  internal/storage/     storage.go (+ test)
  internal/ffmpeg/      run.go, limiter.go, probe.go, ladder.go, hls.go, frame.go (+ tests)
  internal/jobs/        store.go, registry.go, runner.go, purge.go (+ tests)
  internal/transcode/   transcode.go (+ test)
  internal/thumbnail/   thumbnail.go (+ test)
  internal/telemetry/   telemetry.go
  internal/app/         app.go (+ end-to-end test)
  internal/testenv/     testenv.go — containers, topics, buckets, events and test videos for tests only
.github/workflows/media-processing.yml
```

---

### Task 1: Module, configuration, database bootstrap, test environment and CI

**Files:**
- Create: `media-processing/go.mod` (and `go.sum` via `go mod tidy`)
- Create: `media-processing/internal/config/config.go`, `config_test.go`
- Create: `media-processing/internal/db/db.go`, `db_test.go`, `migrations/00001_jobs.sql`
- Create: `media-processing/internal/testenv/testenv.go`
- Create: `.github/workflows/media-processing.yml`

**Interfaces:**
- Produces:
  * `config.Config` and `config.Load(getenv func(string) string) (config.Config, error)`
  * `db.Open(ctx, databaseURL, schema string) (*pgxpool.Pool, error)`, which creates the schema, runs the service migrations and then `schema.Migrate`
  * `testenv`:
    * `Main(m)` and `DatabaseURL(t)`, which returns the URL of a fresh, empty database
    * `Brokers(t)` and `Client(t, opts...)`
    * `S3Endpoint(t)`, `S3(t) *s3.Client` and `CreateBuckets(t)`
    * `CreatePipelineTopics(t)`, which creates every topic in `topics.conf`
    * `Publish(t, topic, key string, msg proto.Message) uuid.UUID`
    * `ReadUntil(t, topic, key string, want int, timeout) []*kgo.Record`
    * `MakeVideo(t, dir string, v VideoSpec) string`
    * `RequireFFmpeg(t)`

- [ ] **Step 1: Create the module**

`media-processing/go.mod`:

```
module github.com/bograh/event-driven-video-streaming-microservices/media-processing

go 1.26.0

require (
	github.com/aws/aws-sdk-go-v2 v1.47.4
	github.com/aws/aws-sdk-go-v2/credentials v1.20.10
	github.com/aws/aws-sdk-go-v2/service/s3 v1.114.5
	github.com/aws/smithy-go v1.28.6
	github.com/bograh/event-driven-video-streaming-microservices/contracts/go v0.0.0
	github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging v0.0.0
	github.com/google/uuid v1.6.0
	github.com/jackc/pgx/v5 v5.11.0
	github.com/pressly/goose/v3 v3.29.0
	github.com/stretchr/testify v1.12.1
	github.com/testcontainers/testcontainers-go v0.44.0
	github.com/testcontainers/testcontainers-go/modules/postgres v0.44.0
	github.com/twmb/franz-go v1.22.2
	github.com/twmb/franz-go/pkg/kadm v1.19.0
	go.opentelemetry.io/otel v1.47.0
	go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp v1.47.0
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp v1.47.0
	go.opentelemetry.io/otel/sdk v1.47.0
	go.opentelemetry.io/otel/sdk/metric v1.47.0
	google.golang.org/protobuf v1.36.12
)

replace (
	github.com/bograh/event-driven-video-streaming-microservices/contracts/go => ../contracts/go
	github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging => ../libs/go/messaging
)
```

Run `go mod tidy` once the first code exists (end of Step 6). If a listed version does not resolve, use the nearest one that does and record it as a deviation. Keep the messaging library's versions of shared modules (pgx, goose, franz-go, otel, testcontainers).

- [ ] **Step 2: Write the failing config test**

`internal/config/config_test.go`:

```go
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
	require.Equal(t, "postgres://media:media@localhost:5432/media?sslmode=disable", c.DatabaseURL)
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
		"KAFKA_BROKERS": "kafka:9092, other:9092", "FFMPEG_CONCURRENCY": "2", "MAX_ATTEMPTS": "5",
		"TRANSCODE_MIN_TIMEOUT": "1m", "TRANSCODE_TIMEOUT_FACTOR": "1.5", "THUMBNAIL_TIMEOUT": "30s",
		"WORK_DIR": "/work",
	}))
	require.NoError(t, err)

	require.Equal(t, []string{"kafka:9092", "other:9092"}, c.KafkaBrokers)
	require.Equal(t, 2, c.FFmpegConcurrency)
	require.Equal(t, 5, c.MaxAttempts)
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
```

Run: `cd media-processing && go test ./internal/config/`
Expected: a build failure, because `Load` is undefined.

- [ ] **Step 3: Write `config.go`**

```go
// Package config reads the deployables' settings from the environment. The defaults match the local
// compose stack's host ports (Kafka 29092, Postgres 5432, SeaweedFS 8333).
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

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
		DatabaseURL:            get("DATABASE_URL", "postgres://media:media@localhost:5432/media?sslmode=disable"),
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
	if len(brokers) == 0 {
		errs = append(errs, "KAFKA_BROKERS must list at least one broker")
	}
	if len(errs) > 0 {
		return Config{}, fmt.Errorf("config: %s", strings.Join(errs, "; "))
	}
	return c, nil
}
```

Run: `go test ./internal/config/`
Expected: PASS.

- [ ] **Step 4: Write the migration and `db.Open`**

`internal/db/migrations/00001_jobs.sql`:

```sql
-- +goose Up
-- One row per video this deployable has seen (spec §5.2). attempts is committed before each attempt
-- (ADR-0044, ADR-0095).
create table jobs (
  video_id      uuid        primary key,
  video_version bigint      not null,
  source_key    text        not null,
  attempts      int         not null default 0,
  status        text        not null default 'RUNNING',
  last_error    text,
  created_at    timestamptz not null default now(),
  updated_at    timestamptz not null default now(),
  constraint jobs_status_check check (status in ('RUNNING', 'SUCCEEDED', 'FAILED'))
);

-- Deleted videos (ADR-0047), kept 35 days (ADR-0096).
create table tombstones (
  video_id   uuid        primary key,
  deleted_at timestamptz not null default now()
);
create index tombstones_deleted_at_idx on tombstones (deleted_at);

-- +goose Down
drop table tombstones;
drop table jobs;
```

`internal/db/db.go`:

```go
// Package db opens a deployable's database: its own schema in the shared media database, selected
// through search_path, with its migrations and the messaging library's tables inside it (spec §5.2).
package db

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"regexp"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/schema"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

//go:embed migrations/*.sql
var migrations embed.FS

var schemaName = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// Open creates schemaName if missing, connects with search_path set to it, applies the service's
// migrations and then the messaging library's (ADR-0088). Concurrent starts are serialised by goose's
// advisory lock.
func Open(ctx context.Context, databaseURL, schemaName string) (*pgxpool.Pool, error) {
	if !schemaNameValid(schemaName) {
		return nil, fmt.Errorf("db: invalid schema name %q", schemaName)
	}
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("db: connect: %w", err)
	}
	_, err = conn.Exec(ctx, "create schema if not exists "+schemaName)
	conn.Close(ctx)
	if err != nil {
		return nil, fmt.Errorf("db: create schema: %w", err)
	}

	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("db: %w", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schemaName
	if cfg.MaxConns < 4 {
		cfg.MaxConns = 4 // schema.Migrate needs 2 connections at once
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("db: %w", err)
	}
	if err := migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	if err := schema.Migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

func schemaNameValid(s string) bool { return schemaName.MatchString(s) }

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	fsys, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return err
	}
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return err
	}
	p, err := goose.NewProvider(goose.DialectPostgres, db, fsys,
		goose.WithSessionLocker(locker), goose.WithDisableGlobalRegistry(true))
	if err != nil {
		return err
	}
	if _, err := p.Up(ctx); err != nil {
		return fmt.Errorf("db: migrations: %w", err)
	}
	return nil
}
```

- [ ] **Step 5: Write the test environment**

`internal/testenv/testenv.go` is imported only from tests. Its Kafka start mirrors `libs/go/messaging/internal/testkit` (apache/kafka is started with a script that injects the advertised listener). Its SeaweedFS start mirrors `spikes/seaweedfs/go`.

```go
// Package testenv starts the containers the media-processing tests share (Postgres, Kafka, SeaweedFS)
// and offers helpers for topics, buckets, events and test videos. Import it only from tests.
package testenv

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

const (
	PostgresImage  = "postgres:18.6-alpine"
	KafkaImage     = "apache/kafka:4.4.0"
	SeaweedImage   = "chrislusf/seaweedfs:4.48"
	AccessKey      = "devaccesskey"
	SecretKey      = "devsecretkey"
	UploadsBucket  = "uploads"
	MediaBucket    = "media"
	kafkaStartFile = "/tmp/testcontainers_start.sh"
)

// The reaper is off for the same reason as in the messaging library's testkit: go test runs packages
// one after another under one session, and the reaper would remove the next package's containers.
func init() {
	if _, ok := os.LookupEnv("TESTCONTAINERS_RYUK_DISABLED"); !ok {
		_ = os.Setenv("TESTCONTAINERS_RYUK_DISABLED", "true")
	}
}

var (
	mu         sync.Mutex
	started    []testcontainers.Container
	pgDSN      string
	brokers    string
	s3Endpoint string
)

// Main runs the package's tests, then stops the containers they started. Call it from TestMain.
func Main(m *testing.M) {
	code := m.Run()
	mu.Lock()
	cs := started
	mu.Unlock()
	for _, c := range cs {
		_ = c.Terminate(context.Background())
	}
	os.Exit(code)
}

// repoRoot is the repository root, found from this file's location.
func repoRoot() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..", "..")
}

// DatabaseURL creates an empty database for the calling test and returns its URL.
func DatabaseURL(t testing.TB) string {
	t.Helper()
	ctx := context.Background()
	mu.Lock()
	if pgDSN == "" {
		c, err := postgres.Run(ctx, PostgresImage, postgres.WithDatabase("media"),
			postgres.WithUsername("media"), postgres.WithPassword("media"), postgres.BasicWaitStrategies())
		if err != nil {
			mu.Unlock()
			t.Fatalf("start postgres: %v", err)
		}
		started = append(started, c)
		dsn, err := c.ConnectionString(ctx, "sslmode=disable")
		if err != nil {
			mu.Unlock()
			t.Fatal(err)
		}
		pgDSN = dsn
	}
	dsn := pgDSN
	mu.Unlock()

	name := "t_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "create database "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("postgres://media:media@%s:%d/%s?sslmode=disable", cfg.Host, cfg.Port, name)
}

// Brokers returns the shared broker's address, starting Kafka on first use.
func Brokers(t testing.TB) string {
	t.Helper()
	mu.Lock()
	defer mu.Unlock()
	if brokers == "" {
		c, addr, err := startKafka(context.Background())
		if err != nil {
			t.Fatalf("start kafka: %v", err)
		}
		started = append(started, c)
		brokers = addr
	}
	return brokers
}

func startKafka(ctx context.Context) (testcontainers.Container, string, error) {
	var addr string
	c, err := testcontainers.Run(ctx, KafkaImage,
		testcontainers.WithExposedPorts("9092/tcp"),
		testcontainers.WithEnv(map[string]string{
			"CLUSTER_ID":                                     "4L6g3nShT-eMCtK--X86sw",
			"KAFKA_NODE_ID":                                  "1",
			"KAFKA_PROCESS_ROLES":                            "broker,controller",
			"KAFKA_LISTENERS":                                "PLAINTEXT://:9092,BROKER://:9093,CONTROLLER://:9094",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "PLAINTEXT:PLAINTEXT,BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT",
			"KAFKA_INTER_BROKER_LISTENER_NAME":               "BROKER",
			"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9094",
			"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
		}),
		testcontainers.WithEntrypoint("sh"),
		testcontainers.WithCmd("-c", "while [ ! -f "+kafkaStartFile+" ]; do sleep 0.1; done; . "+kafkaStartFile+"; exec /etc/kafka/docker/run"),
		testcontainers.WithLifecycleHooks(testcontainers.ContainerLifecycleHooks{
			PostStarts: []testcontainers.ContainerHook{func(ctx context.Context, c testcontainers.Container) error {
				host, err := c.Host(ctx)
				if err != nil {
					return err
				}
				port, err := c.MappedPort(ctx, "9092/tcp")
				if err != nil {
					return err
				}
				addr = fmt.Sprintf("%s:%s", host, port.Port())
				script := fmt.Sprintf("export KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://%s,BROKER://localhost:9093\n", addr)
				if err := c.CopyToContainer(ctx, []byte(script), kafkaStartFile, 0o644); err != nil {
					return err
				}
				return wait.ForLog("Kafka Server started").WaitUntilReady(ctx, c)
			}},
		}),
	)
	return c, addr, err
}

// Client returns a Kafka client for the shared broker, closed when the test ends.
func Client(t testing.TB, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(Brokers(t))}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// CreatePipelineTopics creates every topic in deploy/compose/kafka/topics.conf (ADR-0078) that does not
// exist yet, and waits until each is visible with all partitions led.
func CreatePipelineTopics(t testing.TB) {
	t.Helper()
	f, err := os.Open(filepath.Join(repoRoot(), "deploy", "compose", "kafka", "topics.conf"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	type spec struct {
		name       string
		partitions int32
	}
	var specs []spec
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		var p int32 = 3
		if len(fields) > 1 {
			fmt.Sscan(fields[1], &p)
		}
		specs = append(specs, spec{fields[0], p})
	}
	adm := kadm.NewClient(Client(t))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, s := range specs {
		resp, err := adm.CreateTopic(ctx, s.partitions, 1, nil, s.name)
		if err == nil {
			err = resp.Err
		}
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			t.Fatalf("create topic %s: %v", s.name, err)
		}
	}
	names := make([]string, len(specs))
	for i, s := range specs {
		names[i] = s.name
	}
	for {
		details, err := adm.ListTopics(ctx, names...)
		if err == nil && allLed(details, names) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("pipeline topics not ready: %v", ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func allLed(details kadm.TopicDetails, names []string) bool {
	for _, n := range names {
		d, ok := details[n]
		if !ok || d.Err != nil || len(d.Partitions) == 0 {
			return false
		}
		for _, p := range d.Partitions {
			if p.Err != nil || p.Leader < 0 {
				return false
			}
		}
	}
	return true
}

// Publish produces msg with the library's event headers, as Video's outbox would, and returns its event ID.
func Publish(t testing.TB, topic, key string, msg proto.Message) uuid.UUID {
	t.Helper()
	value, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	return PublishRaw(t, topic, key, value, string(msg.ProtoReflect().Descriptor().FullName()))
}

// PublishRaw produces value with the library's event headers.
func PublishRaw(t testing.TB, topic, key string, value []byte, eventType string) uuid.UUID {
	t.Helper()
	id := uuid.New()
	rec := &kgo.Record{Topic: topic, Key: []byte(key), Value: value, Headers: []kgo.RecordHeader{
		{Key: event.HeaderEventID, Value: []byte(id.String())},
		{Key: event.HeaderEventType, Value: []byte(eventType)},
		{Key: event.HeaderOccurredAt, Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
		{Key: event.HeaderProducer, Value: []byte("test")},
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := Client(t).ProduceSync(ctx, rec).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
	return id
}

// ReadUntil reads topic from the start and returns the records with key once want of them have
// arrived, or whatever arrived before timeout.
func ReadUntil(t testing.TB, topic, key string, want int, timeout time.Duration) []*kgo.Record {
	t.Helper()
	cl := Client(t, kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var out []*kgo.Record
	for len(out) < want {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			break
		}
		fetches.EachRecord(func(r *kgo.Record) {
			if string(r.Key) == key {
				out = append(out, r)
			}
		})
	}
	return out
}

// S3Endpoint returns the SeaweedFS S3 endpoint, starting it on first use.
func S3Endpoint(t testing.TB) string {
	t.Helper()
	mu.Lock()
	defer mu.Unlock()
	if s3Endpoint == "" {
		ctx := context.Background()
		c, err := testcontainers.Run(ctx, SeaweedImage,
			testcontainers.WithCmd("server", "-dir=/data", "-s3", "-s3.port=8333",
				"-s3.config=/etc/seaweedfs/s3.json", "-master.volumeSizeLimitMB=128", "-volume.max=100"),
			testcontainers.WithExposedPorts("8333/tcp"),
			testcontainers.WithFiles(testcontainers.ContainerFile{
				HostFilePath:      filepath.Join(repoRoot(), "deploy", "compose", "seaweedfs", "s3.json"),
				ContainerFilePath: "/etc/seaweedfs/s3.json", FileMode: 0o644}),
			testcontainers.WithWaitStrategy(wait.ForLog("Start Seaweed S3 API Server").WithStartupTimeout(2*time.Minute)),
		)
		if err != nil {
			t.Fatalf("start seaweedfs: %v", err)
		}
		started = append(started, c)
		host, err := c.Host(ctx)
		if err != nil {
			t.Fatal(err)
		}
		port, err := c.MappedPort(ctx, "8333/tcp")
		if err != nil {
			t.Fatal(err)
		}
		s3Endpoint = fmt.Sprintf("http://%s:%s", host, port.Port())
	}
	return s3Endpoint
}

// S3 returns a plain client for test setup and assertions.
func S3(t testing.TB) *s3.Client {
	t.Helper()
	endpoint := S3Endpoint(t)
	return s3.New(s3.Options{
		Region:                     "us-east-1",
		Credentials:                credentials.NewStaticCredentialsProvider(AccessKey, SecretKey, ""),
		BaseEndpoint:               aws.String(endpoint),
		UsePathStyle:               true,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})
}

// CreateBuckets creates the uploads and media buckets. The S3 gateway answers before the filer can
// write, so it retries.
func CreateBuckets(t testing.TB) {
	t.Helper()
	client := S3(t)
	for _, b := range []string{UploadsBucket, MediaBucket} {
		var last error
		for i := 0; i < 30; i++ {
			_, err := client.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(b)})
			if err == nil || strings.Contains(err.Error(), "BucketAlreadyOwnedByYou") || strings.Contains(err.Error(), "BucketAlreadyExists") {
				last = nil
				break
			}
			last = err
			time.Sleep(time.Second)
		}
		if last != nil {
			t.Fatalf("create bucket %s: %v", b, last)
		}
	}
}

// RequireFFmpeg fails the test when ffmpeg or ffprobe is missing from PATH.
func RequireFFmpeg(t testing.TB) {
	t.Helper()
	for _, bin := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(bin); err != nil {
			t.Fatalf("%s is not on PATH: install ffmpeg (sudo apt install -y ffmpeg)", bin)
		}
	}
}

// VideoSpec describes a generated test video.
type VideoSpec struct {
	Seconds       float64
	Width, Height int
	Audio         bool
}

// MakeVideo writes an H.264 MP4 test pattern (with a sine tone when Audio is set) and returns its path.
func MakeVideo(t testing.TB, dir string, v VideoSpec) string {
	t.Helper()
	RequireFFmpeg(t)
	out := filepath.Join(dir, fmt.Sprintf("src-%dx%d-%v.mp4", v.Width, v.Height, v.Audio))
	args := []string{"-nostdin", "-y", "-loglevel", "error",
		"-f", "lavfi", "-i", fmt.Sprintf("testsrc=size=%dx%d:rate=25:duration=%g", v.Width, v.Height, v.Seconds)}
	if v.Audio {
		args = append(args, "-f", "lavfi", "-i", fmt.Sprintf("sine=frequency=440:duration=%g", v.Seconds), "-c:a", "aac")
	}
	args = append(args, "-c:v", "libx264", "-pix_fmt", "yuv420p", "-shortest", out)
	if b, err := exec.Command("ffmpeg", args...).CombinedOutput(); err != nil {
		t.Fatalf("make video: %v: %s", err, b)
	}
	return out
}
```

`CreatePipelineTopics` treats `TOPIC_ALREADY_EXISTS` as success, so every test package can call it.

- [ ] **Step 6: Write the failing database test**

`internal/db/db_test.go`:

```go
package db

import (
	"context"
	"testing"

	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) { testenv.Main(m) }

func tablesIn(t *testing.T, url, schema string) []string {
	t.Helper()
	conn, err := pgx.Connect(context.Background(), url)
	require.NoError(t, err)
	defer conn.Close(context.Background())
	rows, err := conn.Query(context.Background(),
		"select table_name from information_schema.tables where table_schema = $1 order by table_name", schema)
	require.NoError(t, err)
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return names
}

func TestEachDeployableGetsItsOwnSchemaWithAllTables(t *testing.T) {
	ctx := context.Background()
	url := testenv.DatabaseURL(t)

	transcoder, err := Open(ctx, url, "transcoder")
	require.NoError(t, err)
	defer transcoder.Close()
	thumbnailer, err := Open(ctx, url, "thumbnailer")
	require.NoError(t, err)
	defer thumbnailer.Close()

	want := []string{"goose_db_version", "goose_db_version_messaging", "jobs", "outbox_events", "processed_events", "tombstones"}
	require.Equal(t, want, tablesIn(t, url, "transcoder"))
	require.Equal(t, want, tablesIn(t, url, "thumbnailer"))
	require.Empty(t, tablesIn(t, url, "public"))
}

func TestPoolsUseTheirSchema(t *testing.T) {
	ctx := context.Background()
	url := testenv.DatabaseURL(t)
	a, err := Open(ctx, url, "transcoder")
	require.NoError(t, err)
	defer a.Close()
	b, err := Open(ctx, url, "thumbnailer")
	require.NoError(t, err)
	defer b.Close()

	_, err = a.Exec(ctx, "insert into tombstones (video_id) values (gen_random_uuid())")
	require.NoError(t, err)

	var n int
	require.NoError(t, b.QueryRow(ctx, "select count(*) from tombstones").Scan(&n))
	require.Zero(t, n)
}

func TestOpeningAgainIsANoOp(t *testing.T) {
	ctx := context.Background()
	url := testenv.DatabaseURL(t)
	first, err := Open(ctx, url, "transcoder")
	require.NoError(t, err)
	first.Close()

	again, err := Open(ctx, url, "transcoder")
	require.NoError(t, err)
	again.Close()
}

func TestRejectsUnsafeSchemaNames(t *testing.T) {
	_, err := Open(context.Background(), "postgres://unused", "x; drop table jobs")
	require.Error(t, err)
}
```

Run: `go mod tidy && go test -race -count=1 ./internal/db/`
Expected: PASS. All the code exists, so this run checks behaviour; the first run is the test that matters. If it fails, fix the code, not the expectations. `goose_db_version` is goose's default table name, and goose resolves tables through `current_schema()`.

- [ ] **Step 7: Add the CI workflow**

`.github/workflows/media-processing.yml`:

```yaml
name: media-processing
on:
  push:
    branches: [main]
    paths:
      - "media-processing/**"
      - "contracts/go/**"
      - "libs/go/messaging/**"
      - "deploy/compose/kafka/topics.conf"
      - "deploy/compose/seaweedfs/**"
      - ".github/workflows/media-processing.yml"
      - ".github/actions/**"
  pull_request:
    paths:
      - "media-processing/**"
      - "contracts/go/**"
      - "libs/go/messaging/**"
      - "deploy/compose/kafka/topics.conf"
      - "deploy/compose/seaweedfs/**"
      - ".github/workflows/media-processing.yml"
      - ".github/actions/**"

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    timeout-minutes: 30
    steps:
      - uses: actions/checkout@v5
      - uses: ./.github/actions/setup-go126
        with:
          cache-dependency-path: media-processing/go.sum
      - name: Install ffmpeg
        run: sudo apt-get update && sudo apt-get install -y --no-install-recommends ffmpeg
      - run: go vet ./...
        working-directory: media-processing
      - run: test -z "$(gofmt -l .)"
        working-directory: media-processing
      # -p 1: each package starts its own containers; one at a time keeps startup reliable.
      - run: go test -race -count=1 -p 1 ./...
        working-directory: media-processing
```

- [ ] **Step 8: Verify and commit**

Run: `cd media-processing && go vet ./... && gofmt -l . && go test -race -count=1 -p 1 ./...`
Expected: no vet output, no gofmt output, and all tests PASS.

```bash
git add media-processing .github/workflows/media-processing.yml
git commit -m "feat(media-processing): module, config, per-deployable schema and test environment"
```

---

### Task 2: Job and tombstone store

**Files:**
- Create: `media-processing/internal/jobs/store.go`
- Test: `media-processing/internal/jobs/store_test.go`, plus `media-processing/internal/jobs/main_test.go` (`TestMain`)

**Interfaces:**
- Consumes: `db.Open` and `testenv.DatabaseURL`.
- Produces:
  * `type Status string` with the constants `Running`, `Succeeded` and `Failed`
  * `type Job struct { VideoID uuid.UUID; VideoVersion int64; SourceKey string; Attempts int; Status Status; LastError string }`
  * `type Querier interface { Exec(ctx, sql string, args ...any) (pgconn.CommandTag, error); QueryRow(ctx, sql string, args ...any) pgx.Row }`. Both `pgx.Tx` and `*pgxpool.Pool` satisfy it.
  * `IsTombstoned(ctx, q, id) (bool, error)` and `AddTombstone(ctx, q, id) error`, which is idempotent
  * `UpsertJob(ctx, q, id uuid.UUID, version int64, sourceKey string) (Job, error)`, which inserts the job if missing and returns the locked row (`FOR UPDATE`)
  * `StartAttempt(ctx, q, id) (int, error)`, which returns the new attempt count
  * `FinishJob(ctx, q, id, status Status, lastError string) error` and `RecordError(ctx, q, id, lastError string) error`
  * `PurgeTombstones(ctx, q, before time.Time, limit int) (int64, error)`

- [ ] **Step 1: Write the failing test**

`internal/jobs/main_test.go`:

```go
package jobs

import (
	"testing"

	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
)

func TestMain(m *testing.M) { testenv.Main(m) }
```

`internal/jobs/store_test.go`:

```go
package jobs

import (
	"context"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/db"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func openPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := db.Open(context.Background(), testenv.DatabaseURL(t), "transcoder")
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func TestUpsertCreatesARunningJobOnceAndKeepsTheFirstValues(t *testing.T) {
	ctx := context.Background()
	pool := openPool(t)
	id := uuid.New()

	job, err := UpsertJob(ctx, pool, id, 2, id.String()+"/source")
	require.NoError(t, err)
	require.Equal(t, Job{VideoID: id, VideoVersion: 2, SourceKey: id.String() + "/source", Status: Running}, job)

	again, err := UpsertJob(ctx, pool, id, 9, "other")
	require.NoError(t, err)
	require.Equal(t, job, again)
}

func TestAttemptsAreCountedAndJobsFinish(t *testing.T) {
	ctx := context.Background()
	pool := openPool(t)
	id := uuid.New()
	_, err := UpsertJob(ctx, pool, id, 2, "k")
	require.NoError(t, err)

	n, err := StartAttempt(ctx, pool, id)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	n, err = StartAttempt(ctx, pool, id)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.NoError(t, RecordError(ctx, pool, id, "ffmpeg exit 1"))
	require.NoError(t, FinishJob(ctx, pool, id, Failed, "gave up"))

	job, err := UpsertJob(ctx, pool, id, 2, "k")
	require.NoError(t, err)
	require.Equal(t, 2, job.Attempts)
	require.Equal(t, Failed, job.Status)
	require.Equal(t, "gave up", job.LastError)
}

func TestTombstonesAreIdempotentAndPurgedByAge(t *testing.T) {
	ctx := context.Background()
	pool := openPool(t)
	old, fresh := uuid.New(), uuid.New()

	require.NoError(t, AddTombstone(ctx, pool, old))
	require.NoError(t, AddTombstone(ctx, pool, old))
	require.NoError(t, AddTombstone(ctx, pool, fresh))
	_, err := pool.Exec(ctx, "update tombstones set deleted_at = now() - interval '36 days' where video_id = $1", old)
	require.NoError(t, err)

	n, err := PurgeTombstones(ctx, pool, time.Now().Add(-35*24*time.Hour), 100)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)

	gone, err := IsTombstoned(ctx, pool, old)
	require.NoError(t, err)
	require.False(t, gone)
	kept, err := IsTombstoned(ctx, pool, fresh)
	require.NoError(t, err)
	require.True(t, kept)
}
```

Run: `go test -race -count=1 ./internal/jobs/`
Expected: a build failure, because `UpsertJob` and the other functions are undefined.

- [ ] **Step 2: Write `store.go`**

```go
// Package jobs runs a deployable's work for each VideoUploaded with attempt counting, deletion
// tombstones and outbox publishing (spec §5.3–§5.5). The SQL here runs in the deployable's schema.
package jobs

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Status is a job's state.
type Status string

const (
	Running   Status = "RUNNING"
	Succeeded Status = "SUCCEEDED"
	Failed    Status = "FAILED"
)

// Job is a row of the jobs table.
type Job struct {
	VideoID      uuid.UUID
	VideoVersion int64
	SourceKey    string
	Attempts     int
	Status       Status
	LastError    string
}

// Querier is satisfied by *pgxpool.Pool and pgx.Tx.
type Querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func IsTombstoned(ctx context.Context, q Querier, id uuid.UUID) (bool, error) {
	var exists bool
	err := q.QueryRow(ctx, "select exists (select 1 from tombstones where video_id = $1)", id).Scan(&exists)
	return exists, err
}

func AddTombstone(ctx context.Context, q Querier, id uuid.UUID) error {
	_, err := q.Exec(ctx, "insert into tombstones (video_id) values ($1) on conflict do nothing", id)
	return err
}

// UpsertJob inserts the job if it is new and returns the row, locked when q is a transaction.
func UpsertJob(ctx context.Context, q Querier, id uuid.UUID, version int64, sourceKey string) (Job, error) {
	if _, err := q.Exec(ctx, `insert into jobs (video_id, video_version, source_key) values ($1, $2, $3)
		on conflict do nothing`, id, version, sourceKey); err != nil {
		return Job{}, err
	}
	var j Job
	var lastError *string
	err := q.QueryRow(ctx, `select video_id, video_version, source_key, attempts, status, last_error
		from jobs where video_id = $1 for update`, id).
		Scan(&j.VideoID, &j.VideoVersion, &j.SourceKey, &j.Attempts, &j.Status, &lastError)
	if lastError != nil {
		j.LastError = *lastError
	}
	return j, err
}

// StartAttempt counts an attempt and returns the new total. Commit it before doing the work (ADR-0044).
func StartAttempt(ctx context.Context, q Querier, id uuid.UUID) (int, error) {
	var n int
	err := q.QueryRow(ctx, `update jobs set attempts = attempts + 1, updated_at = now()
		where video_id = $1 returning attempts`, id).Scan(&n)
	return n, err
}

func FinishJob(ctx context.Context, q Querier, id uuid.UUID, status Status, lastError string) error {
	_, err := q.Exec(ctx, `update jobs set status = $2, last_error = nullif($3, ''), updated_at = now()
		where video_id = $1`, id, status, lastError)
	return err
}

// RecordError keeps the latest transient error for operators; the job stays RUNNING.
func RecordError(ctx context.Context, q Querier, id uuid.UUID, lastError string) error {
	_, err := q.Exec(ctx, "update jobs set last_error = $2, updated_at = now() where video_id = $1", id, lastError)
	return err
}

// PurgeTombstones deletes up to limit tombstones older than before (ADR-0096).
func PurgeTombstones(ctx context.Context, q Querier, before time.Time, limit int) (int64, error) {
	tag, err := q.Exec(ctx, `delete from tombstones where video_id in (
		select video_id from tombstones where deleted_at < $1 limit $2)`, before, limit)
	return tag.RowsAffected(), err
}
```

- [ ] **Step 3: Run the tests and commit**

Run: `go test -race -count=1 ./internal/jobs/ && go vet ./... && gofmt -l .`
Expected: PASS, with no vet or gofmt output.

```bash
git add media-processing
git commit -m "feat(media-processing): job and tombstone store"
```

---

### Task 3: Storage — S3 buckets behind the breaker

**Files:**
- Create: `media-processing/internal/storage/storage.go`
- Test: `media-processing/internal/storage/storage_test.go`

**Interfaces:**
- Consumes: `breaker.Breaker` (messaging library) and `testenv.S3*`.
- Produces:
  * `storage.Config{Endpoint, Region, AccessKey, SecretKey string}`
  * `storage.New(cfg Config, b *breaker.Breaker) *Client` and `(*Client).Bucket(name string) *Bucket`
  * `(*Bucket).Download(ctx, key, path string) error`, which returns `storage.ErrNotFound` when the key is missing
  * `(*Bucket).UploadFile(ctx, path, key, contentType string) error`
  * `(*Bucket).UploadDir(ctx, dir, prefix string) error`, which sets the content type from the file extension
  * `(*Bucket).DeletePrefix(ctx, prefix string) error`
  * `storage.ContentType(name string) string`

- [ ] **Step 1: Write the failing test**

`internal/storage/storage_test.go`:

```go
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
```

`breaker.Breaker.State()` returns a failsafe-go `circuitbreaker.State`. If that type has no `String()`, compare against `circuitbreaker.ClosedState` (`github.com/failsafe-go/failsafe-go/circuitbreaker`) instead.

Run: `go test -race -count=1 ./internal/storage/`
Expected: a build failure, because `New`, `Bucket` and the rest are undefined.

- [ ] **Step 2: Write `storage.go`**

```go
// Package storage reads and writes the uploads and media buckets. Every S3 call goes through the
// storage breaker; 4xx answers mean storage is up, so they are returned without counting as failures.
package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
)

// ErrNotFound means the object does not exist.
var ErrNotFound = errors.New("storage: object not found")

type Config struct {
	Endpoint  string
	Region    string
	AccessKey string
	SecretKey string
}

type Client struct {
	s3      *s3.Client
	breaker *breaker.Breaker
}

// New builds an S3 client for SeaweedFS: path-style, checksums only when required (spike findings).
func New(cfg Config, b *breaker.Breaker) *Client {
	return &Client{
		s3: s3.New(s3.Options{
			Region:                     cfg.Region,
			Credentials:                credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, ""),
			BaseEndpoint:               aws.String(cfg.Endpoint),
			UsePathStyle:               true,
			RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
			ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
		}),
		breaker: b,
	}
}

// Bucket is one bucket of the client.
type Bucket struct {
	c    *Client
	name string
}

func (c *Client) Bucket(name string) *Bucket { return &Bucket{c: c, name: name} }

// call runs fn through the breaker. A 4xx answer is returned to the caller but counts as a success.
func (b *Bucket) call(ctx context.Context, fn func(context.Context) error) error {
	var clientErr error
	err := b.c.breaker.Run(ctx, func(ctx context.Context) error {
		err := fn(ctx)
		if isClientError(err) {
			clientErr = err
			return nil
		}
		return err
	})
	if err != nil {
		return err
	}
	return clientErr
}

func isClientError(err error) bool {
	var re *awshttp.ResponseError
	return errors.As(err, &re) && re.HTTPStatusCode() >= 400 && re.HTTPStatusCode() < 500
}

func isNotFound(err error) bool {
	var nsk *types.NoSuchKey
	var re *awshttp.ResponseError
	return errors.As(err, &nsk) || (errors.As(err, &re) && re.HTTPStatusCode() == 404)
}

// Download writes the object to path. Only GetObject runs in the breaker: copying a large body would
// otherwise count as a slow call.
func (b *Bucket) Download(ctx context.Context, key, dst string) error {
	var out *s3.GetObjectOutput
	err := b.call(ctx, func(ctx context.Context) error {
		var err error
		out, err = b.c.s3.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b.name), Key: aws.String(key)})
		return err
	})
	if isNotFound(err) {
		return fmt.Errorf("%w: %s/%s", ErrNotFound, b.name, key)
	}
	if err != nil {
		return err
	}
	defer out.Body.Close()
	f, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, out.Body); err != nil {
		f.Close()
		return fmt.Errorf("storage: download %s: %w", key, err)
	}
	return f.Close()
}

// UploadFile puts one file under key.
func (b *Bucket) UploadFile(ctx context.Context, src, key, contentType string) error {
	return b.call(ctx, func(ctx context.Context) error {
		f, err := os.Open(src)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = b.c.s3.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(b.name), Key: aws.String(key), Body: f, ContentType: aws.String(contentType)})
		return err
	})
}

// UploadDir uploads every file under dir to prefix + its relative path (forward slashes). Keys are
// deterministic, so a redo overwrites (ADR-0043).
func (b *Bucket) UploadDir(ctx context.Context, dir, prefix string) error {
	return filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		return b.UploadFile(ctx, p, prefix+filepath.ToSlash(rel), ContentType(p))
	})
}

// DeletePrefix deletes every object under prefix. Deleting nothing is success.
func (b *Bucket) DeletePrefix(ctx context.Context, prefix string) error {
	var token *string
	for {
		var page *s3.ListObjectsV2Output
		err := b.call(ctx, func(ctx context.Context) error {
			var err error
			page, err = b.c.s3.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
				Bucket: aws.String(b.name), Prefix: aws.String(prefix), ContinuationToken: token})
			return err
		})
		if err != nil {
			return err
		}
		for _, obj := range page.Contents {
			key := obj.Key
			if err := b.call(ctx, func(ctx context.Context) error {
				_, err := b.c.s3.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(b.name), Key: key})
				return err
			}); err != nil && !isNotFound(err) {
				return err
			}
		}
		if !aws.ToBool(page.IsTruncated) {
			return nil
		}
		token = page.NextContinuationToken
	}
}

// ContentType maps the extensions Media Processing writes to their media types.
func ContentType(name string) string {
	switch strings.ToLower(path.Ext(name)) {
	case ".m3u8":
		return "application/vnd.apple.mpegurl"
	case ".m4s":
		return "video/iso.segment"
	case ".mp4":
		return "video/mp4"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	default:
		return "application/octet-stream"
	}
}
```

- [ ] **Step 3: Run the tests and commit**

Run: `go test -race -count=1 ./internal/storage/ && go vet ./... && gofmt -l .`
Expected: PASS. If SeaweedFS answers differently, record exactly what it returned and adjust the handling, not the test's intent. The likely difference is the error type for a missing key.

```bash
git add media-processing
git commit -m "feat(media-processing): S3 storage behind the breaker"
```

---

### Task 4: FFmpeg runner, bulkhead, probe and ladder

**Files:**
- Create: in `media-processing/internal/ffmpeg/`, `run.go`, `limiter.go`, `probe.go` and `ladder.go`
- Test: in the same directory, `limiter_test.go`, `probe_test.go`, `ladder_test.go` and `main_test.go`

**Interfaces:**
- Consumes: `testenv.MakeVideo` and `testenv.RequireFFmpeg`.
- Produces:
  * `type ExitError struct { Program string; Err error; Stderr string }`, the error for a process that failed. `Stderr` holds at most the last 4 KiB.
  * `run(ctx, program, args...) ([]byte, error)`, which is package-private. When ctx ended, it returns `fmt.Errorf("%s: %w", program, context.Cause(ctx))` instead of an `ExitError`.
  * `NewLimiter(n int) *Limiter` and `(*Limiter).Do(ctx, fn func() error) error`
  * `ErrInvalidInput`, `ErrUnsupportedFormat`, `type Probe struct { DurationSeconds float64; Width, Height int; HasAudio bool; VideoCodec string }` and `ProbeFile(ctx, path) (Probe, error)`
  * `const AudioBitrate = 128_000`, `type Rung struct { Name string; Width, Height, VideoBitrate, MaxRate int }`, `(Rung).Bandwidth(hasAudio bool) int` and `Ladder(Probe) []Rung`

- [ ] **Step 1: Write the failing unit tests**

`internal/ffmpeg/main_test.go`:

```go
package ffmpeg

import (
	"testing"

	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
)

func TestMain(m *testing.M) { testenv.Main(m) }
```

`internal/ffmpeg/ladder_test.go`:

```go
package ffmpeg

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLadderIsCappedAtTheSourceHeight(t *testing.T) {
	require.Equal(t, []Rung{
		{Name: "360p", Width: 640, Height: 360, VideoBitrate: 800_000, MaxRate: 856_000},
		{Name: "720p", Width: 1280, Height: 720, VideoBitrate: 2_800_000, MaxRate: 2_996_000},
		{Name: "1080p", Width: 1920, Height: 1080, VideoBitrate: 5_000_000, MaxRate: 5_350_000},
	}, Ladder(Probe{Width: 1920, Height: 1080}))
	require.Len(t, Ladder(Probe{Width: 1280, Height: 720}), 2)
	require.Equal(t, []Rung{{Name: "360p", Width: 640, Height: 360, VideoBitrate: 800_000, MaxRate: 856_000}},
		Ladder(Probe{Width: 854, Height: 480}))
}

func TestASourceBelow360pGetsOneRenditionAtItsOwnEvenSize(t *testing.T) {
	require.Equal(t, []Rung{{Name: "240p", Width: 320, Height: 240, VideoBitrate: 800_000, MaxRate: 856_000}},
		Ladder(Probe{Width: 320, Height: 240}))
	require.Equal(t, []Rung{{Name: "180p", Width: 320, Height: 180, VideoBitrate: 800_000, MaxRate: 856_000}},
		Ladder(Probe{Width: 321, Height: 181}))
}

func TestPortraitWidthsAreEven(t *testing.T) {
	ladder := Ladder(Probe{Width: 1080, Height: 1920})
	require.Len(t, ladder, 3)
	for _, r := range ladder {
		require.Zero(t, r.Width%2, r.Name)
	}
	require.Equal(t, 202, ladder[0].Width) // 1080 × 360 / 1920 = 202.5
}

func TestBandwidthAddsAudioWhenPresent(t *testing.T) {
	r := Rung{MaxRate: 856_000}
	require.Equal(t, 856_000, r.Bandwidth(false))
	require.Equal(t, 984_000, r.Bandwidth(true))
}
```

`internal/ffmpeg/limiter_test.go`:

```go
package ffmpeg

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLimiterRunsAtMostNAtOnce(t *testing.T) {
	l := NewLimiter(1)
	var running, peak atomic.Int32
	done := make(chan struct{})
	for i := 0; i < 3; i++ {
		go func() {
			_ = l.Do(context.Background(), func() error {
				n := running.Add(1)
				for {
					p := peak.Load()
					if n <= p || peak.CompareAndSwap(p, n) {
						break
					}
				}
				time.Sleep(20 * time.Millisecond)
				running.Add(-1)
				return nil
			})
			done <- struct{}{}
		}()
	}
	for i := 0; i < 3; i++ {
		<-done
	}
	require.Equal(t, int32(1), peak.Load())
}

func TestLimiterGivesUpWhenTheContextEnds(t *testing.T) {
	l := NewLimiter(1)
	release := make(chan struct{})
	go func() { _ = l.Do(context.Background(), func() error { <-release; return nil }) }()
	time.Sleep(10 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	err := l.Do(ctx, func() error { t.Fatal("must not run"); return nil })

	require.ErrorIs(t, err, context.DeadlineExceeded)
	close(release)
}
```

`internal/ffmpeg/probe_test.go`:

```go
package ffmpeg

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
	"github.com/stretchr/testify/require"
)

func TestParseProbe(t *testing.T) {
	p, err := parseProbe([]byte(`{"streams":[
		{"codec_type":"video","codec_name":"h264","width":1920,"height":1080},
		{"codec_type":"audio","codec_name":"aac"}],"format":{"duration":"12.500000"}}`))
	require.NoError(t, err)
	require.Equal(t, Probe{DurationSeconds: 12.5, Width: 1920, Height: 1080, HasAudio: true, VideoCodec: "h264"}, p)
}

func TestParseProbeSwapsRotatedDimensions(t *testing.T) {
	p, err := parseProbe([]byte(`{"streams":[{"codec_type":"video","codec_name":"h264","width":1920,"height":1080,
		"side_data_list":[{"rotation":-90}]}],"format":{"duration":"3"}}`))
	require.NoError(t, err)
	require.Equal(t, 1080, p.Width)
	require.Equal(t, 1920, p.Height)
}

func TestParseProbeSkipsCoverArt(t *testing.T) {
	_, err := parseProbe([]byte(`{"streams":[{"codec_type":"video","codec_name":"mjpeg","width":500,"height":500,
		"disposition":{"attached_pic":1}},{"codec_type":"audio","codec_name":"mp3"}],"format":{"duration":"200"}}`))
	require.ErrorIs(t, err, ErrInvalidInput)
}

func TestParseProbeClassifiesBadInput(t *testing.T) {
	for name, tc := range map[string]struct {
		json string
		want error
	}{
		"no video":        {`{"streams":[{"codec_type":"audio","codec_name":"aac"}],"format":{"duration":"3"}}`, ErrInvalidInput},
		"no duration":     {`{"streams":[{"codec_type":"video","codec_name":"h264","width":2,"height":2}],"format":{}}`, ErrInvalidInput},
		"unknown codec":   {`{"streams":[{"codec_type":"video","codec_name":"unknown","width":2,"height":2}],"format":{"duration":"3"}}`, ErrUnsupportedFormat},
		"zero size":       {`{"streams":[{"codec_type":"video","codec_name":"h264","width":0,"height":0}],"format":{"duration":"3"}}`, ErrUnsupportedFormat},
		"not json at all": {`garbage`, ErrInvalidInput},
	} {
		_, err := parseProbe([]byte(tc.json))
		require.ErrorIs(t, err, tc.want, name)
	}
}

func TestProbeFileReadsARealVideo(t *testing.T) {
	src := testenv.MakeVideo(t, t.TempDir(), testenv.VideoSpec{Seconds: 2, Width: 640, Height: 360, Audio: true})

	p, err := ProbeFile(context.Background(), src)

	require.NoError(t, err)
	require.Equal(t, 640, p.Width)
	require.Equal(t, 360, p.Height)
	require.True(t, p.HasAudio)
	require.Equal(t, "h264", p.VideoCodec)
	require.InDelta(t, 2.0, p.DurationSeconds, 0.2)
}

func TestProbeFileRejectsANonVideo(t *testing.T) {
	testenv.RequireFFmpeg(t)
	path := filepath.Join(t.TempDir(), "notes.txt")
	require.NoError(t, os.WriteFile(path, []byte("definitely not a video"), 0o644))

	_, err := ProbeFile(context.Background(), path)

	require.ErrorIs(t, err, ErrInvalidInput)
}
```

Run: `go test -race -count=1 ./internal/ffmpeg/`
Expected: a build failure, because the package's functions are undefined.

- [ ] **Step 2: Write `run.go` and `limiter.go`**

```go
// Package ffmpeg runs the FFmpeg CLI (ADR-0105): probing, HLS transcoding and frame extraction. Each
// process runs under exec.CommandContext, so cancelling its context kills it.
package ffmpeg

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

const stderrLimit = 4096

// ExitError is a failed process. Stderr holds the end of its error output, used as the failure
// detail (ADR-0094).
type ExitError struct {
	Program string
	Err     error
	Stderr  string
}

func (e *ExitError) Error() string { return fmt.Sprintf("%s: %v: %s", e.Program, e.Err, e.Stderr) }
func (e *ExitError) Unwrap() error { return e.Err }

// tail keeps only the last stderrLimit bytes written to it.
type tail struct{ buf []byte }

func (t *tail) Write(p []byte) (int, error) {
	t.buf = append(t.buf, p...)
	if len(t.buf) > stderrLimit {
		t.buf = t.buf[len(t.buf)-stderrLimit:]
	}
	return len(p), nil
}

// run executes program and returns its stdout. If ctx ended, the error wraps context.Cause(ctx)
// rather than the kill signal, so callers can tell a timeout or a cancellation from a failure.
func run(ctx context.Context, program string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, program, args...)
	cmd.WaitDelay = 5 * time.Second
	var stdout bytes.Buffer
	var stderr tail
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("%s: %w", program, context.Cause(ctx))
		}
		return nil, &ExitError{Program: program, Err: err, Stderr: strings.TrimSpace(string(stderr.buf))}
	}
	return stdout.Bytes(), nil
}
```

```go
package ffmpeg

import "context"

// Limiter is the bulkhead on concurrent FFmpeg processes (ADR-0105).
type Limiter struct{ slots chan struct{} }

func NewLimiter(n int) *Limiter { return &Limiter{slots: make(chan struct{}, n)} }

// Do runs fn once a slot is free, or returns the context's cause if ctx ends first.
func (l *Limiter) Do(ctx context.Context, fn func() error) error {
	select {
	case l.slots <- struct{}{}:
		defer func() { <-l.slots }()
		return fn()
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}
```

- [ ] **Step 3: Write `probe.go` and `ladder.go`**

```go
package ffmpeg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
)

var (
	// ErrInvalidInput: not a readable video (ADR-0094 INVALID_INPUT).
	ErrInvalidInput = errors.New("invalid input")
	// ErrUnsupportedFormat: a video stream this FFmpeg cannot decode (ADR-0094 UNSUPPORTED_FORMAT).
	ErrUnsupportedFormat = errors.New("unsupported format")
)

// Probe is what Media Processing needs to know about a source.
type Probe struct {
	DurationSeconds float64
	Width, Height   int // display size: swapped for ±90° rotation, as ffmpeg auto-rotates
	HasAudio        bool
	VideoCodec      string
}

type probeJSON struct {
	Streams []struct {
		CodecType   string            `json:"codec_type"`
		CodecName   string            `json:"codec_name"`
		Width       int               `json:"width"`
		Height      int               `json:"height"`
		Tags        map[string]string `json:"tags"`
		Disposition struct {
			AttachedPic int `json:"attached_pic"`
		} `json:"disposition"`
		SideDataList []struct {
			Rotation float64 `json:"rotation"`
		} `json:"side_data_list"`
	} `json:"streams"`
	Format struct {
		Duration string `json:"duration"`
	} `json:"format"`
}

// ProbeFile runs ffprobe. A file ffprobe cannot read is ErrInvalidInput.
func ProbeFile(ctx context.Context, path string) (Probe, error) {
	out, err := run(ctx, "ffprobe", "-v", "error", "-print_format", "json", "-show_format", "-show_streams", path)
	if err != nil {
		var exit *ExitError
		if errors.As(err, &exit) {
			return Probe{}, fmt.Errorf("%w: %s", ErrInvalidInput, exit.Stderr)
		}
		return Probe{}, err
	}
	return parseProbe(out)
}

func parseProbe(out []byte) (Probe, error) {
	var pj probeJSON
	if err := json.Unmarshal(out, &pj); err != nil {
		return Probe{}, fmt.Errorf("%w: unreadable ffprobe output", ErrInvalidInput)
	}
	var p Probe
	found := false
	for _, s := range pj.Streams {
		switch {
		case s.CodecType == "audio":
			p.HasAudio = true
		case s.CodecType == "video" && s.Disposition.AttachedPic == 0 && !found:
			found = true
			p.VideoCodec, p.Width, p.Height = s.CodecName, s.Width, s.Height
			rotation := 0.0
			if len(s.SideDataList) > 0 {
				rotation = s.SideDataList[0].Rotation
			} else if r, err := strconv.ParseFloat(s.Tags["rotate"], 64); err == nil {
				rotation = r
			}
			if math.Mod(math.Abs(rotation), 180) == 90 {
				p.Width, p.Height = p.Height, p.Width
			}
		}
	}
	if !found {
		return Probe{}, fmt.Errorf("%w: no video stream", ErrInvalidInput)
	}
	d, err := strconv.ParseFloat(pj.Format.Duration, 64)
	if err != nil || d <= 0 {
		return Probe{}, fmt.Errorf("%w: unknown duration", ErrInvalidInput)
	}
	p.DurationSeconds = d
	if p.VideoCodec == "" || p.VideoCodec == "unknown" || p.Width <= 0 || p.Height <= 0 {
		return Probe{}, fmt.Errorf("%w: video codec %q at %dx%d", ErrUnsupportedFormat, p.VideoCodec, p.Width, p.Height)
	}
	return p, nil
}
```

```go
package ffmpeg

import (
	"fmt"
	"math"
)

// AudioBitrate is the AAC bitrate in every rendition (ADR-0098).
const AudioBitrate = 128_000

// Rung is one rendition of the ladder. Bitrates are in bits per second.
type Rung struct {
	Name         string
	Width        int
	Height       int
	VideoBitrate int
	MaxRate      int
}

// Bandwidth is the peak bandwidth reported for the rendition: its max rate plus audio.
func (r Rung) Bandwidth(hasAudio bool) int {
	if hasAudio {
		return r.MaxRate + AudioBitrate
	}
	return r.MaxRate
}

// The fixed ladder (ADR-0098).
var standard = []Rung{
	{Name: "360p", Height: 360, VideoBitrate: 800_000, MaxRate: 856_000},
	{Name: "720p", Height: 720, VideoBitrate: 2_800_000, MaxRate: 2_996_000},
	{Name: "1080p", Height: 1080, VideoBitrate: 5_000_000, MaxRate: 5_350_000},
}

// Ladder returns the renditions for a source: the standard rungs up to the source height, or one rung
// at the source's own size if it is below 360p (ADR-0045, ADR-0098). Widths keep the aspect ratio and
// are even, as H.264 4:2:0 requires.
func Ladder(p Probe) []Rung {
	var out []Rung
	for _, r := range standard {
		if r.Height <= p.Height {
			r.Width = even(float64(p.Width) * float64(r.Height) / float64(p.Height))
			out = append(out, r)
		}
	}
	if len(out) == 0 {
		r := standard[0]
		r.Width, r.Height = even(float64(p.Width)), even(float64(p.Height))
		r.Name = fmt.Sprintf("%dp", r.Height)
		out = []Rung{r}
	}
	return out
}

// even rounds down to an even number (at least 2).
func even(x float64) int {
	n := int(math.Floor(x/2)) * 2
	if n < 2 {
		n = 2
	}
	return n
}
```

`even` rounds **down**: 202.5 → 202, 321 → 320, 181 → 180. This matches the tests and never exceeds the source size.

- [ ] **Step 4: Run the tests and commit**

Run: `go test -race -count=1 ./internal/ffmpeg/ && go vet ./... && gofmt -l .`
Expected: PASS.

```bash
git add media-processing
git commit -m "feat(media-processing): ffmpeg runner, bulkhead, probe and ladder"
```

---

### Task 5: HLS transcoding and poster frames

**Files:**
- Create: `media-processing/internal/ffmpeg/hls.go`, `media-processing/internal/ffmpeg/frame.go`
- Test: `media-processing/internal/ffmpeg/hls_test.go`, `media-processing/internal/ffmpeg/frame_test.go`

**Interfaces:**
- Consumes: `run`, `Probe`, `Rung`, `AudioBitrate` (Task 4).
- Produces:
  * `TranscodeHLS(ctx, src, outDir string, p Probe, rungs []Rung) error`. It writes `outDir/master.m3u8` and, for each rung, `outDir/{name}/index.m3u8` plus that rung's init segment and media segments. All playlist URIs are relative.
  * `PosterTime(durationSeconds float64) float64`
  * `ExtractFrame(ctx, src, dstPNG string, atSeconds float64, maxWidth int) error`

- [ ] **Step 1: Write the failing tests**

`internal/ffmpeg/hls_test.go`:

```go
package ffmpeg

import (
	"bufio"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
	"github.com/stretchr/testify/require"
)

// uris returns the non-comment lines of a playlist and the URI of its EXT-X-MAP, if any.
func uris(t *testing.T, path string) (lines []string, mapURI string) {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		l := strings.TrimSpace(sc.Text())
		switch {
		case strings.HasPrefix(l, "#EXT-X-MAP:"):
			_, rest, _ := strings.Cut(l, `URI="`)
			mapURI, _, _ = strings.Cut(rest, `"`)
		case l != "" && !strings.HasPrefix(l, "#"):
			lines = append(lines, l)
		}
	}
	return lines, mapURI
}

func transcode(t *testing.T, v testenv.VideoSpec) (string, Probe, []Rung) {
	t.Helper()
	dir := t.TempDir()
	src := testenv.MakeVideo(t, dir, v)
	p, err := ProbeFile(context.Background(), src)
	require.NoError(t, err)
	rungs := Ladder(p)
	out := filepath.Join(dir, "hls")
	require.NoError(t, TranscodeHLS(context.Background(), src, out, p, rungs))
	return out, p, rungs
}

func TestTranscodeHLSWritesAMasterAndOneFMP4PlaylistPerRendition(t *testing.T) {
	out, _, rungs := transcode(t, testenv.VideoSpec{Seconds: 13, Width: 1280, Height: 720, Audio: true})
	require.Len(t, rungs, 2)

	master, err := os.ReadFile(filepath.Join(out, "master.m3u8"))
	require.NoError(t, err)
	require.Equal(t, 2, strings.Count(string(master), "#EXT-X-STREAM-INF"))
	require.Contains(t, string(master), "RESOLUTION=640x360")
	require.Contains(t, string(master), "RESOLUTION=1280x720")
	require.Contains(t, string(master), "mp4a")

	variants, _ := uris(t, filepath.Join(out, "master.m3u8"))
	require.ElementsMatch(t, []string{"360p/index.m3u8", "720p/index.m3u8"}, variants)
	for _, v := range variants {
		playlist := filepath.Join(out, v)
		body, err := os.ReadFile(playlist)
		require.NoError(t, err)
		require.Contains(t, string(body), "#EXT-X-PLAYLIST-TYPE:VOD")
		segments, mapURI := uris(t, playlist)
		require.NotEmpty(t, mapURI, "fMP4 needs an init segment")
		require.GreaterOrEqual(t, len(segments), 2, v)
		for _, s := range append(segments, mapURI) {
			require.False(t, filepath.IsAbs(s) || strings.Contains(s, "://"), "relative URI expected: %s", s)
			require.FileExists(t, filepath.Join(filepath.Dir(playlist), s))
		}
	}
}

func TestASmallSilentSourceGetsOneVideoOnlyRendition(t *testing.T) {
	out, _, rungs := transcode(t, testenv.VideoSpec{Seconds: 3, Width: 320, Height: 240})

	require.Equal(t, "240p", rungs[0].Name)
	master, err := os.ReadFile(filepath.Join(out, "master.m3u8"))
	require.NoError(t, err)
	require.Equal(t, 1, strings.Count(string(master), "#EXT-X-STREAM-INF"))
	require.NotContains(t, string(master), "mp4a")
	require.FileExists(t, filepath.Join(out, "240p", "index.m3u8"))
}

func TestTranscodeHLSStopsWhenTheContextEnds(t *testing.T) {
	dir := t.TempDir()
	src := testenv.MakeVideo(t, dir, testenv.VideoSpec{Seconds: 60, Width: 1920, Height: 1080})
	p, err := ProbeFile(context.Background(), src)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	err = TranscodeHLS(ctx, src, filepath.Join(dir, "hls"), p, Ladder(p))

	require.ErrorIs(t, err, context.DeadlineExceeded)
	var exit *ExitError
	require.NotErrorAs(t, err, &exit)
}
```

`internal/ffmpeg/frame_test.go`:

```go
package ffmpeg

import (
	"context"
	"image/png"
	"os"
	"path/filepath"
	"testing"

	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
	"github.com/stretchr/testify/require"
)

func TestPosterTime(t *testing.T) {
	require.Equal(t, 0.0, PosterTime(0.5))
	require.Equal(t, 1.0, PosterTime(5))
	require.Equal(t, 6.0, PosterTime(60))
}

func size(t *testing.T, path string) (int, int) {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	img, err := png.Decode(f)
	require.NoError(t, err)
	return img.Bounds().Dx(), img.Bounds().Dy()
}

func TestExtractFrameScalesDownToMaxWidth(t *testing.T) {
	dir := t.TempDir()
	src := testenv.MakeVideo(t, dir, testenv.VideoSpec{Seconds: 3, Width: 1920, Height: 1080})
	dst := filepath.Join(dir, "frame.png")

	require.NoError(t, ExtractFrame(context.Background(), src, dst, 1, 1280))

	w, h := size(t, dst)
	require.Equal(t, 1280, w)
	require.Equal(t, 720, h)
}

func TestExtractFrameNeverUpscales(t *testing.T) {
	dir := t.TempDir()
	src := testenv.MakeVideo(t, dir, testenv.VideoSpec{Seconds: 2, Width: 640, Height: 360})
	dst := filepath.Join(dir, "frame.png")

	require.NoError(t, ExtractFrame(context.Background(), src, dst, 0, 1280))

	w, h := size(t, dst)
	require.Equal(t, 640, w)
	require.Equal(t, 360, h)
}
```

Run: `go test -race -count=1 ./internal/ffmpeg/`
Expected: a build failure, because `TranscodeHLS`, `ExtractFrame` and `PosterTime` are undefined.

- [ ] **Step 2: Write `hls.go`**

```go
package ffmpeg

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// TranscodeHLS encodes src into an HLS ladder with fMP4 segments (ADR-0045, ADR-0098):
// outDir/master.m3u8 and, per rung, outDir/{name}/index.m3u8 with its init and media segments.
// Segments are 6 s; keyframes are forced every 2 s with scene-cut keyframes off, so boundaries line up
// across renditions.
func TranscodeHLS(ctx context.Context, src, outDir string, p Probe, rungs []Rung) error {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}
	for _, r := range rungs {
		if err := os.MkdirAll(filepath.Join(outDir, r.Name), 0o755); err != nil {
			return err
		}
	}
	args := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y", "-i", src,
		"-filter_complex", scaleGraph(rungs)}
	streams := make([]string, 0, len(rungs))
	for i, r := range rungs {
		n := strconv.Itoa(i)
		args = append(args, "-map", "[v"+n+"]",
			"-c:v:"+n, "libx264", "-profile:v:"+n, "high",
			"-b:v:"+n, strconv.Itoa(r.VideoBitrate),
			"-maxrate:v:"+n, strconv.Itoa(r.MaxRate),
			"-bufsize:v:"+n, strconv.Itoa(2*r.MaxRate))
		entry := "v:" + n
		if p.HasAudio {
			args = append(args, "-map", "0:a:0")
			entry += ",a:" + n
		}
		streams = append(streams, entry+",name:"+r.Name)
	}
	if p.HasAudio {
		args = append(args, "-c:a", "aac", "-b:a", strconv.Itoa(AudioBitrate), "-ac", "2", "-ar", "48000")
	}
	args = append(args,
		"-preset", "veryfast", "-pix_fmt", "yuv420p",
		"-sc_threshold", "0", "-force_key_frames", "expr:gte(t,n_forced*2)",
		"-f", "hls", "-hls_time", "6", "-hls_playlist_type", "vod",
		"-hls_segment_type", "fmp4", "-hls_flags", "independent_segments",
		"-hls_fmp4_init_filename", "init.mp4",
		"-hls_segment_filename", filepath.Join(outDir, "%v", "seg_%05d.m4s"),
		"-master_pl_name", "master.m3u8",
		"-var_stream_map", strings.Join(streams, " "),
		filepath.Join(outDir, "%v", "index.m3u8"))
	_, err := run(ctx, "ffmpeg", args...)
	return err
}

// scaleGraph splits the video into one scaled output per rung: [v0], [v1], …
func scaleGraph(rungs []Rung) string {
	if len(rungs) == 1 {
		return fmt.Sprintf("[0:v]scale=%d:%d[v0]", rungs[0].Width, rungs[0].Height)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "[0:v]split=%d", len(rungs))
	for i := range rungs {
		fmt.Fprintf(&b, "[s%d]", i)
	}
	for i, r := range rungs {
		fmt.Fprintf(&b, ";[s%d]scale=%d:%d[v%d]", i, r.Width, r.Height, i)
	}
	return b.String()
}
```

Where FFmpeg writes the init segment under `var_stream_map` depends on the FFmpeg version. The test checks the layout: every playlist's `EXT-X-MAP` URI and segment URIs must be relative and must resolve next to the playlist. If the init files land in the wrong place, or with the same name for every variant in one folder, set `-hls_fmp4_init_filename` so that each variant gets its own init file next to its playlist. Note the change as a deviation. Ubuntu ships ffmpeg 6.1 and the image (Task 9) ships Debian's 7.x, so prefer flags that both accept.

- [ ] **Step 3: Write `frame.go`**

```go
package ffmpeg

import (
	"context"
	"fmt"
	"math"
)

// PosterTime is when the poster frame is taken: 10 % of the duration, but no earlier than 1 s, or 0 s
// for sources shorter than 1 s (ADR-0099).
func PosterTime(durationSeconds float64) float64 {
	if durationSeconds < 1 {
		return 0
	}
	return math.Max(1, durationSeconds*0.1)
}

// ExtractFrame writes the frame at atSeconds to dstPNG, scaled to at most maxWidth wide with the aspect
// ratio kept and never upscaled (ADR-0099).
func ExtractFrame(ctx context.Context, src, dstPNG string, atSeconds float64, maxWidth int) error {
	_, err := run(ctx, "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-ss", fmt.Sprintf("%.3f", atSeconds), "-i", src, "-frames:v", "1",
		"-vf", fmt.Sprintf("scale='min(%d,iw)':-2", maxWidth), dstPNG)
	return err
}
```

- [ ] **Step 4: Run the tests and commit**

Run: `go test -race -count=1 ./internal/ffmpeg/ && go vet ./... && gofmt -l .`
Expected: PASS, in under 2 minutes.

```bash
git add media-processing
git commit -m "feat(media-processing): HLS fMP4 ladder transcoding and poster frames"
```

---

### Task 6: The job runner

**Files:**
- Create: in `media-processing/internal/jobs/`, `registry.go`, `runner.go` and `purge.go`
- Test: in the same directory, `runner_test.go` and `purge_test.go`

**Interfaces:**
- Consumes:
  * from Task 2: `UpsertJob`, `StartAttempt`, `FinishJob`, `RecordError`, `IsTombstoned`, `AddTombstone` and `PurgeTombstones`;
  * from Task 4: `ffmpeg.ErrInvalidInput` and `ffmpeg.ErrUnsupportedFormat`;
  * from the messaging library: `outbox.Outbox`/`Tx`, `event.ParseMetadata/IsTombstone/Permanent/IsPermanent` and `producer.Options`.
- Produces:
  * `var ErrDeleted`
  * `type Result struct { Topic string; Message proto.Message }`
  * `type InputError struct { Reason commonv1.FailureReason; Detail string }`
  * `InputErrorFor(err error) error`, which maps the ffmpeg input errors to `*InputError` and returns any other error unchanged
  * `type Spec struct { Name string; MaxAttempts int; OutputPrefix func(uuid.UUID) string; Work func(context.Context, Job) (Result, error); Failure func(job Job, reason commonv1.FailureReason, detail string, attempts int) Result }`
  * `type Media interface { DeletePrefix(ctx context.Context, prefix string) error }`
  * `NewRunner(spec Spec, pool *pgxpool.Pool, ob *outbox.Outbox, media Media, log *slog.Logger) *Runner`, with `(*Runner).HandleUploaded` and `(*Runner).HandleDeleted`, both `consumer.Handler`s
  * `type PurgeConfig struct { Interval, InitialDelay, Retention time.Duration; BatchSize int }`, `DefaultPurgeConfig()` and `RunTombstonePurger(ctx, pool, PurgeConfig, log)`

The handler steps (spec §5.3 and §5.5):

| Step | What happens |
|---|---|
| Parse | Parse errors, a nil value and an invalid `video_id` are permanent: the record goes to the DLT. |
| `begin` (one outbox transaction) | Tombstoned → nothing to do. Otherwise upsert the job and lock it. Not RUNNING → a duplicate. `attempts ≥ MaxAttempts` → FAILED plus a failure result (`ATTEMPTS_EXHAUSTED`). Otherwise `attempts + 1`, then **commit**. |
| Work | Runs under a child context that is registered for cancellation. |
| The context was cancelled with `ErrDeleted` | Delete this deployable's prefix and return nil. |
| `*InputError` | Publish FAILED plus a failure result with that reason and the attempt count. |
| Other error | Record `last_error`, then return the error, so the consumer retries. |
| Success | Publish SUCCEEDED plus the result. |
| `publish` (one outbox transaction) | Tombstoned → publish nothing, then delete the prefix after the transaction. Otherwise finish the job and append the result, keyed by the video ID. |

- [ ] **Step 1: Write the failing runner test**

`internal/jobs/runner_test.go`:

```go
package jobs

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	commonv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/common/v1"
	mediaprocessingv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/mediaprocessing/v1"
	videov1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/video/v1"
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
```

`HandleDeleted` is fed the same malformed records. All four are invalid for it too: the bytes `0xff 0x01` are not a valid message, and the other cases fail on the headers, the video ID or the nil value.

`purge_test.go`:

```go
package jobs

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestThePurgerDeletesOldTombstonesInBatches(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool := openPool(t)
	var old []uuid.UUID
	for i := 0; i < 5; i++ {
		id := uuid.New()
		old = append(old, id)
		require.NoError(t, AddTombstone(ctx, pool, id))
	}
	_, err := pool.Exec(ctx, "update tombstones set deleted_at = now() - interval '40 days'")
	require.NoError(t, err)
	fresh := uuid.New()
	require.NoError(t, AddTombstone(ctx, pool, fresh))

	go RunTombstonePurger(ctx, pool, PurgeConfig{Interval: time.Hour, InitialDelay: 10 * time.Millisecond,
		Retention: 35 * 24 * time.Hour, BatchSize: 2}, slog.Default())

	require.Eventually(t, func() bool {
		var n int
		_ = pool.QueryRow(ctx, "select count(*) from tombstones").Scan(&n)
		return n == 1
	}, 10*time.Second, 50*time.Millisecond)
	kept, err := IsTombstoned(ctx, pool, fresh)
	require.NoError(t, err)
	require.True(t, kept)
}

func TestDefaultPurgeConfigIsADR0096(t *testing.T) {
	c := DefaultPurgeConfig()
	require.Equal(t, 24*time.Hour, c.Interval)
	require.Equal(t, time.Minute, c.InitialDelay)
	require.Equal(t, 35*24*time.Hour, c.Retention)
}
```

Run: `go test -race -count=1 ./internal/jobs/`
Expected: a build failure, because `NewRunner` and the rest are undefined.

- [ ] **Step 2: Write `registry.go`**

```go
package jobs

import (
	"context"
	"sync"

	"github.com/google/uuid"
)

// registry maps a video to the cancel function of its job running in this process (spec §5.5).
type registry struct {
	mu      sync.Mutex
	cancels map[uuid.UUID]context.CancelCauseFunc
}

func newRegistry() *registry { return &registry{cancels: map[uuid.UUID]context.CancelCauseFunc{}} }

func (r *registry) register(id uuid.UUID, cancel context.CancelCauseFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cancels[id] = cancel
}

func (r *registry) unregister(id uuid.UUID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.cancels, id)
}

// cancel stops the video's running job with cause ErrDeleted and reports whether one was running.
func (r *registry) cancel(id uuid.UUID) bool {
	r.mu.Lock()
	cancel, ok := r.cancels[id]
	r.mu.Unlock()
	if ok {
		cancel(ErrDeleted)
	}
	return ok
}
```

- [ ] **Step 3: Write `runner.go`**

```go
package jobs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	commonv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/common/v1"
	videov1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/video/v1"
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

	job, proceed, err := r.begin(ctx, id, msg.GetVideo().GetVersion(), msg.GetSourceKey())
	if err != nil || !proceed {
		return err
	}
	jobCtx, cancel := context.WithCancelCause(ctx)
	r.running.register(id, cancel)
	defer func() {
		r.running.unregister(id)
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
	return s[:maxDetail]
}
```

`truncate` may cut a multi-byte UTF-8 character. Use `strings.ToValidUTF8(s[:maxDetail], "")` so the protobuf string stays valid UTF-8, because proto3 rejects invalid UTF-8 at marshal time.

- [ ] **Step 4: Write `purge.go`**

```go
package jobs

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PurgeConfig controls the tombstone purge (ADR-0096).
type PurgeConfig struct {
	Interval     time.Duration
	InitialDelay time.Duration
	Retention    time.Duration
	BatchSize    int
}

// DefaultPurgeConfig: daily, first after 1 minute (ADR-0088), 35-day retention (ADR-0096).
func DefaultPurgeConfig() PurgeConfig {
	return PurgeConfig{Interval: 24 * time.Hour, InitialDelay: time.Minute, Retention: 35 * 24 * time.Hour, BatchSize: 1000}
}

// RunTombstonePurger deletes old tombstones in batches until ctx is done.
func RunTombstonePurger(ctx context.Context, pool *pgxpool.Pool, cfg PurgeConfig, log *slog.Logger) {
	timer := time.NewTimer(cfg.InitialDelay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		cutoff := time.Now().Add(-cfg.Retention)
		for {
			n, err := PurgeTombstones(ctx, pool, cutoff, cfg.BatchSize)
			if err != nil {
				if ctx.Err() == nil {
					log.Warn("tombstone purge failed; will retry next interval", "err", err)
				}
				break
			}
			if n < int64(cfg.BatchSize) {
				break
			}
		}
		timer.Reset(cfg.Interval)
	}
}
```

- [ ] **Step 5: Run the tests and commit**

Run: `go test -race -count=1 ./internal/jobs/ && go vet ./... && gofmt -l .`
Expected: PASS.

```bash
git add media-processing
git commit -m "feat(media-processing): job runner with attempts, deletion and tombstone purge"
```

---

### Task 7: Transcoder and thumbnailer work

**Files:**
- Create: `media-processing/internal/topic/topic.go`
- Create: `media-processing/internal/transcode/transcode.go`, `media-processing/internal/thumbnail/thumbnail.go`
- Test: `media-processing/internal/transcode/transcode_test.go`, `media-processing/internal/thumbnail/thumbnail_test.go`

**Interfaces:**
- Consumes:
  * from Task 3: `storage.Bucket.Download/UploadDir/UploadFile` and `storage.ErrNotFound`;
  * from Tasks 4 and 5: `ffmpeg.ProbeFile`, `Ladder`, `TranscodeHLS`, `ExtractFrame`, `PosterTime` and `Limiter`;
  * from Task 6: `jobs.Job`, `Result`, `InputError`, `InputErrorFor` and `Spec`.
- Produces:
  * the `topic` constants `VideoUploaded`, `VideoDeleted`, `TranscodingCompleted`, `TranscodingFailed`, `ThumbnailGenerated` and `ThumbnailFailed`
  * `transcode.Transcoder{Uploads, Media *storage.Bucket; Limiter *ffmpeg.Limiter; WorkDir string; MinTimeout time.Duration; TimeoutFactor float64}`, with:
    * the methods `Work`, `Timeout(durationSeconds) time.Duration` and `Spec(maxAttempts int) jobs.Spec`
    * the functions `OutputPrefix(uuid) string`, `MasterKey(uuid) string` and `Failure(...) jobs.Result`
  * `thumbnail.Thumbnailer{Uploads, Media *storage.Bucket; Limiter *ffmpeg.Limiter; WorkDir string; Timeout time.Duration}`, with:
    * the methods `Work` and `Spec(maxAttempts int) jobs.Spec`
    * the functions `OutputPrefix(uuid)` and `PosterKey(uuid)`
    * the constants `MaxWidth = 1280` and `JPEGQuality = 85`

- [ ] **Step 1: Write the topic constants**

```go
// Package topic names the topics Media Processing consumes and produces (spec §3.2).
package topic

const (
	VideoUploaded        = "video.video-uploaded.v1"
	VideoDeleted         = "video.video-deleted.v1"
	TranscodingCompleted = "media-processing.transcoding-completed.v1"
	TranscodingFailed    = "media-processing.transcoding-failed.v1"
	ThumbnailGenerated   = "media-processing.thumbnail-generated.v1"
	ThumbnailFailed      = "media-processing.thumbnail-failed.v1"
)
```

- [ ] **Step 2: Write the failing transcoder test**

`internal/transcode/transcode_test.go`:

```go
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
```

Run: `go test -race -count=1 ./internal/transcode/`
Expected: a build failure, because `Transcoder` is undefined.

- [ ] **Step 3: Write `transcode.go`**

```go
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
	encodeCtx, cancel := context.WithTimeoutCause(ctx, timeout, fmt.Errorf("transcoding timed out after %s", timeout))
	defer cancel()
	out := filepath.Join(dir, "hls")
	if err := t.Limiter.Do(encodeCtx, func() error {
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
```

Run: `go test -race -count=1 ./internal/transcode/`
Expected: PASS.

- [ ] **Step 4: Write the failing thumbnailer test**

`internal/thumbnail/thumbnail_test.go`:

```go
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
```

Run: `go test -race -count=1 ./internal/thumbnail/`
Expected: a build failure, because `Thumbnailer` is undefined.

- [ ] **Step 5: Write `thumbnail.go`**

```go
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
	frameCtx, cancel := context.WithTimeoutCause(ctx, t.Timeout, fmt.Errorf("thumbnail timed out after %s", t.Timeout))
	defer cancel()
	frame := filepath.Join(dir, "frame.png")
	if err := t.Limiter.Do(frameCtx, func() error {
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
```

- [ ] **Step 6: Run the tests and commit**

Run: `go test -race -count=1 ./internal/transcode/ ./internal/thumbnail/ && go vet ./... && gofmt -l .`
Expected: PASS.

```bash
git add media-processing
git commit -m "feat(media-processing): transcoder and thumbnailer work"
```

---

### Task 8: Wiring, binaries, telemetry and an end-to-end test

**Files:**
- Create: `media-processing/internal/telemetry/telemetry.go`
- Create: `media-processing/internal/app/app.go`
- Modify: `media-processing/internal/transcode/transcode.go` (add `Deployable()`)
- Modify: `media-processing/internal/thumbnail/thumbnail.go` (add `Deployable()`)
- Create: `media-processing/cmd/transcoder/main.go`, `media-processing/cmd/thumbnailer/main.go`
- Test: `media-processing/internal/app/app_test.go` (package `app_test`)

**Interfaces:**
- Consumes: everything above, plus the messaging library's `outbox`, `consumer`, `breaker` and `producer`.
- Produces:
  * `telemetry.Setup(ctx, service string) (shutdown func(context.Context) error, err error)`
  * `app.Deps{Config config.Config; Uploads, Media *storage.Bucket; Limiter *ffmpeg.Limiter; Log *slog.Logger}`
  * `app.Deployable{Name string; Spec func(Deps) jobs.Spec}`
  * `app.Run(ctx, cfg config.Config, d Deployable, log *slog.Logger) error`, which blocks until ctx is done
  * `transcode.Deployable()` and `thumbnail.Deployable()`

- [ ] **Step 1: Write `telemetry.go`**

```go
// Package telemetry sets up OpenTelemetry (ADR-0068). The W3C propagator is always installed so that
// trace context flows through the outbox; exporters run only when OTEL_EXPORTER_OTLP_ENDPOINT is set
// (the exporters read the standard OTEL_* variables themselves).
package telemetry

import (
	"context"
	"errors"
	"os"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func Setup(ctx context.Context, service string) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" {
		return func(context.Context) error { return nil }, nil
	}
	res := resource.NewSchemaless(attribute.String("service.name", service))
	traces, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, err
	}
	metrics, err := otlpmetrichttp.New(ctx)
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(traces), sdktrace.WithResource(res))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metrics)), sdkmetric.WithResource(res))
	otel.SetTracerProvider(tp)
	otel.SetMeterProvider(mp)
	return func(ctx context.Context) error { return errors.Join(tp.Shutdown(ctx), mp.Shutdown(ctx)) }, nil
}
```

- [ ] **Step 2: Write `app.go`**

```go
// Package app wires a deployable: database, outbox, storage, the two consumers, the tombstone purge
// and the health endpoint (spec §5).
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/consumer"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/outbox"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/producer"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/config"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/db"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/ffmpeg"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/jobs"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/storage"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/telemetry"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/topic"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Deps are what a deployable's work needs.
type Deps struct {
	Config  config.Config
	Uploads *storage.Bucket
	Media   *storage.Bucket
	Limiter *ffmpeg.Limiter
	Log     *slog.Logger
}

// Deployable is the transcoder or the thumbnailer. Name is its schema, consumer group and producer name.
type Deployable struct {
	Name string
	Spec func(Deps) jobs.Spec
}

// Run starts the deployable and blocks until ctx is done, then stops consumers before closing the
// outbox, Kafka client and pool.
func Run(ctx context.Context, cfg config.Config, d Deployable, log *slog.Logger) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	shutdownTelemetry, err := telemetry.Setup(ctx, d.Name)
	if err != nil {
		return fmt.Errorf("telemetry: %w", err)
	}
	defer func() {
		sctx, scancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer scancel()
		_ = shutdownTelemetry(sctx)
	}()

	pool, err := db.Open(ctx, cfg.DatabaseURL, d.Name)
	if err != nil {
		return err
	}
	defer pool.Close()
	client, err := kgo.NewClient(append(producer.Options(producer.DefaultConfig()), kgo.SeedBrokers(cfg.KafkaBrokers...))...)
	if err != nil {
		return err
	}
	defer client.Close()
	ob, err := outbox.New(pool, client, d.Name, outbox.DefaultConfig(), log)
	if err != nil {
		return err
	}

	storageBreaker := breaker.New("storage", breaker.DefaultConfig(), log)
	s3 := storage.New(storage.Config{Endpoint: cfg.S3Endpoint, Region: cfg.S3Region,
		AccessKey: cfg.S3AccessKey, SecretKey: cfg.S3SecretKey}, storageBreaker)
	deps := Deps{Config: cfg, Uploads: s3.Bucket(cfg.UploadsBucket), Media: s3.Bucket(cfg.MediaBucket),
		Limiter: ffmpeg.NewLimiter(cfg.FFmpegConcurrency), Log: log}
	runner := jobs.NewRunner(d.Spec(deps), pool, ob, deps.Media, log)

	uploaded, err := newConsumer(cfg, d.Name, topic.VideoUploaded, runner.HandleUploaded, log)
	if err != nil {
		return err
	}
	deleted, err := newConsumer(cfg, d.Name+"-cleanup", topic.VideoDeleted, runner.HandleDeleted, log)
	if err != nil {
		return err
	}
	uploaded.PauseWhileOpen(storageBreaker)
	deleted.PauseWhileOpen(storageBreaker)

	listener, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	var wg sync.WaitGroup
	wg.Go(func() { ob.Run(ctx) })
	wg.Go(func() { jobs.RunTombstonePurger(ctx, pool, jobs.DefaultPurgeConfig(), log) })
	wg.Go(func() { uploaded.Run(ctx) })
	wg.Go(func() { deleted.Run(ctx) })
	serveErr := make(chan error, 1)
	go func() {
		if err := srv.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
		}
	}()
	log.Info("started", "deployable", d.Name, "health", listener.Addr().String())

	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-serveErr:
		cancel()
	}
	sctx, scancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer scancel()
	_ = srv.Shutdown(sctx)
	wg.Wait()
	log.Info("stopped", "deployable", d.Name)
	return runErr
}

func newConsumer(cfg config.Config, group, topicName string, h consumer.Handler, log *slog.Logger) (*consumer.Consumer, error) {
	c := consumer.DefaultConfig(group, topicName)
	c.ClientOptions = []kgo.Opt{kgo.SeedBrokers(cfg.KafkaBrokers...)}
	return consumer.New(c, h, log)
}
```

`sync.WaitGroup.Go` needs Go 1.25 or later; the module targets 1.26.

- [ ] **Step 3: Add `Deployable()` to both work packages**

Append to `transcode.go` (import `.../internal/app`):

```go
// Deployable is the transcoder binary's configuration.
func Deployable() app.Deployable {
	return app.Deployable{Name: "transcoder", Spec: func(d app.Deps) jobs.Spec {
		t := &Transcoder{Uploads: d.Uploads, Media: d.Media, Limiter: d.Limiter, WorkDir: d.Config.WorkDir,
			MinTimeout: d.Config.TranscodeMinTimeout, TimeoutFactor: d.Config.TranscodeTimeoutFactor}
		return t.Spec(d.Config.MaxAttempts)
	}}
}
```

Append to `thumbnail.go`:

```go
// Deployable is the thumbnailer binary's configuration.
func Deployable() app.Deployable {
	return app.Deployable{Name: "thumbnailer", Spec: func(d app.Deps) jobs.Spec {
		t := &Thumbnailer{Uploads: d.Uploads, Media: d.Media, Limiter: d.Limiter, WorkDir: d.Config.WorkDir,
			Timeout: d.Config.ThumbnailTimeout}
		return t.Spec(d.Config.MaxAttempts)
	}}
}
```

- [ ] **Step 4: Write the binaries**

`cmd/transcoder/main.go`:

```go
// Command transcoder turns each uploaded video into an HLS ladder (spec §5.3).
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/app"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/config"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/transcode"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "transcoder")
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		log.Error("invalid configuration", "err", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := app.Run(ctx, cfg, transcode.Deployable(), log); err != nil {
		log.Error("transcoder failed", "err", err)
		os.Exit(1)
	}
}
```

`cmd/thumbnailer/main.go` is the same, with `thumbnailer`, `thumbnail.Deployable()` and the doc comment "Command thumbnailer makes one poster JPEG per uploaded video (spec §5.4)."

- [ ] **Step 5: Write the end-to-end test**

`internal/app/app_test.go`:

```go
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
```

Run: `go test -race -count=1 ./internal/app/`
Expected: PASS within a few minutes. Also run `go build ./cmd/...`, which should succeed.

- [ ] **Step 6: Run everything and commit**

Run: `go vet ./... && gofmt -l . && go test -race -count=1 -p 1 ./...`
Expected: no vet or gofmt output, and every package PASSES.

```bash
git add media-processing
git commit -m "feat(media-processing): transcoder and thumbnailer binaries with telemetry and an end-to-end test"
```

---

### Task 9: Image, README and CI image build

**Files:**
- Create: `media-processing/Dockerfile`
- Create: `media-processing/README.md`
- Modify: `.github/workflows/media-processing.yml` (add an `image` job)

**Interfaces:**
- Produces: one image with `transcoder`, `thumbnailer` and `ffmpeg` (ADR-0105). Compose (phase 1d) builds it with `docker build -f media-processing/Dockerfile .` from the repository root. The default command is `transcoder`; the thumbnailer container sets `command: ["thumbnailer"]`.

- [ ] **Step 1: Write the Dockerfile**

```dockerfile
# syntax=docker/dockerfile:1
# Build from the repository root: docker build -f media-processing/Dockerfile .
# One image holds both binaries and ffmpeg (ADR-0105); each container picks its command.
FROM golang:1.26-trixie AS build
WORKDIR /src
COPY contracts/go contracts/go
COPY libs/go/messaging libs/go/messaging
COPY media-processing media-processing
WORKDIR /src/media-processing
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /out/transcoder ./cmd/transcoder \
 && CGO_ENABLED=0 go build -trimpath -o /out/thumbnailer ./cmd/thumbnailer

FROM debian:trixie-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ffmpeg ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --no-create-home app
COPY --from=build /out/transcoder /out/thumbnailer /usr/local/bin/
USER app
ENV WORK_DIR=/tmp
EXPOSE 8080
CMD ["transcoder"]
```

Run: `docker build -f media-processing/Dockerfile -t media-processing:dev .`
Expected: the build succeeds. Then:

Run: `docker run --rm media-processing:dev ffmpeg -version | head -1`
Expected: an `ffmpeg version 7…` line.

Run: `timeout 30 docker run --rm media-processing:dev thumbnailer 2>&1 | head -5 || true`
Expected: a JSON log line saying `thumbnailer failed`, with a connection error to `localhost:5432`. There is no database inside the container, so this shows the binary starts and reads its configuration.

- [ ] **Step 2: Write `README.md`**

```markdown
# media-processing

Media Processing (spec `docs/superpowers/specs/2026-10-23-phase-1-video-pipeline-design.md` §5): two Go
binaries in one image (ADR-0105).

| Binary | Consumes (group) | Publishes | Writes |
|---|---|---|---|
| `transcoder` | `video.video-uploaded.v1` (`transcoder`), `video.video-deleted.v1` (`transcoder-cleanup`) | `TranscodingCompleted`, `TranscodingFailed` | `media/{id}/hls/…` |
| `thumbnailer` | `video.video-uploaded.v1` (`thumbnailer`), `video.video-deleted.v1` (`thumbnailer-cleanup`) | `ThumbnailGenerated`, `ThumbnailFailed` | `media/{id}/thumbnails/poster.jpg` |

Each binary uses its own schema (named after it) in the `media` database: `jobs`, `tombstones`, and
the messaging library's outbox and inbox tables.

## How a job runs

1. Skip the job if the video is tombstoned or the job has already finished.
2. Count an attempt and commit it.
3. Download the source and run `ffprobe`. A bad input publishes a failure at once.
4. Run `ffmpeg` under a timeout and the bulkhead.
5. Upload the outputs.
6. Publish the result, unless the video was deleted meanwhile.

Transient errors are retried by the consumer, up to 3 attempts (ADR-0095). Deleting a video records a
tombstone, cancels a running job in the same process, and deletes the deployable's prefix.

## Tests

Docker and `ffmpeg`/`ffprobe` on `PATH` are required (`sudo apt install -y ffmpeg`).

    go test -race -count=1 -p 1 ./...

## Image

    docker build -f media-processing/Dockerfile -t media-processing .   # from the repository root
    docker run media-processing transcoder    # or: thumbnailer

## Configuration

| Variable | Default | Notes |
|---|---|---|
| `KAFKA_BROKERS` | `localhost:29092` | comma-separated |
| `DATABASE_URL` | `postgres://media:media@localhost:5432/media?sslmode=disable` | the schema is chosen by the binary |
| `S3_ENDPOINT`, `S3_REGION` | `http://localhost:8333`, `us-east-1` | |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | `devaccesskey`, `devsecretkey` | dev only |
| `UPLOADS_BUCKET`, `MEDIA_BUCKET` | `uploads`, `media` | |
| `FFMPEG_CONCURRENCY` | `1` | bulkhead (ADR-0105) |
| `MAX_ATTEMPTS` | `3` | ADR-0095 |
| `TRANSCODE_MIN_TIMEOUT`, `TRANSCODE_TIMEOUT_FACTOR` | `10m`, `3` | `max(min, factor × duration)` (ADR-0095) |
| `THUMBNAIL_TIMEOUT` | `2m` | |
| `WORK_DIR` | the OS temp dir | |
| `HTTP_ADDR` | `:8080` | `GET /healthz` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | enables trace and metric export (ADR-0068) |
```

- [ ] **Step 3: Build the image in CI**

Append to `.github/workflows/media-processing.yml`:

```yaml
  image:
    runs-on: ubuntu-latest
    timeout-minutes: 20
    steps:
      - uses: actions/checkout@v5
      - run: docker build -f media-processing/Dockerfile -t media-processing:ci .
      - run: docker run --rm media-processing:ci ffmpeg -version
```

- [ ] **Step 4: Commit**

```bash
git add media-processing .github/workflows/media-processing.yml
git commit -m "feat(media-processing): image with ffmpeg, README and CI image build"
```
