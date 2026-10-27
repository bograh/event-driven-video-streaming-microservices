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
| `DATABASE_URL` | `postgres://media:media@localhost:15432/media?sslmode=disable` | the schema is chosen by the binary |
| `S3_ENDPOINT`, `S3_REGION` | `http://localhost:8333`, `us-east-1` | |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | `devaccesskey`, `devsecretkey` | dev only |
| `UPLOADS_BUCKET`, `MEDIA_BUCKET` | `uploads`, `media` | |
| `FFMPEG_CONCURRENCY` | `1` | bulkhead (ADR-0105) |
| `MAX_ATTEMPTS` | `3` | ADR-0095; at most `4`, since the consumer delivers a record at most 5 times (ADR-0086) |
| `TRANSCODE_MIN_TIMEOUT`, `TRANSCODE_TIMEOUT_FACTOR` | `10m`, `3` | `max(min, factor × duration)` (ADR-0095) |
| `THUMBNAIL_TIMEOUT` | `2m` | |
| `WORK_DIR` | the OS temp dir | |
| `HTTP_ADDR` | `:8080` | `GET /healthz` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | enables trace and metric export (ADR-0068) |
