# video

The Video service (spec `docs/superpowers/specs/2026-10-23-phase-1-video-pipeline-design.md` §4): uploads,
the video lifecycle, the catalogue, and the consumers and sweepers that drive it.

## Run the tests

Docker must be running (Testcontainers starts Postgres, Kafka and SeaweedFS).

    (cd contracts/java && ./mvnw -B -q install -DskipTests)
    (cd libs/java/messaging && ./mvnw -B -q install -DskipTests)
    cd video && ./mvnw -B verify

## Run locally

Start the stack (`deploy/compose/up.sh`), then `./mvnw spring-boot:run`. The defaults point at the
compose host ports. The image: `docker build -f video/Dockerfile .` from the repository root.

## API

Identity comes from the gateway's `X-User-Id` and `X-User-Roles` headers (provisional, spec §4.2).
Errors are RFC 9457 problem details.

| Method and path | Who | Result |
|---|---|---|
| `POST /videos` | user | 201: the video and pre-signed part URLs |
| `POST /videos/{id}/complete-upload` | owner | 202: PROCESSING |
| `GET /videos/{id}` | public if READY, else owner | the video |
| `GET /videos?cursor=&limit=` | public | READY videos, newest first (`limit` ≤ 50, default 20) |
| `GET /me/videos?cursor=&limit=` | user | the caller's videos except DELETED |
| `PATCH /videos/{id}` | owner | changed details |
| `DELETE /videos/{id}` | owner | 204 |
| `GET /videos/{id}/playback` | public | `{url: "/media/{id}/hls/master.m3u8"}` when READY |

## Events

Every change writes its event and the full state (`video.video-state.v1`, compacted) through the
outbox. A deletion writes a tombstone. It consumes the media-processing results (group `video`) and its
own `VideoDeleted` (group `video-upload-cleanup`, ADR-0102).

## Settings

| Property | Default | ADR |
|---|---|---|
| `streaming.storage.endpoint` | `http://localhost:8333` | |
| `streaming.storage.public-endpoint` | `http://localhost:8333` (pre-signed URLs) | |
| `streaming.video.upload.max-size` / `part-size` / `max-parts` / `url-ttl` | 2GB / 64MB / 32 / 1h | 0101 |
| `streaming.video.orphans.expire-after` / `interval` / `batch-size` | 24h / 15m / 100 | 0101 |
| `streaming.video.watchdog.threshold` / `interval` / `batch-size` | 2h / 1m / 100 | 0095 |
