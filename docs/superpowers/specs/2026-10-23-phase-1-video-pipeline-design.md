# Phase 1 — Video pipeline: design

**Status:** draft for review · **Date:** 2026-10-23 · **Decision-maker:** Bernard Ograh

**Builds on:** the architecture spec (`2026-10-22-event-driven-video-streaming-architecture-design.md`, §6.1–6.5, §7, §8) and ADRs 0001–0106. The phase 1 decisions are ADRs 0094–0106.

## 1. Scope

Phase 1 delivers the video pipeline end to end on the local stack:

* **Upload:** create a video, upload the source through pre-signed multipart PUTs, then complete the upload.
* **Processing:** transcode to HLS (fMP4) and generate a thumbnail in parallel (fan-out). Video fans the results back in, ending in READY or FAILED.
* **Failure handling:**
  * failed and timed-out transcodes, with attempts and a watchdog;
  * late successes;
  * orphan expiry.
* **Deletion:** delete a video, and each writer cleans up its own storage.
* **Playback:** a playback URL, a read-only `/media` route and a dev-only HLS test player.
* **Gateway:** routing with a dev-only stub identity.

Out of scope: real authentication (phase 2), notifications (phase 3), views and likes (phase 4), and the replay tooling (phase 5).

## 2. Components and work breakdown

| Sub-phase | Delivers | Plan |
|---|---|---|
| **1a** | Contracts for video and media-processing events; the topic manifest; **outbox tombstone support** in both messaging libraries (§3.4) | `2026-10-23-phase-1a-…` |
| **1b** | The **Video** service (Spring Boot 4.1.2): API, lifecycle, consumers, sweepers, storage | `…-phase-1b-…` |
| **1c** | **Media Processing** (Go): `cmd/transcoder` and `cmd/thumbnailer` | `…-phase-1c-…` |
| **1d** | The **gateway** (Boot 4.0.9 + Spring Cloud 2025.1.4, ADR-0106): routes, stub identity, `/media`, dev player. Compose wiring, an end-to-end test, CI | `…-phase-1d-…` |

Each sub-phase has its own plan, branch and PR, in order. 1b and 1c both depend on 1a only, and 1d needs all three.

## 3. Contracts and topics (1a)

### 3.1 Protobuf packages

All files live under `contracts/proto/streaming/`. They are linted with `STANDARD` and checked for breaking changes with `FILE` (ADR-0011).

* **`common/v1/media.proto`**
  * `enum FailureReason`: `FAILURE_REASON_UNSPECIFIED`, `INVALID_INPUT`, `UNSUPPORTED_FORMAT`, `PROCESSING_ERROR`, `ATTEMPTS_EXHAUSTED`, `TIMED_OUT` (ADR-0094).
  * `message Rendition { string name = 1; int32 width = 2; int32 height = 3; int32 bandwidth_bps = 4; }`
* **`video/v1/video.proto`**
  * `enum VideoStatus`: `VIDEO_STATUS_UNSPECIFIED`, `AWAITING_UPLOAD`, `PROCESSING`, `READY`, `FAILED`, `EXPIRED`, `DELETED` (ADR-0097).
  * `message Video` holds the full state (ADR-0026, ADR-0060):

    | Field | Type | Notes |
    |---|---|---|
    | `video_id` | string | |
    | `owner_id` | string | |
    | `title` | string | |
    | `description` | string | |
    | `status` | VideoStatus | |
    | `version` | int64 | |
    | `created_at` | `google.protobuf.Timestamp` | |
    | `updated_at` | `google.protobuf.Timestamp` | |
    | `thumbnail_key` | optional string | ADR-0104 |
    | `master_playlist_key` | optional string | e.g. `{id}/hls/master.m3u8` |
    | `renditions` | repeated Rendition | |
    | `duration_seconds` | double | |
    | `failure_reason` | FailureReason | |
    | `failure_detail` | string | |

  * Event messages, each wrapping the state, one per topic (ADR-0031):
    * `VideoUploaded { Video video = 1; string source_key = 2; }`
    * `VideoReady { Video video = 1; }`
    * `VideoProcessingFailed { Video video = 1; }`
    * `VideoDetailsChanged { Video video = 1; }`
    * `VideoDeleted { Video video = 1; }`
  * The state topic's value is a bare `Video`. A deletion writes a null value.
* **`mediaprocessing/v1/results.proto`**. Every result carries `video_id` and `video_version`, the version of the `VideoUploaded` it answers (ADR-0060).
  * `TranscodingCompleted { video_id; video_version; master_playlist_key; repeated Rendition renditions; double duration_seconds; }`
  * `TranscodingFailed { video_id; video_version; FailureReason reason; string detail; int32 attempts; }`
  * `ThumbnailGenerated { video_id; video_version; thumbnail_key; int32 width; int32 height; }`
  * `ThumbnailFailed { video_id; video_version; FailureReason reason; string detail; }`

### 3.2 Topics (added to `deploy/compose/kafka/topics.conf`)

* **Event topics:** every topic in the architecture spec's §5.2 that has the prefix `video.` or `media-processing.`. They use the ADR-0078 defaults.
* **The state topic:** `video.video-state.v1` is compacted.
* **Consumer groups**, each with `.dlt` and `.redrive` topics per consumed topic:

| Group | Consumes |
|---|---|
| `transcoder` | `video.video-uploaded.v1` |
| `thumbnailer` | `video.video-uploaded.v1` |
| `transcoder-cleanup` | `video.video-deleted.v1` |
| `thumbnailer-cleanup` | `video.video-deleted.v1` |
| `video` | the four `media-processing.*` result topics |
| `video-upload-cleanup` | `video.video-deleted.v1` (ADR-0102) |

### 3.3 Generated code

The Java contracts jar and the Go contracts module are regenerated (ADR-0079). The `Probe` smoke message stays.

### 3.4 Outbox tombstones (library change)

ADR-0065 requires a null-value tombstone on the state topic when an entity is deleted, but `outbox_events.payload` is `NOT NULL` in both libraries. Both libraries make the same change:

* A migration, `V2` in Java and `00002` in Go, makes `payload` and `event_type` nullable. ADR-0091 keeps the tables identical.
* Java adds `Outbox.appendTombstone(topic, key)`, and Go adds `(*Tx).AppendTombstone(ctx, topic, key)`. Both write a row with a null payload.
* The publisher sends a record with a nil value. It still has `event-id`, `occurred-at`, `producer` and `traceparent`, but no `event-type`.
* `EventMetadata` / `ParseMetadata` treat `event-type` as optional only for a null-value record.

## 4. Video service (1b)

### 4.1 Build

* `video/` is a Spring Boot 4.1.2 application with Java 25 and Maven.
* Dependencies: `libs/java/messaging`, the contracts jar, Spring Web MVC, JDBC (`JdbcClient`), Flyway, the AWS SDK v2 S3 client (pre-signer, multipart), Resilience4j and the OpenTelemetry starter.
* Package `com.bograh.streaming.video`. A multi-stage Dockerfile builds the contracts and the library first (ADR-0041).

### 4.2 Identity

The gateway sets `X-User-Id` and `X-User-Roles` (comma-separated) and strips them from client requests. These names are **provisional**: phase 2 decides the final header and claim names (spec §4.5). Video trusts them (ADR-0017).

* A missing `X-User-Id` on an authenticated endpoint returns 401.
* An owner check failure returns 404, to avoid revealing that the video exists.

### 4.3 API

All payloads are JSON, and errors are RFC 9457 problem details.

| Method and path | Who | Behaviour |
|---|---|---|
| `POST /videos` | authenticated | `{title, description?, sizeBytes, contentType}`. Validates title (1–200 characters), description (at most 5,000), `0 < sizeBytes ≤ 2 GiB` and that `contentType` starts with `video/`. Creates an AWAITING_UPLOAD video and starts the multipart upload at `uploads/{id}/source`. Returns 201 `{video, upload: {partSizeBytes, parts:[{partNumber, url}], expiresAt}}`. There are `ceil(size / 64 MiB)` parts (at most 32), and URLs expire after 1 h (ADR-0101). |
| `POST /videos/{id}/complete-upload` | owner | `{parts:[{partNumber, etag}]}`. Completes the multipart upload, then HEADs the object; a size mismatch returns 422. It moves the video to PROCESSING, bumps the version and writes `VideoUploaded` and the state to the outbox. Returns 202 with the video. Retrying in PROCESSING returns 202 with no change, and other states return 409. |
| `GET /videos/{id}` | public if READY; the owner for any state except DELETED | The video. |
| `GET /videos?cursor=&limit=` | public | READY videos, newest first, using keyset pagination on `(created_at, id)`. `limit` is at most 50. |
| `GET /me/videos?cursor=&limit=` | authenticated | The caller's videos in every state except DELETED. |
| `PATCH /videos/{id}` | owner | `{title?, description?}`. Not allowed when DELETED or EXPIRED (409). Bumps the version and writes `VideoDetailsChanged` and the state. |
| `DELETE /videos/{id}` | owner | Moves the video to DELETED (tombstone), bumps the version, and writes `VideoDeleted` and the state tombstone. Returns 204, and deleting again also returns 204. |
| `GET /videos/{id}/playback` | public | READY → 200 `{url: "/media/{id}/hls/master.m3u8"}`. Otherwise 404. |

### 4.4 Data (`video` database, Flyway `db/migration`)

* Table `videos`, with these columns:

  | Column | Notes |
  |---|---|
  | `id uuid pk` | |
  | `owner_id` | |
  | `title` | |
  | `description` | |
  | `status` | text |
  | `version bigint` | |
  | `source_size_bytes` | |
  | `content_type` | |
  | `multipart_upload_id` | |
  | `thumbnail_key` | |
  | `master_playlist_key` | |
  | `renditions jsonb` | |
  | `duration_seconds` | |
  | `failure_reason` | |
  | `failure_detail` | |
  | `created_at` | |
  | `updated_at` | |
  | `processing_started_at` | |

* Indexes:
  * `(status, created_at, id)` for the catalogue;
  * `(owner_id, created_at, id)` for the owner's list;
  * partial indexes for the sweepers: `status = 'AWAITING_UPLOAD'` on `created_at`, and `status = 'PROCESSING'` on `processing_started_at`.
* Every change bumps `version` and writes the event and the state record in the same transaction (ADR-0034, ADR-0065).

### 4.5 Consumers

* **Group `video`** listens on the four result topics. Each handler does the following in one transaction:
  1. Lock the row (`SELECT … FOR UPDATE`).
  2. Check the preconditions (ADR-0032, ADR-0042):
     * **TranscodingCompleted:** accepted in PROCESSING or FAILED (a late success, ADR-0044). The video becomes READY with the master key, renditions and duration, and `VideoReady` is written. DELETED or EXPIRED: rejected, logged and counted.
     * **TranscodingFailed:** accepted in PROCESSING. The video becomes FAILED with the reason and detail, and `VideoProcessingFailed` is written. In any other state the result is rejected.
     * **ThumbnailGenerated:** recorded in PROCESSING, READY or FAILED. It sets `thumbnail_key` and writes `VideoDetailsChanged`. Otherwise it is ignored (ADR-0050).
     * **ThumbnailFailed:** logged only. The lifecycle never changes (ADR-0050).
  3. Result events are also deduplicated by the inbox (`processed_events`, keyed by event ID).
* **Group `video-upload-cleanup`** listens on `video.video-deleted.v1`. It aborts any multipart upload and deletes `uploads/{id}/source`; a missing object counts as success (ADR-0102).

### 4.6 Sweepers

Both run on each instance, claim rows with `FOR UPDATE SKIP LOCKED` in batches of 100, and write their events through the outbox.

* **Orphan sweeper** (ADR-0007, ADR-0101): every 15 min. It moves AWAITING_UPLOAD videos older than 24 h to EXPIRED (bumping the version and writing the state), aborts the multipart upload and deletes any object. EXPIRED videos get no event of their own, only the state record, because no consumer reacts to them.
* **Watchdog** (ADR-0044, ADR-0095): every 1 min. It moves PROCESSING videos whose `processing_started_at` is older than 2 h to FAILED with `TIMED_OUT`, and writes `VideoProcessingFailed`.

### 4.7 Resilience

* S3 calls go through a Resilience4j breaker with ADR-0086 defaults and a 10 s timeout.
* The consumer handlers that call S3 (cleanup) use the library's `CircuitBreakerPartitionPauser`.

## 5. Media Processing (1c)

### 5.1 Build

* `media-processing/` is one Go module.
* `cmd/transcoder` and `cmd/thumbnailer` are the two binaries. Shared code lives in `internal/` (FFmpeg runner, storage, config, telemetry).
* One Debian-slim image contains ffmpeg and both binaries (ADR-0105).
* It uses `libs/go/messaging` and the contracts module through `replace` directives.

### 5.2 Database (`media`)

* Each deployable gets its own schema, `transcoder` and `thumbnailer`, set through the connection's `search_path`. Each schema holds that deployable's migrations and its own library tables (outbox and inbox), so one deployable's sweeper never publishes the other's rows.
* Per deployable, in its schema:
  * `jobs(video_id uuid pk, video_version bigint, source_key, attempts int, status RUNNING|SUCCEEDED|FAILED, last_error, created_at, updated_at)`;
  * `tombstones(video_id uuid pk, deleted_at)`, purged daily after 35 days (ADR-0096).

### 5.3 Transcoder: handler for `VideoUploaded` (group `transcoder`)

1. Parse the metadata and payload. A parse failure is permanent and goes to the DLT.
2. If a tombstone exists, return. Then upsert the job (`insert … on conflict do nothing`) and load it. If its status is SUCCEEDED or FAILED, return, because the event is a duplicate.
3. If `attempts ≥ 3`, mark the job FAILED and write `TranscodingFailed(ATTEMPTS_EXHAUSTED)` (ADR-0044, ADR-0095). Otherwise `attempts += 1` and **commit** before doing any work.
4. Download the source to a temp directory and run `ffprobe`.
   * If it is not a video, write `TranscodingFailed(INVALID_INPUT)`. If the codec or container is unsupported, write `UNSUPPORTED_FORMAT`. Both are immediate, never retried, and mark the job FAILED.
5. Choose the ladder (ADR-0045, ADR-0098) and run `ffmpeg` under a timeout of `max(10 min, 3 × duration)` and the bulkhead. Cancellation comes from the handler's ctx: a revoke, shutdown or deletion (§5.5).
   * A timeout or FFmpeg error returns a transient error. The consumer retries, which counts another attempt, up to the 3-attempt limit.
6. Upload the outputs to `media/{id}/hls/…`. The keys are deterministic, so a redo overwrites them (ADR-0043).
7. In one transaction:
   * If the video has been tombstoned meanwhile, delete `media/{id}/hls/` and publish nothing.
   * Otherwise mark the job SUCCEEDED and write `TranscodingCompleted` to the outbox.

### 5.4 Thumbnailer: handler for `VideoUploaded` (group `thumbnailer`)

It follows the same steps as §5.3, with these differences:
* The timeout is a fixed 2 min, with 3 attempts.
* There is one `ffmpeg` frame extraction (ADR-0099), written to `media/{id}/thumbnails/poster.jpg`.
* The results are `ThumbnailGenerated` or `ThumbnailFailed`.

### 5.5 Deletion (groups `transcoder-cleanup` and `thumbnailer-cleanup`)

1. Insert the tombstone (idempotent).
2. Cancel any running job for that video in this process, through an in-process registry from video ID to cancel function.
3. Delete the deployable's own prefix (`hls/` or `thumbnails/`).
4. The job's pre-publish check (§5.3 step 7) covers a job running on another instance.

### 5.6 Resilience

* Storage calls go through a `breaker.Breaker`, and each consumer calls `PauseWhileOpen`.
* There is a bulkhead of 1 concurrent FFmpeg process per deployable, configurable.

## 6. Gateway (1d)

### 6.1 Build

* `gateway/` uses Spring Boot 4.0.9 with Spring Cloud 2025.1.4 and `spring-cloud-starter-gateway-server-webflux` (ADR-0106).
* It has a Resilience4j breaker per route through Spring Cloud CircuitBreaker (ADR-0038).

### 6.2 Routes

| Route | Target |
|---|---|
| `/videos/**`, `/me/videos/**` | Video (`http://video:8080`) |
| `/media/{videoId}/**` | A WebFlux handler that streams `media/{videoId}/…` from the S3 bucket with `S3AsyncClient`. GET and HEAD only, otherwise 405. `Range` is passed through, `Content-Type` comes from the object, and a missing object returns 404. Path traversal is rejected (ADR-0049). |
| `/dev/player` | A static hls.js page (dev profile only, ADR-0100) |

### 6.3 Identity

* **Always:** the gateway strips incoming `X-User-*` headers.
* **Dev profile only:** a stub filter adds `X-User-Id` and `X-User-Roles` from configuration. The defaults are `dev-user-1` and `user`, and a request header `X-Dev-User` may pick another configured user, for local multi-user tests.
* A test fails the build if the stub or the player bean can load outside the dev profile (spec §4.4).

## 7. Local stack, testing and CI (1d)

* **Compose** adds `video`, `transcoder`, `thumbnailer` and `gateway` (port 8081, because 8080 is Kafbat), built from their Dockerfiles. Their databases and users come from the 0a init scripts.
* **Tests:**
  * Unit and integration tests run with Testcontainers in each service (ADR-0070).
  * An **end-to-end** script, `tests/e2e/pipeline.sh`, runs against the compose stack. It generates a 10 s test video with `ffmpeg testsrc`, then:
    1. creates the video, uploads the parts and completes the upload;
    2. polls until READY, then fetches the master and media playlists and one segment through `/media`, and checks that the renditions match the ladder;
    3. checks that the thumbnail is served;
    4. deletes the video and checks that playback returns 404 and the storage prefixes are empty.

    A second case uploads a non-video file and expects FAILED with `INVALID_INPUT`.
* **CI:** path-filtered workflows for `video`, `media-processing` and `gateway`, plus a `pipeline-e2e` workflow (on main and nightly, and on manual dispatch) that runs the compose stack and the end-to-end script (ADR-0071).

## 8. Observability

* Each service exports OTLP traces and metrics to `lgtm` (ADR-0068). Spring uses the Boot OpenTelemetry starter, and Go uses the OTel SDK with the OTLP exporter.
* Trace context flows through the outbox headers (ADR-0068) and is extracted by consumers.

## 9. Defaults summary

| Setting | Value | ADR |
|---|---|---|
| Max source size, part size, max parts | 2 GiB, 64 MiB, 32 | 0101 |
| Pre-signed URL expiry | 1 h | 0101 |
| Orphan expiry, sweep interval | 24 h, 15 min | 0101 |
| Transcode timeout, attempts | `max(10 min, 3 × duration)`, 3 | 0095 |
| Thumbnail timeout, attempts | 2 min, 3 | (this spec) |
| Watchdog threshold, interval | 2 h, 1 min | 0095 |
| Tombstone retention | 35 days | 0096 |
| HLS | 6 s fMP4 segments, 2 s GOP; 360p 800k, 720p 2.8M, 1080p 5M, AAC 128k | 0098 |
| Thumbnail | JPEG, 1280 px wide, q85, at 10% (≥ 1 s) | 0099 |
| FFmpeg concurrency | 1 per deployable | 0105 |
