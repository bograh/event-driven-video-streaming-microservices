# Event-Driven Video Streaming Microservices — Architecture Design

* **Date:** 2026-10-22
* **Decision-maker:** Bernard Ograh
* **Status:** draft for review
* **Source of truth:** the ADRs in [`docs/adr/`](../../adr/README.md). This spec assembles them into one design. Where they disagree, the ADR wins and this spec is corrected. ADR numbers are cited as `[ADR-NNNN]`.

---

## 1. Purpose and scope

A personal, non-commercial **learning project** [ADR-0001]: a video streaming backend built as event-driven microservices. The depth goes into Kafka patterns, event flows and resilience; supporting technology is kept deliberately simple.

**In scope** [ADR-0002]: upload/ingest, transcoding to HLS, thumbnails, the video catalogue with a status lifecycle, playback, users and authentication, notifications, engagement (views, likes, comments), and view analytics. Circuit breakers and resilience are first-class [ADR-0025].

**Not in scope now:** owner-chosen visibility (public/unlisted/private) [ADR-0048], content-aware encoding [ADR-0046], mobile push [ADR-0027], the mobile app itself (the backend supports it via bearer tokens [ADR-0028]), notification preferences [ADR-0063], DRM.

**Delivery:** architecture first, then phases, each with its own spec, plan and build [ADR-0003, ADR-0072].

---

## 2. Architectural principles

1. **Kafka is the backbone** [ADR-0005]. Services communicate **asynchronously only**; a synchronous service-to-service call needs its own ADR [ADR-0026].
2. **Event-carried state transfer.** Services keep local, read-only copies of other services' data, built from events that carry **full entity state and a version** [ADR-0026, ADR-0032].
3. **Each service owns its data** in its own logical Postgres database [ADR-0022], and deletes what it wrote [ADR-0047].
4. **Choreography, with Video as the sole owner of the video lifecycle** [ADR-0042]. Media Processing reacts to facts, never to commands; only Video consumes its results.
5. **At-least-once everywhere, correctness by design:** transactional outbox [ADR-0034], version guard and precondition checks [ADR-0032], idempotency per effect type [ADR-0035], and classified error handling [ADR-0036].
6. **One public origin**, the gateway [ADR-0016, ADR-0021]; tokens are validated only there, and services trust gateway-forwarded identity headers [ADR-0017].
7. **Monorepo, splittable later** [ADR-0012]: no shared code except the Protobuf contracts.

---

## 3. System overview

```mermaid
flowchart LR
  subgraph Clients
    SPA[Browser SPA<br/>later]
    MOB[Mobile app / tools<br/>bearer tokens]
    PLAYER[HLS player]
  end

  GW[Spring Cloud Gateway<br/>BFF + resource server]
  REDIS[(Redis 8<br/>sessions)]

  subgraph Services
    ID[Identity<br/>Spring]
    VID[Video<br/>Spring]
    ENG[Engagement<br/>Spring]
    TR[Media Processing:<br/>transcoder · Go]
    TH[Media Processing:<br/>thumbnailer · Go]
    NOT[Notification<br/>Go]
    ANA[Analytics<br/>Go]
    OPS[Operations<br/>Go]
  end

  KAFKA{{Apache Kafka · KRaft}}
  PG[(PostgreSQL<br/>one DB per service)]
  S3[(SeaweedFS → AWS S3)]
  MAIL[Mailpit → SMTP]

  SPA --> GW
  MOB --> GW
  PLAYER --> GW
  GW --- REDIS
  GW --> ID & VID & ENG & NOT & ANA & OPS
  GW -- /media/** --> S3
  SPA -. pre-signed PUT .-> S3

  VID & ENG & ID & TR & TH & NOT & OPS <--> KAFKA
  ANA --> KAFKA
  ID & VID & ENG & TR & TH & NOT & ANA --> PG
  VID & TR & TH --> S3
  NOT --> MAIL
```

### 3.1 Services

| Service | Language | Owns | Database [ADR-0022] |
|---|---|---|---|
| **Gateway** | Spring Cloud Gateway [ADR-0016] | Edge routing, both auth paths, identity headers, `/media` route, CSRF | — (sessions in Redis 8 [ADR-0020]) |
| **Identity** | Spring Boot + Spring Authorization Server [ADR-0015] | Users, credentials, roles, OAuth2/OIDC | `identity` |
| **Video** | Spring Boot | Upload sessions, catalogue, lifecycle, watchdog, orphan sweeper, playback URLs [ADR-0013] | `video` |
| **Media Processing** | Go, one module, two deployables [ADR-0051] | Transcoding (`cmd/transcoder`), thumbnails (`cmd/thumbnailer`) | `media` [ADR-0024] |
| **Engagement** | Spring Boot | Views (reports), likes, comments, like/comment counts [ADR-0052, ADR-0061] | `engagement` |
| **Notification** | Go | Email, in-app inbox, SSE [ADR-0027, ADR-0063] | `notification` [ADR-0029] |
| **Analytics** | Go | View counts [ADR-0023] | `analytics` |
| **Operations** | Go (supporting service) | DLT replay API, later admin features [ADR-0057] | none initially |

Languages: Java 25 + Spring Boot 4.1.x; Go 1.26 [ADR-0039]. Maven with standalone POMs and `mvnw` per Java service [ADR-0040]. Go Kafka client: franz-go [ADR-0037]. Resilience: Resilience4j (Spring), failsafe-go (Go), Spring Cloud CircuitBreaker at the gateway [ADR-0038].

### 3.2 Infrastructure (local)

| Component | Choice |
|---|---|
| Kafka | `apache/kafka` official image, KRaft [ADR-0009] |
| Database | One PostgreSQL server, a database and user per service [ADR-0022] |
| Object storage | SeaweedFS (S3 API) locally, AWS S3 later; S3 API only, via AWS SDKs [ADR-0008] |
| Sessions | Redis 8 via Spring Session [ADR-0020] |
| Email | Mailpit [ADR-0030] |
| Observability | `grafana/otel-lgtm` [ADR-0068] |
| Kafka browsing | Kafbat UI, decoding Protobuf from `contracts/proto` [ADR-0069] |

Everything runs under Docker Compose. Only the gateway is exposed to the host (plus dev tools such as Kafbat UI, Mailpit and Grafana); services share an internal network [ADR-0017, ADR-0021].

---

## 4. Edge, authentication and authorisation

### 4.1 Gateway responsibilities

* Single public origin; routes by path to services, including Identity's OAuth2/OIDC/login endpoints [ADR-0021].
* **Two auth paths** that both end in one validated identity [ADR-0028]:
  * **BFF session (browser):** the gateway is a confidential OAuth2 client of Identity (authorization code + PKCE), keeps tokens server-side in Redis, and gives the browser only an `HttpOnly`, `Secure`, `SameSite` cookie. CSRF protection applies.
  * **Bearer (mobile, tools, CLI):** the gateway validates Identity-issued JWTs (JWKS signature, issuer, audience, expiry). Stateless; no CSRF.
* **Strips** any client-supplied identity headers, then forwards its own (at least user ID and roles) [ADR-0017].
* Enforces the `admin` role on `/admin/**` [ADR-0058].
* Serves `/media/{videoId}/**` read-only from storage [ADR-0049].
* Circuit breakers and timeouts on routes and on Identity's token/JWKS endpoints [ADR-0026, ADR-0038].

### 4.2 Roles

Identity stores roles with the user; `admin` is the only extra role. Roles are issued as a claim in JWTs and available in the BFF session. The first admin is seeded at startup. Operations re-checks the forwarded role [ADR-0058].

### 4.3 Public vs authenticated

* **Public (no login):** watching a READY video (`/media/**`, the playback endpoint) and reporting a view [ADR-0048, ADR-0052]. Reading the catalogue and counts publicly follows from ADR-0048 but isn't stated in an ADR (see §13.1).
* **Authenticated:** upload, edit, delete, like, comment, inbox, SSE.
* **Admin:** `/admin/**` (Operations).

### 4.4 Stub identity (phase 1 only)

Until Identity exists, the gateway injects identity headers from configuration under a **dev-only profile**. A build-time test fails if the stub is enabled outside that profile. Phase 2 removes it [ADR-0072].

### 4.5 Deferred to phase 2

Header and claim names; CSRF mechanism details; OAuth2 clients and grants (e.g. public mobile client with PKCE, how tools obtain tokens); token lifetimes and refresh rotation; a request carrying both a cookie and a bearer token.

---

## 5. Event backbone

### 5.1 Conventions

| Concern | Rule |
|---|---|
| Payload format | Protobuf; `.proto` files are the single source of truth [ADR-0010] |
| Contract enforcement | `buf lint` + `buf breaking` in CI; no runtime schema registry [ADR-0011] |
| Contract packaging | `contracts/proto`, a Maven jar project and a Go module (via `replace`) [ADR-0041] |
| Topics | One topic per event type [ADR-0031] |
| Naming | `<owning-service>.<event>.v<major>`, lowercase kebab-case; a deliberate breaking change goes to `.v2` alongside `.v1` [ADR-0054] |
| Partition key | Entity ID by default; exceptions need an ADR; murmur2 in both Java and Go [ADR-0033, ADR-0037] |
| Event ID | A UUID on every event, assigned when the outbox row is written; republishes keep it [ADR-0035] |
| Dead letters | `<topic>.<consumer-group>.dlt` [ADR-0055] |
| Replay | `<topic>.<consumer-group>.redrive`, always consumed with the main handler [ADR-0056] |
| State topics | `<service>.<entity>-state.v1`, compacted, keyed by entity ID, null tombstone on delete [ADR-0065] |

**Proposed record headers** (to confirm in phase 0; ADR-0011 left the message-type convention open): `event-id`, `event-type` (Protobuf full name), `occurred-at`, `producer`, and W3C `traceparent`/`tracestate` [ADR-0068]. The payload is the bare Protobuf message; with one type per topic, the topic already identifies the type, and the header makes records self-describing for tools.

### 5.2 Topic catalogue

| Topic | Producer | Key | Consumers (reaction ▸ / copy ◆) |
|---|---|---|---|
| `video.video-uploaded.v1` | Video | video ID | ▸ transcoder, ▸ thumbnailer |
| `video.video-ready.v1` | Video | video ID | ▸ Notification; ▸ Engagement, Analytics (as needed) |
| `video.video-processing-failed.v1` | Video | video ID | ▸ Notification |
| `video.video-details-changed.v1` | Video | video ID | services that react to detail changes |
| `video.video-deleted.v1` | Video | video ID | ▸ transcoder, ▸ thumbnailer, ▸ Engagement, ▸ Analytics, ▸ Notification |
| `video.video-state.v1` (compacted) | Video | video ID | ◆ Engagement, ◆ Notification |
| `media-processing.transcoding-completed.v1` | transcoder | video ID | ▸ Video only |
| `media-processing.transcoding-failed.v1` | transcoder | video ID | ▸ Video only |
| `media-processing.thumbnail-generated.v1` | thumbnailer | video ID | ▸ Video only |
| `media-processing.thumbnail-failed.v1` | thumbnailer | video ID | ▸ Video only |
| `engagement.video-viewed.v1` | Engagement | video ID [ADR-0052] | ▸ Analytics |
| `engagement.comment-added.v1` | Engagement | comment ID | ▸ Notification |
| `engagement.comment-deleted.v1` | Engagement | comment ID | (none routed) |
| `engagement.video-liked.v1` | Engagement | `videoId:userId` | ▸ Notification |
| `engagement.video-unliked.v1` | Engagement | `videoId:userId` | (none routed) |
| `identity.user-registered.v1` | Identity | user ID | services that react to new users |
| `identity.user-details-changed.v1` | Identity | user ID | — (copies use the state topic) |
| `identity.user-deleted.v1` | Identity | user ID | ▸ Video, ▸ Engagement, ▸ Notification |
| `identity.user-state.v1` (compacted) | Identity | user ID | ◆ Engagement, ◆ Notification |
| `notification.inbox-item-created.v1` | Notification | recipient ID | every Notification instance (broadcast) [ADR-0067] |

Sources: [ADR-0060, ADR-0061, ADR-0062, ADR-0064, ADR-0065, ADR-0067]. Each consumer group also has `.dlt` and `.redrive` topics per topic it consumes. Exact subscriptions are confirmed in each service's phase.

**Note on `video-viewed` keying:** ADR-0052 keys it by video ID. The view's own entity would be the playback session, so this is technically an exception to ADR-0033's default. It is intended (Analytics aggregates per video) but has no exception ADR yet; see §13.

### 5.3 Copies vs reactions [ADR-0065]

* **Keeping a copy** (e.g. Engagement's videos and users; Notification's video owners and email addresses): read the **state topic** from the beginning and keep following it, applying through the version guard.
* **Reacting to a fact** (e.g. sending a "ready" email, deleting a user's likes): consume the **event topic**. A newly deployed reacting consumer starts at the **latest** offset so it doesn't react to old facts.
* A consumer starting after a state tombstone was compacted never sees that deletion. That's harmless, because it never sees the entity either.

### 5.4 Outbox [ADR-0034]

1. Write the state change and the outbox row(s) (serialized event, topic, key, event ID, trace context [ADR-0068], created time) in **one transaction**. Entities with a state topic write **two** rows: event and state [ADR-0065].
2. After commit, publish immediately; mark the row sent on acknowledgement.
3. A sweeper republishes unsent rows older than a grace period.

Delivery is at least once and per-entity order isn't strictly guaranteed. The version guard keeps consumers correct.

**Exception:** `notification.inbox-item-created.v1` is an internal, recoverable signal produced directly after commit, not through the outbox [ADR-0067].

### 5.5 Consumer correctness

* **Version guard** [ADR-0032]: apply only if the incoming version is higher than the stored one, as one atomic conditional write (`… WHERE version < :incoming`). Deletes leave **tombstones** that keep the version.
* **Precondition checks** [ADR-0032]: business rules checked against current state; a failure is logged, counted and skipped, not a failure.
* **Idempotency per effect** [ADR-0035]:

| Effect | Technique | Example |
|---|---|---|
| Entity state | Version guard | Engagement applying video state |
| Database side effect | Inbox (`processed_events`) or natural unique constraint | Media Processing job row; Notification inbox item `(source event ID, recipient)`; Engagement `views.playback_session_id` |
| Aggregated counts | Offsets stored in Postgres with the counts | Analytics |
| External side effect | Record after the effect | Email |

* **Known gap** [ADR-0053]: an outbox republish of `video-viewed` (same event ID, new record) can be counted twice by Analytics. This is accepted as rare.

### 5.6 Failure handling [ADR-0036, ADR-0055, ADR-0056]

| Class | Handling |
|---|---|
| Permanent (deserialization, validation, repeatable bug) | Straight to `<topic>.<group>.dlt` |
| Transient (timeouts, resets, conflicts) | Blocking retries with exponential backoff and jitter, then DLT |
| Downstream outage (breaker open) | Pause assigned partitions; resume when the breaker allows; nothing dead-lettered |
| Unclassified | Treated as transient |
| Business outcome (e.g. corrupt upload) | **Not** an error: emit a failure event (e.g. `TranscodingFailed`) [ADR-0044] |

DLT records keep the key and payload, plus diagnostic headers (original topic/partition/offset, error class and message, attempts, time, consumer group). Retries and pauses stay within `max.poll.interval.ms`; paused consumers keep polling.

**Replay:** Operations (API) and a CLI share one Go component that **copies** selected DLT records (by offset range, key or time, with dry run) to the group's `.redrive` topic. Copies keep key, value and event ID and add replay headers (source offset, time, admin user ID). A record that fails again returns to the DLT, so there are no automatic loops [ADR-0056, ADR-0057].

---

## 6. Core flows

### 6.1 Upload → READY [ADR-0006, ADR-0007, ADR-0042, ADR-0043, ADR-0050]

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant G as Gateway
  participant V as Video
  participant S as Storage
  participant K as Kafka
  participant T as Transcoder
  participant H as Thumbnailer
  C->>G: POST /videos (title, …)
  G->>V: + identity headers
  V->>V: video AWAITING_UPLOAD, upload session
  V-->>C: pre-signed PUT (multipart) URL(s)
  C->>S: PUT source object
  C->>G: POST /videos/{id}/complete-upload
  G->>V: complete-upload
  V->>S: verify object exists
  V->>V: PROCESSING, v+1, outbox(video-uploaded + video-state)
  V->>K: video.video-uploaded.v1
  par transcode
    K->>T: video-uploaded
    T->>T: insert job (unique), attempts+1 (commit), pause partition
    T->>S: write HLS renditions (deterministic keys)
    T->>T: outbox(transcoding-completed), commit offset, resume
    T->>K: media-processing.transcoding-completed.v1
  and thumbnail
    K->>H: video-uploaded
    H->>S: write thumbnail
    H->>K: media-processing.thumbnail-generated.v1
  end
  K->>V: transcoding-completed
  V->>V: precondition ok → READY, v+1, outbox(video-ready + video-state)
  K->>V: thumbnail-generated
  V->>V: record thumbnail, v+1, outbox(video-details-changed + video-state)
  V->>K: video.video-ready.v1 / video-details-changed.v1
```

* Uploads never completed are cleaned up by Video's **orphan sweeper** [ADR-0007].
* The transcoder **pauses the partition** while a job runs; on revocation (cooperative-sticky assignment) it cancels the job; on a crash the uncommitted offset redelivers and the job restarts from its row [ADR-0043].
* The thumbnail and transcode results can arrive in **any order**. READY depends only on transcoding. A missing thumbnail means the client shows a placeholder; `ThumbnailFailed` never changes the lifecycle [ADR-0050].

### 6.2 Failed and stuck transcodes [ADR-0044]

* A bad input emits `TranscodingFailed` immediately (with a reason code).
* Each job has a timeout. An attempt counter is committed **before** each attempt; at the maximum, the transcoder emits `TranscodingFailed`.
* Video's **watchdog** fails videos in PROCESSING past a threshold ("timed out") and emits `video-processing-failed`.
* A **late `TranscodingCompleted`** for a failed (not deleted) video is accepted: FAILED → READY.

### 6.3 Video lifecycle (Video)

```mermaid
stateDiagram-v2
  [*] --> AWAITING_UPLOAD: create
  AWAITING_UPLOAD --> PROCESSING: complete-upload
  AWAITING_UPLOAD --> EXPIRED: orphan sweeper
  PROCESSING --> READY: transcoding-completed
  PROCESSING --> FAILED: transcoding-failed / watchdog
  FAILED --> READY: late transcoding-completed
  AWAITING_UPLOAD --> DELETED
  PROCESSING --> DELETED
  READY --> DELETED
  FAILED --> DELETED
  DELETED --> [*]
```

The thumbnail, title and description are attributes; changing them bumps the version and emits `video-details-changed` [ADR-0060]. Exact state names are confirmed in phase 1.

### 6.4 Video deletion [ADR-0047]

* Video commits DELETED (tombstone), emits `video-deleted` and the state tombstone, stops serving playback immediately, and deletes the **raw upload** (retrying until it succeeds).
* The transcoder and thumbnailer each consume `video-deleted` and delete **their own sub-prefix**. Each records a deletion marker, so a job finishing later deletes its output and publishes nothing [ADR-0051].
* Engagement removes the video's likes and comments **without** per-item events [ADR-0066].

### 6.5 Playback [ADR-0045, ADR-0046, ADR-0048, ADR-0049]

* Output: **HLS with fMP4 (CMAF)** segments; renditions **360p/720p/1080p**, H.264 + AAC, capped at the source resolution (a source below 360p gets one rendition at its own resolution).
* `GET /videos/{id}/playback` (Video) checks READY and returns `/media/{id}/master.m3u8`.
* The gateway's `/media/{videoId}/**` route is GET/HEAD only and maps onto the media output prefix only. Playlists use relative URIs.
* Later: authorisation on this route for private videos; CloudFront in front in AWS.

### 6.6 Views [ADR-0052, ADR-0053, ADR-0023, ADR-0035]

```mermaid
sequenceDiagram
  participant P as Player
  participant E as Engagement
  participant K as Kafka
  participant A as Analytics
  P->>E: POST /videos/{id}/views {playbackSessionId} (after threshold)
  E->>E: insert views(unique session) + outbox in one tx
  Note over E: duplicate session → 2xx, no new event
  E->>K: engagement.video-viewed.v1 (key videoId)
  K->>A: batch
  A->>A: one tx: views = views + n, store offsets
```

Anonymous viewers are allowed; an authenticated viewer's ID is included.

### 6.7 Likes, comments and notifications [ADR-0061, ADR-0063, ADR-0067]

* Engagement accepts likes and comments only for READY, non-deleted videos (from its video copy). Counts are updated in the same transaction. A like is unique per (user, video).
* Notification routing:

| Event | Email | In-app (inbox + SSE) |
|---|---|---|
| `video-ready` | ✓ | ✓ owner |
| `video-processing-failed` | ✓ | ✓ owner |
| `comment-added` | — | ✓ owner, unless self |
| `video-liked` | — | ✓ owner, unless self |
| `comment-deleted`, `video-unliked` | — | — |

* The inbox item is stored first (unique `(source event ID, recipient)`), then `notification.inbox-item-created.v1` is produced. **Every** instance reads it with direct partition assignment (no consumer group, start at latest) and pushes to local SSE connections.
* SSE event ID = inbox item ID, so a reconnect with `Last-Event-ID` catches up from the inbox. Bearer clients use the inbox API.
* Email: record-after-send [ADR-0035]; Mailpit locally [ADR-0030].

### 6.8 User deletion cascade [ADR-0066]

```mermaid
flowchart TD
  I[Identity: delete user] -->|user-deleted + user-state tombstone| V[Video: delete each of the user's videos]
  I --> E[Engagement: delete user's likes/comments,<br/>adjust counts, emit unliked/comment-deleted]
  I --> N[Notification: delete inbox + user copy]
  V -->|video-deleted per video| T[Transcoder/Thumbnailer: delete outputs]
  V -->|video-deleted| E2[Engagement: drop video's likes/comments]
  V -->|video-deleted| N2[Notification / Analytics]
```

Every step is idempotent (already-deleted videos are skipped). Uploads still in progress are left to the orphan sweeper.

### 6.9 Bootstrapping a new consumer [ADR-0065]

A new or rebuilt copy-keeping consumer reads `video.video-state.v1` / `identity.user-state.v1` from offset 0, then keeps following them. Reaction consumers start new groups at latest.

---

## 7. Storage layout

**Proposed** (ADR-0043/0047/0051 require deterministic keys and per-deployable sub-prefixes; exact layout confirmed in phase 1):

| Bucket | Key | Writer / deleter |
|---|---|---|
| `uploads` | `{videoId}/source` | client via pre-signed PUT; Video deletes |
| `media` | `{videoId}/hls/master.m3u8`, `{videoId}/hls/{rendition}/…` | transcoder |
| `media` | `{videoId}/thumbnails/…` | thumbnailer |

The gateway maps `/media/{videoId}/**` to `media/{videoId}/**`, so thumbnails are served the same way as playlists. Raw uploads are unreachable.

---

## 8. Resilience [ADR-0025, ADR-0036, ADR-0038]

* Timeouts on every outbound call; circuit breakers on infrastructure (Postgres, S3, Redis, Kafka producers) and on gateway routes; retries with backoff and jitter only for safe operations.
* **Bulkheads:** limit concurrent FFmpeg processes in the transcoder and thumbnailer.
* An open breaker for a consumer's dependency **pauses** its partitions (breaker state listeners).
* Media Processing: a job timeout, attempt counter and partition pause [ADR-0043, ADR-0044]. Video: watchdog.
* Values (thresholds, timeouts, retries) are chosen per phase.

---

## 9. Observability [ADR-0068]

* OpenTelemetry in all services, exported over OTLP to `grafana/otel-lgtm` locally.
* W3C trace context in **Kafka headers** and **stored in outbox rows**, so a single trace spans HTTP → DB → outbox → Kafka → consumer → Kafka.
* JSON logs carrying trace ID, span ID and event ID.
* Metrics: consumer lag per group, outbox backlog, DLT counts, breaker states, paused partitions, job durations.

---

## 10. Testing [ADR-0070]

* **Unit tests:** state machines, version-guard decisions, preconditions, error classification.
* **Integration tests (Testcontainers; Java and Go):** real Kafka, Postgres, SeaweedFS; outbox and sweeper; consumers; idempotency; DLT and redrive.
* **Failure scenarios (required):** duplicate delivery; out-of-order events across topics; a crash between commit and publish; consumer killed or partition revoked during a transcode; an outage that opens a breaker and pauses partitions; a job finishing after its video was deleted.
* **End-to-end** on Compose: upload → READY → notification; user deletion → cascade.
* **Contracts:** `buf breaking`; a Java/Go murmur2 same-partition test.

---

## 11. Repository, build and CI

```
/
├─ contracts/
│  ├─ proto/                 # .proto source of truth (buf.yaml)
│  ├─ java/                  # Maven project → contracts jar
│  └─ go/                    # Go module with generated code
├─ gateway/                  # Spring Cloud Gateway (Maven)
├─ identity/                 # Spring Boot (Maven)
├─ video/                    # Spring Boot (Maven)
├─ engagement/               # Spring Boot (Maven)
├─ media-processing/         # Go: cmd/transcoder, cmd/thumbnailer
├─ notification/             # Go
├─ analytics/                # Go
├─ operations/               # Go: replay API + cmd/replay CLI
├─ deploy/compose/           # Docker Compose stack + config (Kafbat, LGTM, …)
├─ docs/adr/                 # ADRs
├─ docs/superpowers/specs/   # specs
└─ .github/workflows/        # path-filtered CI
```

* Each service is a top-level directory with its own build, Dockerfile and config; no root build; services never import each other's code [ADR-0012].
* Docker builds are multi-stage and build the contracts first [ADR-0041].
* **Shared Kafka/outbox code:** each language needs outbox, consumer, classification and DLT plumbing. ADR-0012 forbids sharing code between services except contracts, so each service holds its own copy; see §13.
* CI: GitHub Actions, one path-filtered workflow per service, a contracts workflow (lint, breaking, then dependent services), and end-to-end on `main`/nightly [ADR-0071].

---

## 12. Phases [ADR-0072]

| Phase | Delivers |
|---|---|
| **0. Foundations** | Compose stack; contracts + `buf`; CI skeleton; outbox and consumer plumbing (Java and Go); SeaweedFS compatibility spike (pre-signed PUT from Java/Go SDKs, multipart, GET) [ADR-0008]; murmur2 test |
| **1. Video pipeline** | Video, transcoder, thumbnailer; upload → READY/FAILED; watchdog; deletion and cleanup; `/media`; HLS test player; stub identity at the gateway |
| **2. Identity and auth** | Identity, both auth paths, roles, user events and state topics; stub removed |
| **3. Notification** | Email, inbox, SSE, broadcast fan-out |
| **4. Engagement and Analytics** | Views, likes, comments, counts |
| **5. Operations and hardening** | Replay CLI/API, user-deletion cascade, full failure suite |
| **6. SPA** | User app + admin section [ADR-0059] |
| **7. AWS** | IaC, compute, managed Kafka, SMTP provider, CDN |

Each phase starts with its own short round of questions and ADRs, then its own spec and plan.

---

## 13. Items to confirm, and deferred decisions

### 13.1 Raised by this spec (to confirm)

1. **Record headers** (§5.1): `event-id`, `event-type`, `occurred-at`, `producer`, trace context — phase 0.
2. **`video-viewed` keyed by video ID** (§5.2): an intended exception to ADR-0033 that should get its own short ADR.
3. **Shared plumbing code** (§11): ADR-0012 allows no shared code except contracts. Options: duplicate per service, or allow internal shared libraries (one Java, one Go), which would amend ADR-0012 — phase 0.
4. **Storage layout** (§7) — phase 1.
5. **Read APIs for counts and catalogue:** these are publicly readable (follows from ADR-0048). Clients read Video, Engagement and Analytics directly through the gateway (gateway → service calls are allowed by ADR-0026). Composition, if any, is decided with the SPA — phases 4 and 6.

### 13.2 Deferred by ADRs

| Phase | Items |
|---|---|
| 0 | Partition counts, replication, retention, compaction settings; producer settings; outbox sweeper interval, grace period, multi-instance locking, row cleanup; whether HTTP waits for the Kafka ack; code-generation tooling and contract versioning; Go module path |
| 1 | Segment duration, keyframe interval, bitrates; failure reason codes; video state fields; job timeout, max attempts, watchdog threshold; tombstone retention in Media Processing; HLS test player; retry/backoff and breaker values |
| 2 | Header/claim names; CSRF; OAuth clients and grants; token lifetimes and rotation; cookie+bearer requests; whether role changes revoke sessions |
| 3 | Templates; inbox retention; like batching |
| 4 | View threshold; `views` row retention; rate limiting; Analytics behaviour on video deletion; aggregates kept; comment editing/threading |
| 5 | DLT/redrive retention; alerting; replay audit beyond headers; consumer-lag source |
| 7 | IaC tool; compute (ECS/EKS); managed Kafka; SMTP provider; CDN; image registry; AWS exporter for telemetry |
| Later | Owner-chosen visibility; mobile push; notification preferences; content-aware encoding |

---

## 14. ADR index

See [`docs/adr/README.md`](../../adr/README.md). ADRs 0000–0072, with 0004 and 0019 superseded, and the DLT naming of 0036 and 0054 superseded by 0055.
