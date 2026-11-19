# Architecture Decision Records

The format is [MADR](https://adr.github.io/madr/). See ADR-0000.

| # | Title | Status |
|---|-------|--------|
| [0000](0000-use-madr-for-architecture-decisions.md) | Use MADR to record architecture decisions | accepted |
| [0001](0001-project-purpose-is-learning.md) | Project purpose is learning | accepted |
| [0002](0002-functional-scope.md) | Functional scope of the platform | accepted |
| [0003](0003-architecture-first-then-phased-delivery.md) | Architecture first, then phased delivery | accepted |
| [0004](0004-local-first-development-with-localstack.md) | Local-first development with Docker Compose and LocalStack | superseded by [0008](0008-s3-api-object-storage-seaweedfs-then-aws-s3.md) |
| [0005](0005-apache-kafka-as-event-backbone.md) | Apache Kafka as the event backbone | accepted |
| [0006](0006-drop-aws-lambda.md) | Drop AWS Lambda; use containerised services for all compute | accepted |
| [0007](0007-app-level-sweeper-for-orphaned-uploads.md) | Application-level sweeper for orphaned uploads | accepted |
| [0008](0008-s3-api-object-storage-seaweedfs-then-aws-s3.md) | S3-API object storage: SeaweedFS first, AWS S3 later; drop LocalStack | accepted |
| [0009](0009-apache-kafka-official-image-kraft.md) | Run upstream Apache Kafka (official image, KRaft mode) locally | accepted |
| [0010](0010-protobuf-for-event-payloads.md) | Protocol Buffers for event payloads | accepted |
| [0011](0011-protobuf-contracts-checked-in-ci-no-registry.md) | Enforce Protobuf contracts in CI with Buf; no runtime schema registry | accepted |
| [0012](0012-monorepo-structured-for-later-split.md) | Monorepo, structured so it can be split later | accepted; shared-code rule superseded by [0073](0073-shared-plumbing-library-per-language.md) |
| [0013](0013-service-boundaries-by-business-capability.md) | Service boundaries grouped by business area | accepted |
| [0014](0014-language-per-service-by-strength.md) | Language per service, chosen by each language's strengths | accepted |
| [0015](0015-identity-as-oauth2-oidc-provider.md) | Identity service is an OAuth2/OIDC provider built with Spring Authorization Server | accepted |
| [0016](0016-spring-cloud-gateway-at-the-edge.md) | Spring Cloud Gateway at the edge | accepted |
| [0017](0017-token-validation-at-gateway-only.md) | Validate tokens at the gateway only; services trust gateway-supplied identity | accepted |
| [0018](0018-primary-client-is-browser-spa-built-later.md) | Primary client is a browser SPA, built later | accepted |
| [0019](0019-bff-pattern-at-gateway.md) | Backend-for-Frontend (BFF) pattern at the gateway for the browser SPA | superseded by [0028](0028-dual-auth-paths-at-gateway.md) |
| [0020](0020-gateway-sessions-in-redis-8.md) | Gateway sessions stored in Redis 8 via Spring Session | accepted |
| [0021](0021-single-origin-identity-behind-gateway.md) | Single public origin: Identity's OAuth2/OIDC endpoints are routed through the gateway | accepted |
| [0022](0022-shared-postgres-server-database-per-service.md) | Shared PostgreSQL server with a separate logical database per service | accepted |
| [0023](0023-analytics-view-counts-in-postgres.md) | Analytics stores view counts in its own PostgreSQL database | accepted |
| [0024](0024-media-processing-job-state-in-postgres.md) | Media Processing keeps job state in its own PostgreSQL database | accepted |
| [0025](0025-resilience-patterns-in-scope.md) | Circuit breakers and resilience patterns are in scope | accepted |
| [0026](0026-async-only-between-services-by-default.md) | Asynchronous-only communication between services by default; synchronous calls are ADR-justified exceptions | accepted |
| [0027](0027-notification-channels-email-and-sse.md) | Notification channels: email and Server-Sent Events | accepted |
| [0028](0028-dual-auth-paths-at-gateway.md) | Two auth paths at the gateway: BFF session for the browser, bearer tokens for mobile and tools | accepted |
| [0029](0029-notification-state-in-postgres.md) | Notification keeps its state in its own PostgreSQL database | accepted |
| [0030](0030-mailpit-for-local-email.md) | Mailpit catches outgoing email in local development | accepted |
| [0031](0031-one-kafka-topic-per-event-type.md) | One Kafka topic per event type | accepted |
| [0032](0032-version-guard-and-precondition-checks.md) | Consumers check entity versions and business preconditions before processing an event | accepted |
| [0033](0033-entity-id-as-default-partition-key.md) | Entity ID is the default Kafka partition key | accepted |
| [0034](0034-transactional-outbox-publish-after-commit.md) | Transactional outbox: publish right after commit, with a sweeper as backstop | accepted |
| [0035](0035-idempotency-strategy-per-effect-type.md) | Consumer idempotency: a strategy per type of effect, with a unique ID on every event | accepted |
| [0036](0036-classify-errors-then-retry-dlt-or-pause.md) | Consumers classify failures: permanent → DLT, transient → blocking retry, outage → pause | accepted; DLT naming superseded by [0055](0055-dead-letter-topic-per-consumer-group.md) |
| [0037](0037-franz-go-kafka-client.md) | franz-go as the Go Kafka client | accepted |
| [0038](0038-resilience4j-and-failsafe-go.md) | Resilience4j (used directly) in the Spring services and failsafe-go in the Go services | accepted |
| [0039](0039-java-25-spring-boot-4-1-go-1-26.md) | Java 25, Spring Boot 4.1.x and Go 1.26 | accepted |
| [0040](0040-maven-for-java-builds.md) | Maven builds the Spring Boot services and the gateway | accepted |
| [0041](0041-contracts-built-as-local-packages.md) | Protobuf contracts are built as local packages that services depend on | accepted |
| [0042](0042-choreography-with-video-owning-lifecycle.md) | Choreographed video pipeline, with Video as the sole owner of video lifecycle state | accepted |
| [0043](0043-pause-partition-during-transcoding.md) | Media Processing pauses the partition while a transcoding job runs | accepted |
| [0044](0044-failed-and-stuck-transcodes.md) | Failed and stuck transcodes: Media Processing protects itself, Video runs a watchdog, and late successes are accepted | accepted |
| [0045](0045-hls-with-cmaf-segments.md) | Media Processing outputs HLS with fMP4 (CMAF) segments | accepted |
| [0046](0046-small-fixed-rendition-ladder.md) | Small fixed rendition ladder (360p/720p/1080p, H.264 + AAC), capped at source resolution | accepted |
| [0047](0047-each-service-deletes-what-it-wrote.md) | On video deletion, each service deletes the storage objects it wrote | accepted |
| [0048](0048-public-playback-visibility-later.md) | Ready videos are publicly watchable now; owner-chosen visibility comes in a later phase | accepted |
| [0049](0049-playback-via-gateway-media-route.md) | Playlists and segments are served through a read-only gateway route onto the storage output prefix | accepted |
| [0050](0050-thumbnails-as-parallel-step.md) | Thumbnails are produced by a separate, parallel step that Video fans in | accepted |
| [0051](0051-media-processing-two-deployables.md) | Media Processing is one Go module with two entrypoints (transcoder and thumbnailer), deployed as separate containers | accepted |
| [0052](0052-player-reports-views-to-engagement.md) | The player reports a view to Engagement after a playback threshold; Engagement emits `VideoViewed` | accepted |
| [0053](0053-views-via-outbox-with-session-constraint.md) | `VideoViewed` is published through the outbox, with a unique playback-session constraint in Engagement | accepted |
| [0054](0054-topic-naming-convention.md) | Topic naming: `<owning-service>.<event>.v<major>` | accepted; DLT naming superseded by [0055](0055-dead-letter-topic-per-consumer-group.md) |
| [0055](0055-dead-letter-topic-per-consumer-group.md) | One dead-letter topic per consumer group: `<topic>.<consumer-group>.dlt` | accepted |
| [0056](0056-dlt-replay-via-redrive-topics.md) | DLT replay copies records to a per-group redrive topic, driven by a generic CLI and an admin API endpoint | accepted; CLI path refined by [0162](0162-replay-cli-uses-operations-api.md) |
| [0057](0057-operations-service-hosts-replay-api.md) | A new Go Operations service hosts the replay API | accepted |
| [0058](0058-admin-role-managed-by-identity.md) | Admin access is authorised by an `admin` role managed by Identity | accepted |
| [0059](0059-admin-dashboard-in-main-spa-later.md) | The admin dashboard is an admin section of the main SPA, built later | accepted |
| [0060](0060-video-event-catalogue.md) | Video event catalogue: lifecycle transition events plus one `video-details-changed` event | accepted |
| [0061](0061-engagement-owns-counts-publishes-facts.md) | Engagement owns like and comment counts and publishes like and comment events | accepted |
| [0062](0062-engagement-event-partition-keys.md) | Engagement events use the default entity-ID partition key (comment ID; `videoId:userId` for likes) | accepted |
| [0063](0063-notification-routing-and-inbox.md) | Notification routing per event, with a stored in-app inbox | accepted |
| [0064](0064-identity-publishes-user-events.md) | Identity publishes user lifecycle events with full user state | accepted |
| [0065](0065-compacted-state-topics-for-bootstrap.md) | Compacted state topics per entity let new or rebuilt consumers bootstrap | accepted; reacting start offset superseded by [0125](0125-earliest-offset-with-freshness-cutoff-for-reactions.md) |
| [0066](0066-user-deletion-full-cascade.md) | User deletion cascades fully through events | accepted |
| [0067](0067-sse-fan-out-via-kafka-broadcast.md) | SSE fan-out across Notification instances uses a Kafka broadcast topic | accepted |
| [0068](0068-opentelemetry-with-grafana-lgtm.md) | Observability: OpenTelemetry everywhere, Grafana LGTM stack locally | accepted |
| [0069](0069-kafbat-ui-for-local-kafka.md) | Kafbat UI for browsing Kafka locally | accepted |
| [0070](0070-test-pyramid-with-real-infrastructure.md) | Testing: a pyramid with real infrastructure via Testcontainers, plus explicit failure-scenario tests | accepted |
| [0071](0071-github-actions-path-filtered-ci.md) | CI on GitHub Actions with path-filtered workflows per service | accepted |
| [0072](0072-phase-order-video-pipeline-first.md) | Phase order: foundations, then the video pipeline with stubbed identity, then Identity | accepted; cascade placement amended by [0126](0126-user-deletion-reactions-built-in-each-services-phase.md) |
| [0073](0073-shared-plumbing-library-per-language.md) | One internal plumbing library per language, shared by that language's services | accepted |
| [0074](0074-video-viewed-keyed-by-video-id.md) | Exception: `engagement.video-viewed.v1` is keyed by video ID | accepted |
| [0075](0075-catalogue-and-counts-publicly-readable.md) | The video catalogue and counts are publicly readable | accepted |
| [0076](0076-kafka-record-headers.md) | Kafka record headers carry event metadata; the value is the bare Protobuf message | accepted |
| [0077](0077-storage-layout.md) | Storage layout: an `uploads` bucket and a `media` bucket with per-deployable sub-prefixes | accepted |
| [0078](0078-topic-provisioning-and-local-kafka-defaults.md) | Topics are declared in a manifest and provisioned explicitly; local Kafka defaults | accepted |
| [0079](0079-contract-code-generation.md) | Contract code generation: committed Go code via `buf generate`; Java generated at build time | accepted |
| [0080](0080-spring-for-apache-kafka.md) | Spring for Apache Kafka is the Kafka client for the Spring services | accepted |
| [0081](0081-outbox-sweeper-skip-locked.md) | Outbox sweepers claim rows with `FOR UPDATE SKIP LOCKED` | accepted |
| [0082](0082-respond-after-commit-publish-async.md) | HTTP responses return after the database commit; outbox rows are published asynchronously | accepted |
| [0083](0083-idempotent-producer-acks-all.md) | Producers are idempotent with `acks=all`; no Kafka transactions | accepted |
| [0084](0084-outbox-retention-purge.md) | Sent outbox rows are kept for a retention period, then purged | accepted |
| [0085](0085-inbox-schema-and-retention.md) | Inbox keyed by consumer group and event ID, kept longer than DLT retention | accepted |
| [0086](0086-messaging-default-timings.md) | Default timing values for messaging plumbing | accepted |
| [0087](0087-flyway-for-spring-migrations.md) | Flyway manages schema migrations in the Spring services; the messaging library migrates its own tables separately | accepted |
| [0088](0088-messaging-library-hardening.md) | Messaging library hardening: bounded producer blocking, Boot producer settings, migration order, purge start | accepted |
| [0089](0089-go-consumer-goroutine-per-partition.md) | Go consumers process each assigned partition in its own goroutine | accepted |
| [0090](0090-go-consumer-commit-marked-offsets.md) | Go consumers mark records after processing and auto-commit the marks | accepted |
| [0091](0091-go-library-mirrors-java-outbox-inbox.md) | The Go messaging library implements the same outbox and inbox as the Java library | accepted |
| [0092](0092-pgx-and-goose-for-go-services.md) | pgx v5 and goose for Postgres access and migrations in the Go services | accepted |
| [0093](0093-dlt-metadata-text-headers.md) | Dead-lettered records carry project-defined text headers in both languages | accepted |
| [0094](0094-failure-reason-codes.md) | Failure events carry a reason enum and a detail text | accepted |
| [0095](0095-transcode-timeout-attempts-watchdog.md) | Transcode timeouts scale with the source duration; 3 attempts; a 2-hour watchdog | accepted |
| [0096](0096-media-processing-tombstone-retention.md) | Media Processing keeps deletion tombstones for 35 days | accepted |
| [0097](0097-video-lifecycle-states.md) | Video lifecycle states: AWAITING_UPLOAD, PROCESSING, READY, FAILED, EXPIRED, DELETED | accepted |
| [0098](0098-hls-encoding-parameters.md) | HLS encoding: 6-second fMP4 segments, 2-second keyframes, a fixed bitrate ladder | accepted |
| [0099](0099-thumbnail-format.md) | One JPEG poster thumbnail per video, taken at 10% of the duration | accepted |
| [0100](0100-hls-test-player.md) | A dev-only HLS test player served by the gateway | accepted |
| [0101](0101-upload-limits-and-orphan-expiry.md) | Uploads up to 2 GB in 64 MB parts; unfinished uploads expire after 24 hours | accepted |
| [0102](0102-video-deletes-raw-upload-via-own-event.md) | Video deletes the raw upload by consuming its own VideoDeleted event | accepted |
| [0103](0103-no-deleted-media-backstop-sweeper.md) | No periodic backstop sweeper for deleted videos' media | accepted |
| [0104](0104-thumbnail-key-in-video-events.md) | Video's events expose the thumbnail key | accepted |
| [0105](0105-ffmpeg-cli-one-image.md) | Media Processing runs the FFmpeg CLI and ships one image | accepted |
| [0106](0106-gateway-on-boot-4-0-until-spring-cloud-supports-4-1.md) | The gateway runs Spring Boot 4.0 with Spring Cloud 2025.1 until a Boot 4.1 release train is GA | accepted |
| [0107](0107-consumers-start-from-earliest-offset.md) | Consumer groups with no committed offset start from the earliest offset | accepted |
| [0108](0108-compose-apps-profile.md) | Application services join the compose stack under an opt-in `apps` profile | accepted |
| [0109](0109-dev-player-hlsjs-from-cdn.md) | The dev player loads hls.js from a CDN, pinned with Subresource Integrity | accepted |
| [0110](0110-gateway-route-resilience.md) | Gateway routes: a breaker per route, a 10 s response timeout, no retries, and a 503 fallback | accepted |
| [0111](0111-media-cache-headers.md) | `/media` sends no-cache for playlists and a one-hour max-age for everything else | accepted |
| [0112](0112-remapped-local-host-ports.md) | The local stack publishes Postgres, OTLP and Kafbat on 1xxxx host ports | accepted |
| [0113](0113-self-sign-up-without-email-verification.md) | Self sign-up through Identity, with no email verification until Notification exists | accepted; verification added by [0131](0131-phase-3-notification-scope.md) |
| [0114](0114-oauth2-clients-and-device-grant-for-tools.md) | OAuth2 clients: the gateway BFF client and a CLI client using the device authorization grant | accepted |
| [0115](0115-identity-header-and-claim-names.md) | Identity headers stay `X-User-Id` and `X-User-Roles`; JWTs carry `sub` and a `roles` claim | accepted |
| [0116](0116-token-lifetimes-and-refresh-rotation.md) | Five-minute access tokens, rotating eight-hour refresh tokens, and a 30-minute BFF session idle timeout | accepted |
| [0117](0117-reject-requests-with-cookie-and-bearer.md) | The gateway rejects requests that carry both a session cookie and a bearer token | accepted |
| [0118](0118-csrf-cookie-to-header-token.md) | CSRF on the BFF path: a cookie-to-header token and a `SameSite=Lax` session cookie | accepted |
| [0119](0119-identity-under-auth-prefix.md) | Identity is served under `/auth` on the gateway origin, and the issuer includes the prefix | accepted |
| [0120](0120-identity-pages-with-thymeleaf.md) | Identity's login, registration and device pages are Thymeleaf pages | accepted |
| [0121](0121-signing-key-from-configuration.md) | Identity signs tokens with an RSA key from configuration, identified by a key ID | accepted |
| [0122](0122-account-endpoints-and-deletion.md) | Identity's account endpoints are under `/auth/account`; deleting an account publishes `user-deleted` | accepted |
| [0123](0123-unauthenticated-401-and-login-entry.md) | Unauthenticated API calls get 401; browser login starts at `/login` and ends at `/logout` | accepted |
| [0124](0124-email-login-and-password-rule.md) | Users sign in with their email address; passwords have at least 12 characters | accepted |
| [0125](0125-earliest-offset-with-freshness-cutoff-for-reactions.md) | Reacting consumers also start from the earliest offset; side effects that only matter while fresh are skipped for old events | accepted |
| [0126](0126-user-deletion-reactions-built-in-each-services-phase.md) | Each service's reaction to user deletion is built in the phase that builds the service | accepted |
| [0127](0127-copies-apply-state-topic-deletions-as-versioned-tombstones.md) | Copies apply a state-topic deletion as a tombstone that keeps the last version and drops personal data | accepted |
| [0128](0128-engagement-contracts-land-before-phase-3.md) | Engagement's contracts and topics land in their own change before Notification consumes them | accepted |
| [0129](0129-engagement-events-carry-full-state.md) | Engagement's events carry the video owner, the comment body, the full state with a version, and a deletion reason | accepted |
| [0130](0130-shared-messaging-metrics-contract.md) | Both messaging libraries emit one shared set of messaging metrics, added before phase 3 | accepted |
| [0131](0131-phase-3-notification-scope.md) | Phase 3 scope: video outcomes, comments and likes, deletions, a welcome email and email verification | accepted |
| [0132](0132-email-verification-via-event-with-one-time-token.md) | Identity requests verification emails with an event that carries a one-time token | accepted |
| [0133](0133-unverified-users-can-sign-in-but-not-write.md) | Unverified users can sign in and read, but can't upload, comment or like | accepted |
| [0134](0134-notification-keeps-a-video-copy.md) | Notification keeps a copy of videos built from the video state topic | accepted |
| [0135](0135-separate-consumer-groups-for-inbox-and-email.md) | Notification uses separate consumer groups for inbox items and for email | accepted |
| [0136](0136-gateway-enforces-email-verified-claim.md) | The gateway refuses content-creating requests from unverified users, using an `email_verified` claim | accepted |
| [0137](0137-reaction-consumers-wait-for-copies-to-catch-up.md) | Reaction consumers start after the service's copies catch up; a missing entity at run time is a transient error | accepted |
| [0138](0138-inbox-items-store-type-and-parameters-with-uuidv7-ids.md) | Inbox items store a type and parameters, rendered when read, with UUIDv7 IDs | accepted |
| [0139](0139-inbox-retention-90-days.md) | Inbox items are kept for 90 days | accepted |
| [0140](0140-broadcast-record-carries-full-inbox-item.md) | The inbox broadcast record carries the full item, and its reader lives in Notification | accepted |
| [0141](0141-sse-streams-capped-and-closed-on-user-deletion.md) | Live-push streams close after 15 minutes, close at once when the user is deleted, and are limited to five per user | accepted |
| [0142](0142-one-inbox-item-per-like.md) | Each like creates its own inbox item | accepted |
| [0143](0143-notification-deployable-and-gateway-routes.md) | Notification is one Go deployable; the gateway routes `/notifications/**` and a stream route with no timeout | accepted |
| [0144](0144-email-templates-library-and-freshness-cutoffs.md) | Email uses embedded Go templates and go-mail; video-outcome and welcome emails expire after 24 hours | accepted |
| [0145](0145-flat-comments-add-and-delete-only.md) | Comments are flat and can only be added or deleted | accepted |
| [0146](0146-comment-deletion-by-author-or-owner.md) | A comment can be deleted by its author or by the video's owner, and is removed outright | accepted |
| [0147](0147-engagement-keeps-a-user-copy.md) | Engagement keeps a copy of users for authors' display names | accepted |
| [0148](0148-views-require-a-ready-video.md) | A view report is accepted only for a READY video in Engagement's copy | accepted |
| [0149](0149-views-rows-kept-35-days-without-user-id.md) | Engagement's view rows are kept 35 days and never store the viewer's user ID | accepted |
| [0150](0150-view-threshold.md) | A playback counts as a view after 30 seconds or half the video, whichever is shorter | accepted |
| [0151](0151-analytics-keeps-totals-and-daily-buckets.md) | Analytics keeps a total and daily view counts per video, bucketed by the view's own time | accepted |
| [0152](0152-analytics-deletes-counts-with-a-tombstone.md) | Analytics deletes a video's counts when the video is deleted, and keeps a tombstone for 35 days | accepted |
| [0153](0153-stored-offset-batch-mode-in-go-library.md) | The Go messaging library gets a batch mode that stores offsets in Postgres, and also commits them to Kafka for visibility | accepted |
| [0154](0154-engagement-and-analytics-as-video-sub-resources.md) | Engagement and Analytics are reached as sub-resources of `/videos/{id}` | accepted |
| [0155](0155-gateway-rate-limits-views-likes-comments.md) | The gateway rate-limits view reports, likes and comments using Redis | accepted |
| [0156](0156-phase-4-defaults-and-split.md) | Phase 4 defaults and sub-phases | accepted |
| [0157](0157-users-deleted-before-phase-5-not-reconciled.md) | Users deleted before Video handles user deletion are not reconciled | accepted |
| [0158](0158-video-deletes-a-users-videos-one-at-a-time.md) | On user deletion, Video deletes the user's videos one transaction per video | accepted |
| [0159](0159-kafka-erasure-bound-30-days.md) | A deleted user's personal data is gone from Kafka within 30 days | accepted |
| [0160](0160-cascade-completion-observed-by-tests-and-traces.md) | The cascade's completion is observed by the end-to-end test and by tracing, not by events | accepted |
| [0161](0161-account-deletion-stays-immediate.md) | Account deletion stays immediate, with no grace period | accepted |
| [0162](0162-replay-cli-uses-operations-api.md) | The replay CLI is a client of the Operations API, signed in with the device flow | accepted |
| [0163](0163-operations-replay-api-synchronous-and-capped.md) | The Operations replay API runs replays inside the request, capped at 1,000 records per call | accepted |
| [0164](0164-replay-audit-headers-and-log.md) | Replays are audited by record headers and one structured log line | accepted |
| [0165](0165-operations-computes-consumer-lag.md) | Operations computes consumer lag and DLT counts and exports them as metrics | accepted |
| [0166](0166-grafana-alerts-to-mailpit.md) | Grafana alert rules, provisioned from files, email alerts to Mailpit | accepted |
| [0167](0167-provisioned-dashboard-and-log-export.md) | A provisioned messaging dashboard, and logs exported to Loki over OpenTelemetry | accepted |
| [0168](0168-failure-suite-with-test-only-fault-switch.md) | The failure suite runs compose scenarios, using a test-only fault switch for dead-letter and replay tests | accepted |
| [0169](0169-sub-phases-for-phases-3-and-5.md) | Delivery order before phase 3, and the sub-phases of phases 3 and 5 | accepted |
