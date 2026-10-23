# Phase 1a — Contracts, Topics and Outbox Tombstones Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Lay the shared groundwork for the phase 1 video pipeline:
- outbox tombstones (null-value records) in both messaging libraries;
- the Protobuf contracts for video and media-processing events;
- every phase 1 topic, in the manifest and in Kafbat's decoding map.

**Architecture:**
- **Libraries:** both make `outbox_events.payload` and `event_type` nullable with a new migration (the tables stay identical, ADR-0091), add a tombstone append, publish null-value records, and accept a missing `event-type` header only on null-value records.
- **Contracts:** three new proto files under `contracts/proto/streaming/`. Go code is generated and committed, and Java code is generated at build time (ADR-0079).
- **Topics:** the manifest and Kafbat's map list all 28 phase 1 topics.

**Tech Stack:**
- Java 25 / Spring Boot 4.1.2, with Flyway for the Java library.
- Go 1.26, with goose for the Go library.
- buf v1.75.0, protoc-gen-go v1.36.12, protobuf-java 4.36.2.
- Kafka 4.4 topic manifest.

**Spec:** `docs/superpowers/specs/2026-10-23-phase-1-video-pipeline-design.md` §3. ADRs 0026, 0031, 0060, 0065, 0078, 0091, 0094, 0097, 0104.

## Global Constraints

- **Identical tables** (ADR-0091): after this plan, `outbox_events.payload` and `outbox_events.event_type` are nullable in both libraries, and the other columns are unchanged. Java adds `V2__nullable_outbox_payload.sql` in `classpath:db/messaging-migration`. Go adds `00002_nullable_outbox_payload.sql` in `schema/migrations`.
- **Tombstones** (ADR-0065):
  - A tombstone is an outbox row with a null payload and a null event type. It is published as a Kafka record with a null value and the headers `event-id`, `occurred-at` and `producer`, plus `traceparent` and `tracestate` when present.
  - It has **no** `event-type` header.
  - The metadata parsers allow a missing `event-type` only when the record value is null.
- **Proto style:**
  - `syntax = "proto3"`. buf `STANDARD` lint applies, and `FILE` breaking checks.
  - `option java_multiple_files = true`.
  - The Java package is `com.bograh.streaming.contracts.<pkg>.v1`.
  - The Go package is `github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/<pkg>/v1;<pkg>v1`.
  - Enums start with `<ENUM>_UNSPECIFIED = 0`.
- **Contract content:** the messages, fields and enum values come from spec §3.1 (FailureReason per ADR-0094, VideoStatus per ADR-0097, `thumbnail_key` per ADR-0104). Field numbers are as given in this plan and must never be reused.
- **Topics** (ADR-0078):

  | Kind | Partitions | Config |
  |---|---|---|
  | Event topics | 3 | `retention.ms=604800000` |
  | State topic | 3 | `cleanup.policy=compact,delete.retention.ms=86400000,min.compaction.lag.ms=0` |
  | DLT topics | 3 | `retention.ms=2592000000` |
  | Redrive topics | 3 | `retention.ms=604800000` |

  Names follow `<topic>.<group>.dlt` and `<topic>.<group>.redrive`, for the groups in spec §3.2.
- **Workflow:** commit after every task using Conventional Commits, and do not push. Run Java with `source "$HOME/.sdkman/bin/sdkman-init.sh" && ./mvnw -B …`. Never commit `.superpowers/`.

---

## File Structure

```
libs/java/messaging/src/main/resources/db/messaging-migration/V2__nullable_outbox_payload.sql   (Task 1)
libs/java/messaging/src/main/java/com/bograh/streaming/messaging/outbox/{Outbox,OutboxRow,OutboxRepository,OutboxPublisher}.java  (Task 1)
libs/java/messaging/src/main/java/com/bograh/streaming/messaging/headers/EventMetadata.java       (Task 1)
libs/java/messaging/src/test/java/com/bograh/streaming/messaging/outbox/OutboxTombstoneTest.java  (Task 1)
libs/java/messaging/src/test/java/com/bograh/streaming/messaging/headers/EventMetadataTest.java   (Task 1)
libs/java/messaging/README.md                                                                       (Task 1)
libs/go/messaging/schema/migrations/00002_nullable_outbox_payload.sql                               (Task 2)
libs/go/messaging/outbox/{outbox,repository,publisher}.go, outbox/tombstone_test.go                 (Task 2)
libs/go/messaging/event/metadata.go, event/event_test.go                                            (Task 2)
libs/go/messaging/README.md                                                                         (Task 2)
contracts/proto/streaming/common/v1/media.proto                                                     (Task 3)
contracts/proto/streaming/video/v1/video.proto                                                      (Task 3)
contracts/proto/streaming/mediaprocessing/v1/results.proto                                          (Task 3)
contracts/go/streaming/{common,video,mediaprocessing}/v1/*.pb.go + *_test.go                        (Task 3)
contracts/java/src/test/java/com/bograh/streaming/contracts/{common,video,mediaprocessing}/v1/*Test.java (Task 3)
deploy/compose/kafka/topics.conf, deploy/compose/kafbat/config.yml, deploy/compose/smoke-test.sh   (Task 4)
```

---

### Task 1: Outbox tombstones in the Java library

**Files:**
- Create: `libs/java/messaging/src/main/resources/db/messaging-migration/V2__nullable_outbox_payload.sql`
- Modify: in `libs/java/messaging/src/main/java/com/bograh/streaming/messaging/`:
  - `outbox/Outbox.java`
  - `outbox/OutboxRow.java`
  - `outbox/OutboxRepository.java`
  - `outbox/OutboxPublisher.java`
  - `headers/EventMetadata.java`
- Create: `libs/java/messaging/src/test/java/com/bograh/streaming/messaging/outbox/OutboxTombstoneTest.java`
- Modify: `libs/java/messaging/src/test/java/com/bograh/streaming/messaging/headers/EventMetadataTest.java`
- Modify: `libs/java/messaging/README.md`

**Interfaces:**
- Produces:
  - `public UUID Outbox.appendTombstone(String topic, String key)`. It must run inside a transaction, like `append`.
  - `OutboxRow.eventType()` and `OutboxRow.payload()` become `@Nullable`.
  - `OutboxRepository.insert(…)` accepts a null `eventType` and `payload`.
  - `EventMetadata.eventType()` is `@Nullable`, and null only for null-value records.

Read each file before editing it. The library's existing tests use `Containers`, `TestApplication`, `OutboxRelayTest.readAll(topic, n)` and a `TransactionTemplate`.

- [ ] **Step 1: Write the failing tests**

`OutboxTombstoneTest.java`:

```java
package com.bograh.streaming.messaging.outbox;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.messaging.headers.EventHeaders;
import com.bograh.streaming.messaging.headers.EventMetadata;
import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(classes = TestApplication.class)
class OutboxTombstoneTest {

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @Autowired Outbox outbox;
  @Autowired TransactionTemplate tx;

  @Test
  void aTombstoneIsPublishedWithANullValueAndNoEventType() {
    String topic = "t.tombstone." + UUID.randomUUID();
    UUID eventId = tx.execute(s -> outbox.appendTombstone(topic, "video-1"));

    var records = OutboxRelayTest.readAll(topic, 1);

    assertThat(records).hasSize(1);
    var r = records.getFirst();
    assertThat(r.key()).isEqualTo("video-1");
    assertThat(r.value()).isNull();
    assertThat(new String(r.headers().lastHeader(EventHeaders.EVENT_ID).value(), UTF_8)).isEqualTo(eventId.toString());
    assertThat(r.headers().lastHeader(EventHeaders.EVENT_TYPE)).isNull();
    assertThat(r.headers().lastHeader(EventHeaders.OCCURRED_AT)).isNotNull();
    assertThat(EventMetadata.from(r).eventType()).isNull();
  }

  @Test
  void aTombstoneOutsideATransactionIsRejected() {
    assertThatThrownBy(() -> outbox.appendTombstone("t.any", "video-1"))
        .isInstanceOf(IllegalStateException.class);
  }
}
```

In `EventMetadataTest.java`, add these two tests:

```java
  private static ConsumerRecord<String, byte[]> withoutEventType(byte[] value) {
    var r = new ConsumerRecord<String, byte[]>("video.video-state.v1", 0, 0L, "k", value);
    r.headers().add(EventHeaders.EVENT_ID, UUID.randomUUID().toString().getBytes(UTF_8));
    r.headers().add(EventHeaders.OCCURRED_AT, "2026-10-22T10:15:30Z".getBytes(UTF_8));
    r.headers().add(EventHeaders.PRODUCER, "video".getBytes(UTF_8));
    return r;
  }

  @Test
  void aNullValueRecordMayOmitEventType() {
    assertThat(EventMetadata.from(withoutEventType(null)).eventType()).isNull();
  }

  @Test
  void aRecordWithAValueStillNeedsEventType() {
    assertThatThrownBy(() -> EventMetadata.from(withoutEventType(new byte[] {1})))
        .isInstanceOf(PermanentEventException.class)
        .hasMessageContaining(EventHeaders.EVENT_TYPE);
  }
```

Run: `cd libs/java/messaging && ./mvnw -B -q test -Dtest='OutboxTombstoneTest,EventMetadataTest'`. Expected: compilation failure, because `appendTombstone` does not exist.

- [ ] **Step 2: Add the migration**

`V2__nullable_outbox_payload.sql`:

```sql
-- Tombstones (ADR-0065): a null payload is published as a null-value record, with no event type.
ALTER TABLE outbox_events ALTER COLUMN payload DROP NOT NULL;
ALTER TABLE outbox_events ALTER COLUMN event_type DROP NOT NULL;
ALTER TABLE outbox_events ADD CONSTRAINT outbox_events_tombstone_shape
    CHECK ((payload IS NULL) = (event_type IS NULL));
```

- [ ] **Step 3: Implement**

- **`OutboxRow`:** annotate `eventType` and `payload` with `@Nullable` (from `org.jspecify.annotations`, as the existing fields use).
- **`OutboxRepository.insert`:** annotate the `eventType` and `payload` parameters `@Nullable`. JdbcClient binds null.
- **`Outbox`:** add this method after the `append` overloads. Extract the transaction check and the pending-id bookkeeping into a private helper `insertRow(String topic, String key, @Nullable String eventType, byte @Nullable [] payload, Instant occurredAt)`, and use it from both `append` and `appendTombstone`.

```java
  /**
   * Writes a tombstone for {@code key} to a compacted state topic (ADR-0065): it is published as a
   * null-value record, with no event type. Must run in the transaction that deletes the entity.
   */
  public UUID appendTombstone(String topic, String key) {
    return insertRow(topic, key, null, null, clock.instant());
  }
```

- **`OutboxPublisher.send`:** add the `event-type` header only when `row.eventType() != null`. Pass `row.payload()` as the value; when it is null, the record is a Kafka tombstone.
- **`EventMetadata`:** make `eventType` `@Nullable`. In `from(record)`, read `event-type` with `required(…)` when `record.value() != null`, and with an optional lookup (null if absent) when `record.value() == null`. Update its Javadoc.

- [ ] **Step 4: Document**

In `libs/java/messaging/README.md`, add this row to the "What you get" table:

```markdown
| Delete an entity's state-topic record | `outbox.appendTombstone(stateTopic, entityId)` in the deleting transaction: published as a null-value record (no `event-type` header) | ADR-0065 |
```

- [ ] **Step 5: Run the full build**

Run: `./mvnw -B verify`. Expected: `BUILD SUCCESS`, with the 4 new tests passing and the existing tests still passing.

- [ ] **Step 6: Commit**

```bash
git add libs/java/messaging
git commit -m "feat(messaging-java): outbox tombstones for compacted state topics"
```

---

### Task 2: Outbox tombstones in the Go library

**Files:**
- Create: `libs/go/messaging/schema/migrations/00002_nullable_outbox_payload.sql`
- Modify: `libs/go/messaging/outbox/outbox.go`, `outbox/repository.go`, `outbox/publisher.go`
- Create: `libs/go/messaging/outbox/tombstone_test.go`
- Modify: `libs/go/messaging/event/metadata.go`, `event/event_test.go`
- Modify: `libs/go/messaging/README.md`

**Interfaces:**
- Produces `(*Tx).AppendTombstone(ctx context.Context, topic, key string) (uuid.UUID, error)`.
- A tombstone `Row` has `EventType == ""` and `Payload == nil`.
- `event.ParseMetadata` accepts a missing `event-type` when `r.Value == nil`, and then returns `EventType == ""`.

Read each file before editing it. The existing helpers are:
- in `outbox/helpers_test.go`: `ctx`, `newDB`, `newRow`, `insertRow`, `sentAt` and `producerClient`;
- in `outbox/outbox_test.go`: `quietConfig`, `runInBackground` and `countRows`.

`outbox.New` returns `(*Outbox, error)`.

- [ ] **Step 1: Write the failing tests**

`outbox/tombstone_test.go`:

```go
package outbox

import (
	"context"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestATombstoneIsPublishedWithANilValueAndNoEventType(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "state")
	o, err := New(pool, producerClient(t), "video", quietConfig(), nil)
	require.NoError(t, err)
	runInBackground(t, o)

	var eventID uuid.UUID
	require.NoError(t, o.InTx(ctx, func(ctx context.Context, tx *Tx) error {
		var err error
		eventID, err = tx.AppendTombstone(ctx, topic, "video-1")
		return err
	}))

	recs := testkit.ReadAll(t, topic, 1, 30*time.Second)
	require.Len(t, recs, 1)
	r := recs[0]
	require.Equal(t, "video-1", string(r.Key))
	require.Nil(t, r.Value)
	id, _ := event.Header(r, event.HeaderEventID)
	require.Equal(t, eventID.String(), id)
	_, hasType := event.Header(r, event.HeaderEventType)
	require.False(t, hasType)
	m, err := event.ParseMetadata(r)
	require.NoError(t, err)
	require.Empty(t, m.EventType)
}
```

Add to `event/event_test.go`:

```go
func TestANilValueRecordMayOmitEventType(t *testing.T) {
	r := record(HeaderEventID, uuid.NewString(), HeaderOccurredAt, "2026-10-23T09:00:00Z", HeaderProducer, "video")
	r.Value = nil
	m, err := ParseMetadata(r)
	require.NoError(t, err)
	require.Empty(t, m.EventType)

	r.Value = []byte{1}
	_, err = ParseMetadata(r)
	require.True(t, IsPermanent(err), "a record with a value still needs event-type")
}
```

Run: `cd libs/go/messaging && go test ./event/ ./outbox/ -run 'Tombstone|NilValue'`. Expected: FAIL (`tx.AppendTombstone undefined`, and the metadata test fails).

- [ ] **Step 2: Add the migration**

`schema/migrations/00002_nullable_outbox_payload.sql`:

```sql
-- +goose Up
-- Tombstones (ADR-0065): a null payload is published as a null-value record, with no event type.
ALTER TABLE outbox_events ALTER COLUMN payload DROP NOT NULL;
ALTER TABLE outbox_events ALTER COLUMN event_type DROP NOT NULL;
ALTER TABLE outbox_events ADD CONSTRAINT outbox_events_tombstone_shape
    CHECK ((payload IS NULL) = (event_type IS NULL));

-- +goose Down
ALTER TABLE outbox_events DROP CONSTRAINT outbox_events_tombstone_shape;
ALTER TABLE outbox_events ALTER COLUMN event_type SET NOT NULL;
ALTER TABLE outbox_events ALTER COLUMN payload SET NOT NULL;
```

- [ ] **Step 3: Implement**

- **`repository.go`:**
  - In `insert`, pass `nullable(r.EventType)` instead of `r.EventType`. A nil `r.Payload` already encodes as SQL NULL.
  - In `rowColumns`, change `event_type` to `coalesce(event_type, '')`. `payload` scans NULL into a nil slice.
- **`outbox.go`:** add this method next to `Append`. Factor the shared trace capture, insert and `t.ids` bookkeeping into an unexported `func (t *Tx) appendRow(ctx context.Context, row Row) (uuid.UUID, error)` used by both methods.

```go
// AppendTombstone writes a tombstone for key to a compacted state topic (ADR-0065). It is published as
// a nil-value record with no event-type header. Call it in the transaction that deletes the entity.
func (t *Tx) AppendTombstone(ctx context.Context, topic, key string) (uuid.UUID, error) {
	return t.appendRow(ctx, Row{EventID: uuid.New(), Topic: topic, Key: key, OccurredAt: t.o.now().UTC()})
}
```

- **`publisher.go`, in `record`:** add the `event-type` header only when `r.EventType != ""`. `Value: r.Payload` is nil for a tombstone, which franz-go sends as a null value.
- **`event/metadata.go`:**
  - Read `event-type` as required only when `r.Value != nil`. Otherwise use `Header(r, HeaderEventType)` and accept a missing one.
  - Keep `event-id`, `occurred-at` and `producer` required for every record.
  - Update the doc comment.

- [ ] **Step 4: Document**

In `libs/go/messaging/README.md`, add this row to the "What you get" table:

```markdown
| Delete an entity's state-topic record | `tx.AppendTombstone(ctx, stateTopic, entityID)` in the deleting transaction: a nil-value record without `event-type` | ADR-0065 |
```

- [ ] **Step 5: Run the tests**

Run: `gofmt -l . && go vet ./... && go test -race -count=1 -p 1 ./schema/ ./event/ ./outbox/`. Expected: all `ok`. The schema tests check that `Migrate` is a no-op the second time and that migrations coexist, so they now cover two migrations.

- [ ] **Step 6: Commit**

```bash
git add libs/go/messaging
git commit -m "feat(messaging-go): outbox tombstones for compacted state topics"
```

---
### Task 3: Video and media-processing contracts

**Files:**
- Create: `contracts/proto/streaming/common/v1/media.proto`
- Create: `contracts/proto/streaming/video/v1/video.proto`
- Create: `contracts/proto/streaming/mediaprocessing/v1/results.proto`
- Generate: `contracts/go/streaming/{common,video,mediaprocessing}/v1/*.pb.go`, using `buf generate`
- Create: `contracts/go/streaming/video/v1/video_test.go` and `contracts/go/streaming/mediaprocessing/v1/results_test.go`
- Create: `contracts/java/src/test/java/com/bograh/streaming/contracts/video/v1/VideoContractsTest.java` and `contracts/java/src/test/java/com/bograh/streaming/contracts/mediaprocessing/v1/ResultContractsTest.java`

**Interfaces:**
- Produces these Go packages:
  - `commonv1`, which has `FailureReason` and `Rendition`;
  - `videov1`, which has `VideoStatus`, `Video`, `VideoUploaded`, `VideoReady`, `VideoProcessingFailed`, `VideoDetailsChanged` and `VideoDeleted`;
  - `mediaprocessingv1`, which has `TranscodingCompleted`, `TranscodingFailed`, `ThumbnailGenerated` and `ThumbnailFailed`.
- Produces the matching Java classes, in `com.bograh.streaming.contracts.{common,video,mediaprocessing}.v1`.
- buf `STANDARD` lint requires enum values to carry the enum name as a prefix. So `INVALID_INPUT` is written `FAILURE_REASON_INVALID_INPUT`, and `READY` is written `VIDEO_STATUS_READY`.

The existing `contracts/proto/streaming/platform/v1/probe.proto` and its tests (`contracts/go/streaming/platform/v1/probe_test.go`, `contracts/java/src/test/java/com/bograh/streaming/contracts/platform/v1/ProbeTest.java`) are the style to follow. `contracts/check.sh` lints, checks for breaking changes against origin/main, regenerates the Go code and fails if it is stale. Install the tools if they are missing:

```bash
go install github.com/bufbuild/buf/cmd/buf@v1.75.0
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
```

- [ ] **Step 1: Write the protos**

`contracts/proto/streaming/common/v1/media.proto`:

```proto
syntax = "proto3";

package streaming.common.v1;

option go_package = "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/common/v1;commonv1";
option java_multiple_files = true;
option java_package = "com.bograh.streaming.contracts.common.v1";

// FailureReason says why media processing failed (ADR-0094). Consumers treat
// values they don't know as a generic failure.
enum FailureReason {
  FAILURE_REASON_UNSPECIFIED = 0;
  // Not a video, or corrupt.
  FAILURE_REASON_INVALID_INPUT = 1;
  // A container or codec that is not supported.
  FAILURE_REASON_UNSUPPORTED_FORMAT = 2;
  // The encoder failed.
  FAILURE_REASON_PROCESSING_ERROR = 3;
  // Every attempt was used (ADR-0095).
  FAILURE_REASON_ATTEMPTS_EXHAUSTED = 4;
  // Video's watchdog gave up waiting (ADR-0095).
  FAILURE_REASON_TIMED_OUT = 5;
}

// Rendition is one HLS variant (ADR-0045, ADR-0098).
message Rendition {
  // For example "720p".
  string name = 1;
  int32 width = 2;
  int32 height = 3;
  // Peak bandwidth, as in the master playlist's BANDWIDTH attribute.
  int32 bandwidth_bps = 4;
}
```

`contracts/proto/streaming/video/v1/video.proto`:

```proto
syntax = "proto3";

package streaming.video.v1;

import "google/protobuf/timestamp.proto";
import "streaming/common/v1/media.proto";

option go_package = "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/video/v1;videov1";
option java_multiple_files = true;
option java_package = "com.bograh.streaming.contracts.video.v1";

// VideoStatus is the video lifecycle (ADR-0097).
enum VideoStatus {
  VIDEO_STATUS_UNSPECIFIED = 0;
  VIDEO_STATUS_AWAITING_UPLOAD = 1;
  VIDEO_STATUS_PROCESSING = 2;
  VIDEO_STATUS_READY = 3;
  VIDEO_STATUS_FAILED = 4;
  VIDEO_STATUS_EXPIRED = 5;
  VIDEO_STATUS_DELETED = 6;
}

// Video is the full state of a video, carried by every Video event and by the
// compacted state topic (ADR-0026, ADR-0060, ADR-0065). Consumers apply it only
// if version is higher than the one they hold (ADR-0032).
message Video {
  string video_id = 1;
  string owner_id = 2;
  string title = 3;
  string description = 4;
  VideoStatus status = 5;
  int64 version = 6;
  google.protobuf.Timestamp created_at = 7;
  google.protobuf.Timestamp updated_at = 8;
  // Media key of the poster, e.g. "{video_id}/thumbnails/poster.jpg" (ADR-0104).
  optional string thumbnail_key = 9;
  // Media key of the HLS master playlist, e.g. "{video_id}/hls/master.m3u8".
  optional string master_playlist_key = 10;
  repeated streaming.common.v1.Rendition renditions = 11;
  double duration_seconds = 12;
  // Set when status is FAILED (ADR-0094).
  streaming.common.v1.FailureReason failure_reason = 13;
  string failure_detail = 14;
}

// VideoUploaded: the upload completed and the video is PROCESSING.
message VideoUploaded {
  Video video = 1;
  // Key of the source object in the uploads bucket, e.g. "{video_id}/source".
  string source_key = 2;
}

// VideoReady: the video became READY.
message VideoReady {
  Video video = 1;
}

// VideoProcessingFailed: the video became FAILED.
message VideoProcessingFailed {
  Video video = 1;
}

// VideoDetailsChanged: a non-lifecycle attribute changed (title, description, thumbnail).
message VideoDetailsChanged {
  Video video = 1;
}

// VideoDeleted: the video was deleted; video.status is DELETED.
message VideoDeleted {
  Video video = 1;
}
```

`contracts/proto/streaming/mediaprocessing/v1/results.proto`:

```proto
syntax = "proto3";

package streaming.mediaprocessing.v1;

import "streaming/common/v1/media.proto";

option go_package = "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/mediaprocessing/v1;mediaprocessingv1";
option java_multiple_files = true;
option java_package = "com.bograh.streaming.contracts.mediaprocessing.v1";

// Results of Media Processing, consumed only by Video (ADR-0042). Each carries
// the version of the VideoUploaded event it answers (ADR-0060).

// TranscodingCompleted: the HLS renditions are in storage.
message TranscodingCompleted {
  string video_id = 1;
  int64 video_version = 2;
  // Media key of the master playlist, e.g. "{video_id}/hls/master.m3u8".
  string master_playlist_key = 3;
  repeated streaming.common.v1.Rendition renditions = 4;
  double duration_seconds = 5;
}

// TranscodingFailed: transcoding gave up.
message TranscodingFailed {
  string video_id = 1;
  int64 video_version = 2;
  streaming.common.v1.FailureReason reason = 3;
  // For humans; never parsed.
  string detail = 4;
  int32 attempts = 5;
}

// ThumbnailGenerated: the poster image is in storage.
message ThumbnailGenerated {
  string video_id = 1;
  int64 video_version = 2;
  // Media key, e.g. "{video_id}/thumbnails/poster.jpg".
  string thumbnail_key = 3;
  int32 width = 4;
  int32 height = 5;
}

// ThumbnailFailed: no thumbnail; the video lifecycle is unaffected (ADR-0050).
message ThumbnailFailed {
  string video_id = 1;
  int64 video_version = 2;
  streaming.common.v1.FailureReason reason = 3;
  string detail = 4;
}
```

- [ ] **Step 2: Write the round-trip tests**

`contracts/go/streaming/video/v1/video_test.go`:

```go
package videov1_test

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/common/v1"
	videov1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/video/v1"
)

func TestVideoReadyRoundTrip(t *testing.T) {
	in := &videov1.VideoReady{Video: &videov1.Video{
		VideoId: "v-1", OwnerId: "u-1", Title: "t", Status: videov1.VideoStatus_VIDEO_STATUS_READY, Version: 3,
		CreatedAt: timestamppb.Now(), ThumbnailKey: proto.String("v-1/thumbnails/poster.jpg"),
		MasterPlaylistKey: proto.String("v-1/hls/master.m3u8"),
		Renditions:        []*commonv1.Rendition{{Name: "720p", Width: 1280, Height: 720, BandwidthBps: 2996000}},
		DurationSeconds:   10,
	}}
	b, err := proto.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	out := &videov1.VideoReady{}
	if err := proto.Unmarshal(b, out); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(in, out) {
		t.Fatalf("round trip mismatch: got %v want %v", out, in)
	}
	if string(out.ProtoReflect().Descriptor().FullName()) != "streaming.video.v1.VideoReady" {
		t.Fatalf("unexpected full name %s", out.ProtoReflect().Descriptor().FullName())
	}
}

func TestUnsetThumbnailIsAbsent(t *testing.T) {
	v := &videov1.Video{VideoId: "v-1"}
	if v.ThumbnailKey != nil {
		t.Fatal("thumbnail_key must be optional (presence tracked)")
	}
}
```

`contracts/go/streaming/mediaprocessing/v1/results_test.go`:

```go
package mediaprocessingv1_test

import (
	"testing"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/common/v1"
	mediaprocessingv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/mediaprocessing/v1"
)

func TestTranscodingFailedRoundTrip(t *testing.T) {
	in := &mediaprocessingv1.TranscodingFailed{VideoId: "v-1", VideoVersion: 2,
		Reason: commonv1.FailureReason_FAILURE_REASON_ATTEMPTS_EXHAUSTED, Detail: "timeout", Attempts: 3}
	b, err := proto.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	out := &mediaprocessingv1.TranscodingFailed{}
	if err := proto.Unmarshal(b, out); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(in, out) {
		t.Fatalf("round trip mismatch: got %v want %v", out, in)
	}
}
```

`VideoContractsTest.java`:

```java
package com.bograh.streaming.contracts.video.v1;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.contracts.common.v1.Rendition;
import org.junit.jupiter.api.Test;

class VideoContractsTest {

  @Test
  void videoUploadedRoundTrips() throws Exception {
    var in = VideoUploaded.newBuilder()
        .setVideo(Video.newBuilder().setVideoId("v-1").setOwnerId("u-1").setStatus(VideoStatus.VIDEO_STATUS_PROCESSING)
            .setVersion(2).addRenditions(Rendition.newBuilder().setName("360p").setHeight(360)))
        .setSourceKey("v-1/source")
        .build();

    var out = VideoUploaded.parseFrom(in.toByteArray());

    assertThat(out).isEqualTo(in);
    assertThat(VideoUploaded.getDescriptor().getFullName()).isEqualTo("streaming.video.v1.VideoUploaded");
    assertThat(out.getVideo().hasThumbnailKey()).isFalse();
  }
}
```

`ResultContractsTest.java`:

```java
package com.bograh.streaming.contracts.mediaprocessing.v1;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.contracts.common.v1.FailureReason;
import org.junit.jupiter.api.Test;

class ResultContractsTest {

  @Test
  void thumbnailFailedRoundTrips() throws Exception {
    var in = ThumbnailFailed.newBuilder().setVideoId("v-1").setVideoVersion(2)
        .setReason(FailureReason.FAILURE_REASON_INVALID_INPUT).setDetail("not a video").build();

    assertThat(ThumbnailFailed.parseFrom(in.toByteArray())).isEqualTo(in);
  }
}
```

- [ ] **Step 3: Generate and run**

Run, from the repository root:

```bash
(cd contracts/proto && buf lint && buf generate)
(cd contracts/go && go mod tidy && go vet ./... && go test ./...)
(cd contracts/java && ./mvnw -B verify)
contracts/check.sh   # after committing the generated Go code; it fails on stale code
```

Expected: buf is silent, then `ok` for the Go platform, video and mediaprocessing packages, `BUILD SUCCESS` for Java, and `contracts OK` from check.sh. `buf breaking` passes because the changes only add files.

- [ ] **Step 4: Commit**

```bash
git add contracts
git commit -m "feat(contracts): video and media-processing event contracts"
```

---

### Task 4: Phase 1 topics and Kafbat decoding

**Files:**
- Modify: `deploy/compose/kafka/topics.conf` (append)
- Modify: `deploy/compose/kafbat/config.yml` (extend `protobufMessageNameByTopic`)
- Modify: `deploy/compose/smoke-test.sh` (the kafka check)

- [ ] **Step 1: Append to `topics.conf`**

Append these lines exactly. There are 28 topics.

```
# Phase 1: video pipeline (spec 2026-10-23-phase-1, §3.2). Event, state, then per-group DLT and redrive topics.
video.video-uploaded.v1                                                3  retention.ms=604800000
video.video-ready.v1                                                   3  retention.ms=604800000
video.video-processing-failed.v1                                       3  retention.ms=604800000
video.video-details-changed.v1                                         3  retention.ms=604800000
video.video-deleted.v1                                                 3  retention.ms=604800000
video.video-state.v1                                                   3  cleanup.policy=compact,delete.retention.ms=86400000,min.compaction.lag.ms=0
media-processing.transcoding-completed.v1                              3  retention.ms=604800000
media-processing.transcoding-failed.v1                                 3  retention.ms=604800000
media-processing.thumbnail-generated.v1                                3  retention.ms=604800000
media-processing.thumbnail-failed.v1                                   3  retention.ms=604800000
video.video-uploaded.v1.transcoder.dlt                                 3  retention.ms=2592000000
video.video-uploaded.v1.transcoder.redrive                             3  retention.ms=604800000
video.video-uploaded.v1.thumbnailer.dlt                                3  retention.ms=2592000000
video.video-uploaded.v1.thumbnailer.redrive                            3  retention.ms=604800000
video.video-deleted.v1.transcoder-cleanup.dlt                          3  retention.ms=2592000000
video.video-deleted.v1.transcoder-cleanup.redrive                      3  retention.ms=604800000
video.video-deleted.v1.thumbnailer-cleanup.dlt                         3  retention.ms=2592000000
video.video-deleted.v1.thumbnailer-cleanup.redrive                     3  retention.ms=604800000
video.video-deleted.v1.video-upload-cleanup.dlt                        3  retention.ms=2592000000
video.video-deleted.v1.video-upload-cleanup.redrive                    3  retention.ms=604800000
media-processing.transcoding-completed.v1.video.dlt                    3  retention.ms=2592000000
media-processing.transcoding-completed.v1.video.redrive                3  retention.ms=604800000
media-processing.transcoding-failed.v1.video.dlt                       3  retention.ms=2592000000
media-processing.transcoding-failed.v1.video.redrive                   3  retention.ms=604800000
media-processing.thumbnail-generated.v1.video.dlt                      3  retention.ms=2592000000
media-processing.thumbnail-generated.v1.video.redrive                  3  retention.ms=604800000
media-processing.thumbnail-failed.v1.video.dlt                         3  retention.ms=2592000000
media-processing.thumbnail-failed.v1.video.redrive                     3  retention.ms=604800000
```

- [ ] **Step 2: Extend Kafbat's map**

In `deploy/compose/kafbat/config.yml`, add these entries under `protobufMessageNameByTopic`, after the `smoke.probe.v1` entry, with the same indentation. DLT and redrive topics decode as their source topic's type. The state topic's value is a bare `Video`.

```yaml
              "video.video-uploaded.v1": streaming.video.v1.VideoUploaded
              "video.video-ready.v1": streaming.video.v1.VideoReady
              "video.video-processing-failed.v1": streaming.video.v1.VideoProcessingFailed
              "video.video-details-changed.v1": streaming.video.v1.VideoDetailsChanged
              "video.video-deleted.v1": streaming.video.v1.VideoDeleted
              "video.video-state.v1": streaming.video.v1.Video
              "media-processing.transcoding-completed.v1": streaming.mediaprocessing.v1.TranscodingCompleted
              "media-processing.transcoding-failed.v1": streaming.mediaprocessing.v1.TranscodingFailed
              "media-processing.thumbnail-generated.v1": streaming.mediaprocessing.v1.ThumbnailGenerated
              "media-processing.thumbnail-failed.v1": streaming.mediaprocessing.v1.ThumbnailFailed
              "video.video-uploaded.v1.transcoder.dlt": streaming.video.v1.VideoUploaded
              "video.video-uploaded.v1.transcoder.redrive": streaming.video.v1.VideoUploaded
              "video.video-uploaded.v1.thumbnailer.dlt": streaming.video.v1.VideoUploaded
              "video.video-uploaded.v1.thumbnailer.redrive": streaming.video.v1.VideoUploaded
              "video.video-deleted.v1.transcoder-cleanup.dlt": streaming.video.v1.VideoDeleted
              "video.video-deleted.v1.transcoder-cleanup.redrive": streaming.video.v1.VideoDeleted
              "video.video-deleted.v1.thumbnailer-cleanup.dlt": streaming.video.v1.VideoDeleted
              "video.video-deleted.v1.thumbnailer-cleanup.redrive": streaming.video.v1.VideoDeleted
              "video.video-deleted.v1.video-upload-cleanup.dlt": streaming.video.v1.VideoDeleted
              "video.video-deleted.v1.video-upload-cleanup.redrive": streaming.video.v1.VideoDeleted
              "media-processing.transcoding-completed.v1.video.dlt": streaming.mediaprocessing.v1.TranscodingCompleted
              "media-processing.transcoding-completed.v1.video.redrive": streaming.mediaprocessing.v1.TranscodingCompleted
              "media-processing.transcoding-failed.v1.video.dlt": streaming.mediaprocessing.v1.TranscodingFailed
              "media-processing.transcoding-failed.v1.video.redrive": streaming.mediaprocessing.v1.TranscodingFailed
              "media-processing.thumbnail-generated.v1.video.dlt": streaming.mediaprocessing.v1.ThumbnailGenerated
              "media-processing.thumbnail-generated.v1.video.redrive": streaming.mediaprocessing.v1.ThumbnailGenerated
              "media-processing.thumbnail-failed.v1.video.dlt": streaming.mediaprocessing.v1.ThumbnailFailed
              "media-processing.thumbnail-failed.v1.video.redrive": streaming.mediaprocessing.v1.ThumbnailFailed
```

- [ ] **Step 3: Check compaction in the smoke test**

In `deploy/compose/smoke-test.sh`, in the kafka check, add this after the `auto.create.topics.enable` assertion. Follow the existing `"${DC[@]}" exec -T kafka "$KAFKA_BIN/…"` and `fail` patterns, and use `grep … >/dev/null` rather than `grep -q`, because `pipefail` is on.

```bash
  "${DC[@]}" exec -T kafka "$KAFKA_BIN/kafka-configs.sh" --bootstrap-server kafka:9092 \
    --entity-type topics --entity-name video.video-state.v1 --describe \
    | grep 'cleanup.policy=compact' >/dev/null || fail "kafka: video.video-state.v1 must be compacted"
```

- [ ] **Step 4: Verify against the stack**

```bash
cd deploy/compose
docker compose up -d kafka kafka-init kafbat-ui
docker compose logs kafka-init | tail -3          # expect "topics provisioned"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list | grep -cE '^(video|media-processing)\.'   # expect 28
./smoke-test.sh kafka kafbat                       # expect PASS for both
docker compose down
```

The stack runs only for this verification, so stop it afterwards.

- [ ] **Step 5: Commit**

```bash
git add deploy/compose
git commit -m "feat(compose): phase 1 video pipeline topics and Kafbat decoding"
```
