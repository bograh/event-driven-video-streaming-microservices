package com.bograh.streaming.messaging.headers;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.messaging.consumer.PermanentEventException;
import java.time.Instant;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class EventMetadataTest {

  private static ConsumerRecord<String, byte[]> record() {
    return new ConsumerRecord<>("video.video-uploaded.v1", 0, 0L, "k", new byte[0]);
  }

  @Test
  void parsesAllHeaders() {
    UUID id = UUID.randomUUID();
    var r = record();
    r.headers().add(EventHeaders.EVENT_ID, id.toString().getBytes(UTF_8));
    r.headers().add(EventHeaders.EVENT_TYPE, "streaming.video.v1.VideoUploaded".getBytes(UTF_8));
    r.headers().add(EventHeaders.OCCURRED_AT, "2026-10-22T10:15:30Z".getBytes(UTF_8));
    r.headers().add(EventHeaders.PRODUCER, "video".getBytes(UTF_8));

    EventMetadata m = EventMetadata.from(r);

    assertThat(m.eventId()).isEqualTo(id);
    assertThat(m.eventType()).isEqualTo("streaming.video.v1.VideoUploaded");
    assertThat(m.occurredAt()).isEqualTo(Instant.parse("2026-10-22T10:15:30Z"));
    assertThat(m.producer()).isEqualTo("video");
  }

  @Test
  void missingEventIdIsPermanent() {
    assertThatThrownBy(() -> EventMetadata.from(record()))
        .isInstanceOf(PermanentEventException.class)
        .hasMessageContaining(EventHeaders.EVENT_ID);
  }

  @Test
  void malformedEventIdIsPermanent() {
    var r = record();
    r.headers().add(EventHeaders.EVENT_ID, "not-a-uuid".getBytes(UTF_8));
    r.headers().add(EventHeaders.EVENT_TYPE, "t".getBytes(UTF_8));
    r.headers().add(EventHeaders.OCCURRED_AT, "2026-10-22T10:15:30Z".getBytes(UTF_8));
    r.headers().add(EventHeaders.PRODUCER, "p".getBytes(UTF_8));

    assertThatThrownBy(() -> EventMetadata.from(r)).isInstanceOf(PermanentEventException.class);
  }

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

  @Test
  void isTombstoneIsTrueOnlyForANullValue() {
    assertThat(EventMetadata.isTombstone(withoutEventType(null))).isTrue();
    assertThat(EventMetadata.isTombstone(withoutEventType(new byte[0]))).isFalse();
  }
}
