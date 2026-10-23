package com.bograh.streaming.messaging.outbox;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.messaging.headers.EventHeaders;
import com.bograh.streaming.messaging.headers.EventMetadata;
import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import java.time.Instant;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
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
  @Autowired OutboxRepository repository;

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

  @Test
  void aPayloadWithoutAnEventTypeViolatesTheShapeConstraint() {
    assertThatThrownBy(() -> repository.insert(UUID.randomUUID(), "t.any", "k", null, new byte[] {1}, Instant.now(), null, null))
        .isInstanceOf(DataIntegrityViolationException.class);
  }

  @Test
  void anEventTypeWithoutAPayloadViolatesTheShapeConstraint() {
    assertThatThrownBy(() -> repository.insert(UUID.randomUUID(), "t.any", "k", "x.Type", null, Instant.now(), null, null))
        .isInstanceOf(DataIntegrityViolationException.class);
  }
}
