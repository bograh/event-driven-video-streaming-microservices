package com.bograh.streaming.messaging.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.ListenerExecutionFailedException;

class DeadLetterHeadersTest {

  private static String value(Headers headers, String name) {
    return new String(headers.lastHeader(name).value(), UTF_8);
  }

  @Test
  void buildsTheSharedTextHeaders() {
    var record = new ConsumerRecord<>("orders.v1", 2, 41L, "order-1", new byte[] {1});
    Headers h = DeadLetterHeaders.build(record, "billing", new IllegalStateException("db timeout"), 5,
        Instant.parse("2026-10-23T09:00:00Z"));

    assertThat(value(h, DeadLetterHeaders.ORIGINAL_TOPIC)).isEqualTo("orders.v1");
    assertThat(value(h, DeadLetterHeaders.ORIGINAL_PARTITION)).isEqualTo("2");
    assertThat(value(h, DeadLetterHeaders.ORIGINAL_OFFSET)).isEqualTo("41");
    assertThat(value(h, DeadLetterHeaders.CONSUMER_GROUP)).isEqualTo("billing");
    assertThat(value(h, DeadLetterHeaders.ERROR_CLASS)).isEqualTo("java.lang.IllegalStateException");
    assertThat(value(h, DeadLetterHeaders.ERROR_MESSAGE)).isEqualTo("db timeout");
    assertThat(value(h, DeadLetterHeaders.ATTEMPTS)).isEqualTo("5");
    assertThat(value(h, DeadLetterHeaders.FAILED_AT)).isEqualTo("2026-10-23T09:00:00Z");
  }

  @Test
  void aNullExceptionMessageBecomesEmpty() {
    var record = new ConsumerRecord<>("orders.v1", 0, 1L, "order-1", new byte[] {1});
    Headers h = DeadLetterHeaders.build(record, "billing", new IllegalStateException(), 1, Instant.now());

    assertThat(value(h, DeadLetterHeaders.ERROR_MESSAGE)).isEmpty();
  }

  @Test
  void unwrapsSpringsListenerException() {
    var cause = new PermanentEventException("bad payload");
    assertThat(DeadLetterHeaders.listenerError(new ListenerExecutionFailedException("listener failed", cause)))
        .isSameAs(cause);
  }

  @Test
  void keepsOnlyTheLastOfEachDltHeader() {
    Headers headers = new RecordHeaders();
    headers.add("event-id", "e1".getBytes(UTF_8));
    headers.add(DeadLetterHeaders.ATTEMPTS, "5".getBytes(UTF_8));
    headers.add(DeadLetterHeaders.ATTEMPTS, "1".getBytes(UTF_8));

    DeadLetterHeaders.keepLastOnly(headers);

    assertThat(headers.headers(DeadLetterHeaders.ATTEMPTS)).hasSize(1);
    assertThat(value(headers, DeadLetterHeaders.ATTEMPTS)).isEqualTo("1");
    assertThat(value(headers, "event-id")).isEqualTo("e1");
  }

  @Test
  void truncatesLongMessagesToValidUtf8() {
    String message = "é".repeat(3000); // 6,000 bytes
    String truncated = DeadLetterHeaders.truncate(message);
    assertThat(truncated.getBytes(UTF_8).length).isLessThanOrEqualTo(4000);
    assertThat(message).startsWith(truncated);
  }
}
