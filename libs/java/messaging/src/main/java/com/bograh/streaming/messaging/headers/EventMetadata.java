package com.bograh.streaming.messaging.headers;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.bograh.streaming.messaging.consumer.PermanentEventException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

/** Event metadata carried in record headers (ADR-0076). */
public record EventMetadata(UUID eventId, String eventType, Instant occurredAt, String producer) {

  /** Reads the metadata; missing or malformed headers are permanent failures. */
  public static EventMetadata from(ConsumerRecord<?, ?> record) {
    try {
      return new EventMetadata(
          UUID.fromString(required(record, EventHeaders.EVENT_ID)),
          required(record, EventHeaders.EVENT_TYPE),
          Instant.parse(required(record, EventHeaders.OCCURRED_AT)),
          required(record, EventHeaders.PRODUCER));
    } catch (IllegalArgumentException | DateTimeParseException e) {
      throw new PermanentEventException("Malformed event headers on " + record.topic() + ": " + e.getMessage(), e);
    }
  }

  private static String required(ConsumerRecord<?, ?> record, String name) {
    Header header = record.headers().lastHeader(name);
    if (header == null || header.value() == null) {
      throw new PermanentEventException("Missing header '" + name + "' on " + record.topic());
    }
    return new String(header.value(), UTF_8);
  }
}
