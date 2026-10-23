package com.bograh.streaming.messaging.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.time.Instant;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.kafka.KafkaException;

/** Text headers added to dead-lettered records, shared with the Go library (ADR-0093). */
public final class DeadLetterHeaders {
  public static final String ORIGINAL_TOPIC = "dlt-original-topic";
  public static final String ORIGINAL_PARTITION = "dlt-original-partition";
  public static final String ORIGINAL_OFFSET = "dlt-original-offset";
  public static final String CONSUMER_GROUP = "dlt-consumer-group";
  public static final String ERROR_CLASS = "dlt-error-class";
  public static final String ERROR_MESSAGE = "dlt-error-message";
  public static final String ATTEMPTS = "dlt-attempts";
  public static final String FAILED_AT = "dlt-failed-at";

  static final List<String> NAMES = List.of(ORIGINAL_TOPIC, ORIGINAL_PARTITION, ORIGINAL_OFFSET,
      CONSUMER_GROUP, ERROR_CLASS, ERROR_MESSAGE, ATTEMPTS, FAILED_AT);
  static final int MAX_ERROR_MESSAGE_BYTES = 4000;

  private DeadLetterHeaders() {}

  static Headers build(ConsumerRecord<?, ?> record, String group, Throwable error, int attempts, Instant failedAt) {
    Headers headers = new RecordHeaders();
    add(headers, ORIGINAL_TOPIC, record.topic());
    add(headers, ORIGINAL_PARTITION, Integer.toString(record.partition()));
    add(headers, ORIGINAL_OFFSET, Long.toString(record.offset()));
    add(headers, CONSUMER_GROUP, group);
    add(headers, ERROR_CLASS, error.getClass().getName());
    add(headers, ERROR_MESSAGE, truncate(error.getMessage() == null ? "" : error.getMessage()));
    add(headers, ATTEMPTS, Integer.toString(attempts));
    add(headers, FAILED_AT, failedAt.toString());
    return headers;
  }

  /** The exception the listener threw, without Spring's wrappers. */
  static Throwable listenerError(Throwable ex) {
    Throwable t = ex;
    while (t instanceof KafkaException && t.getCause() != null) {
      t = t.getCause();
    }
    return t;
  }

  /** A redriven record already carries dlt-* headers; keep only the newest of each. */
  static void keepLastOnly(Headers headers) {
    for (String name : NAMES) {
      Header last = headers.lastHeader(name);
      if (last != null) {
        headers.remove(name);
        headers.add(last);
      }
    }
  }

  static String truncate(String message) {
    byte[] bytes = message.getBytes(UTF_8);
    if (bytes.length <= MAX_ERROR_MESSAGE_BYTES) return message;
    try {
      return UTF_8.newDecoder().onMalformedInput(CodingErrorAction.IGNORE)
          .decode(ByteBuffer.wrap(bytes, 0, MAX_ERROR_MESSAGE_BYTES)).toString();
    } catch (CharacterCodingException e) {
      throw new IllegalStateException(e);
    }
  }

  private static void add(Headers headers, String name, String value) {
    headers.add(name, value.getBytes(UTF_8));
  }
}
