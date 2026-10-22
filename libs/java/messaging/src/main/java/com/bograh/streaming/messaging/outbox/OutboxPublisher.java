package com.bograh.streaming.messaging.outbox;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.bograh.streaming.messaging.headers.EventHeaders;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

/** Sends outbox rows as Kafka records with ADR-0076 headers and waits for acknowledgements. */
public class OutboxPublisher {

  private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

  private final KafkaTemplate<String, byte[]> template;
  private final String producerName;
  private final Duration ackTimeout;

  public OutboxPublisher(KafkaTemplate<String, byte[]> template, String producerName, Duration ackTimeout) {
    this.template = template;
    this.producerName = producerName;
    this.ackTimeout = ackTimeout;
  }

  /** Publishes the rows and returns the ids Kafka acknowledged; failures are logged and omitted. */
  public List<Long> publish(List<OutboxRow> rows) {
    List<CompletableFuture<SendResult<String, byte[]>>> futures = new ArrayList<>(rows.size());
    for (OutboxRow row : rows) {
      futures.add(send(row));
    }
    List<Long> acknowledged = new ArrayList<>(rows.size());
    for (int i = 0; i < rows.size(); i++) {
      OutboxRow row = rows.get(i);
      try {
        futures.get(i).get(ackTimeout.toMillis(), TimeUnit.MILLISECONDS);
        acknowledged.add(row.id());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        log.warn("Interrupted while publishing outbox row {}", row.id());
        break;
      } catch (Exception e) {
        log.warn("Publishing outbox row {} (event {}) to {} failed; it stays unsent",
            row.id(), row.eventId(), row.topic(), e);
      }
    }
    return acknowledged;
  }

  private CompletableFuture<SendResult<String, byte[]>> send(OutboxRow row) {
    try {
      RecordHeaders headers = new RecordHeaders();
      headers.add(EventHeaders.EVENT_ID, row.eventId().toString().getBytes(UTF_8));
      headers.add(EventHeaders.EVENT_TYPE, row.eventType().getBytes(UTF_8));
      headers.add(EventHeaders.OCCURRED_AT, row.occurredAt().toString().getBytes(UTF_8));
      headers.add(EventHeaders.PRODUCER, producerName.getBytes(UTF_8));
      if (row.traceparent() != null) headers.add(EventHeaders.TRACEPARENT, row.traceparent().getBytes(UTF_8));
      if (row.tracestate() != null) headers.add(EventHeaders.TRACESTATE, row.tracestate().getBytes(UTF_8));
      return template.send(new ProducerRecord<>(row.topic(), null, row.key(), row.payload(), headers));
    } catch (RuntimeException e) {
      return CompletableFuture.failedFuture(e);
    }
  }
}
