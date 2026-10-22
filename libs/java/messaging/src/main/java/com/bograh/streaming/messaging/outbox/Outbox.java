package com.bograh.streaming.messaging.outbox;

import com.bograh.streaming.messaging.headers.EventHeaders;
import com.bograh.streaming.messaging.tracing.TraceContextCodec;
import com.google.protobuf.Message;
import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Appends events to the transactional outbox in the caller's transaction (ADR-0034).
 * The event ID is assigned here and survives republishes and replays (ADR-0035, ADR-0076).
 */
public class Outbox {

  private final OutboxRepository repository;
  private final TraceContextCodec traceContext;
  private final Clock clock;

  public Outbox(OutboxRepository repository, TraceContextCodec traceContext, Clock clock) {
    this.repository = repository;
    this.traceContext = traceContext;
    this.clock = clock;
  }

  public UUID append(String topic, String key, Message payload) {
    return append(topic, key, payload, clock.instant());
  }

  public UUID append(String topic, String key, Message payload, Instant occurredAt) {
    if (!TransactionSynchronizationManager.isActualTransactionActive()) {
      throw new IllegalStateException("Outbox.append must run inside the transaction that changes state");
    }
    UUID eventId = UUID.randomUUID();
    Map<String, String> trace = traceContext.captureCurrent();
    repository.insert(eventId, topic, key, payload.getDescriptorForType().getFullName(),
        payload.toByteArray(), occurredAt,
        trace.get(EventHeaders.TRACEPARENT), trace.get(EventHeaders.TRACESTATE));
    return eventId;
  }
}
