package com.bograh.streaming.messaging.outbox;

import com.bograh.streaming.messaging.headers.EventHeaders;
import com.bograh.streaming.messaging.tracing.TraceContextCodec;
import com.google.protobuf.Message;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Appends events to the transactional outbox in the caller's transaction (ADR-0034).
 * The event ID is assigned here and survives republishes and replays (ADR-0035, ADR-0076).
 */
public class Outbox {

  private static final Object PENDING_KEY = new Object();

  private final OutboxRepository repository;
  private final TraceContextCodec traceContext;
  private final Clock clock;
  private final OutboxDispatcher dispatcher;

  public Outbox(OutboxRepository repository, TraceContextCodec traceContext, Clock clock, OutboxDispatcher dispatcher) {
    this.repository = repository;
    this.traceContext = traceContext;
    this.clock = clock;
    this.dispatcher = dispatcher;
  }

  public UUID append(String topic, String key, Message payload) {
    return append(topic, key, payload, clock.instant());
  }

  public UUID append(String topic, String key, Message payload, Instant occurredAt) {
    return insertRow(topic, key, payload.getDescriptorForType().getFullName(), payload.toByteArray(), occurredAt);
  }

  /**
   * Writes a tombstone for {@code key} to a compacted state topic (ADR-0065): it is published as a
   * null-value record, with no event type. Must run in the transaction that deletes the entity.
   */
  public UUID appendTombstone(String topic, String key) {
    return insertRow(topic, key, null, null, clock.instant());
  }

  private UUID insertRow(String topic, String key, @Nullable String eventType, byte @Nullable [] payload,
      Instant occurredAt) {
    if (!TransactionSynchronizationManager.isActualTransactionActive()) {
      throw new IllegalStateException("Outbox append must run inside the transaction that changes state");
    }
    UUID eventId = UUID.randomUUID();
    Map<String, String> trace = traceContext.captureCurrent();
    long id = repository.insert(eventId, topic, key, eventType, payload, occurredAt,
        trace.get(EventHeaders.TRACEPARENT), trace.get(EventHeaders.TRACESTATE));
    pendingIdsForCurrentTransaction().add(id);
    return eventId;
  }

  @SuppressWarnings("unchecked")
  private List<Long> pendingIdsForCurrentTransaction() {
    List<Long> pending = (List<Long>) TransactionSynchronizationManager.getResource(PENDING_KEY);
    if (pending == null) {
      List<Long> ids = new ArrayList<>();
      TransactionSynchronizationManager.bindResource(PENDING_KEY, ids);
      TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
        // Custom resources are thread-scoped, so release them while this transaction is suspended.
        @Override
        public void suspend() {
          TransactionSynchronizationManager.unbindResource(PENDING_KEY);
        }

        @Override
        public void resume() {
          TransactionSynchronizationManager.bindResource(PENDING_KEY, ids);
        }

        @Override
        public void afterCommit() {
          dispatcher.dispatch(List.copyOf(ids));
        }

        @Override
        public void afterCompletion(int status) {
          TransactionSynchronizationManager.unbindResourceIfPossible(PENDING_KEY);
        }
      });
      pending = ids;
    }
    return pending;
  }
}
