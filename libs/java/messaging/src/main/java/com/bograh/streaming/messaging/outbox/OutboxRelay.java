package com.bograh.streaming.messaging.outbox;

import java.time.Clock;
import java.util.Collection;
import java.util.List;
import org.springframework.transaction.support.TransactionTemplate;

/** Locks unsent rows, publishes them and marks the acknowledged ones sent, in one short transaction. */
public class OutboxRelay {

  private final OutboxRepository repository;
  private final OutboxPublisher publisher;
  private final TransactionTemplate tx;
  private final Clock clock;

  public OutboxRelay(OutboxRepository repository, OutboxPublisher publisher, TransactionTemplate tx, Clock clock) {
    this.repository = repository;
    this.publisher = publisher;
    this.tx = tx;
    this.clock = clock;
  }

  /** Publishes the given rows unless already sent or locked by another relay; returns how many were sent. */
  public int relay(Collection<Long> ids) {
    Integer sent = tx.execute(status -> publishAndMark(repository.lockUnsentByIds(ids)));
    return sent == null ? 0 : sent;
  }

  int publishAndMark(List<OutboxRow> rows) {
    if (rows.isEmpty()) return 0;
    List<Long> acknowledged = publisher.publish(rows);
    repository.markSent(acknowledged, clock.instant());
    return acknowledged.size();
  }

  /** One sweep: publish up to {@code batchSize} unsent rows older than the grace period. */
  public int sweep(java.time.Duration gracePeriod, int batchSize) {
    Integer sent = tx.execute(status ->
        publishAndMark(repository.lockSweepBatch(clock.instant().minus(gracePeriod), batchSize)));
    return sent == null ? 0 : sent;
  }
}
