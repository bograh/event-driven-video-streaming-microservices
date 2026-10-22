package com.bograh.streaming.messaging.inbox;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Deduplicates database side effects per consumer group (ADR-0035, ADR-0085). */
public class Inbox {

  private final JdbcClient jdbc;

  public Inbox(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  /**
   * Records the event in the caller's transaction. Returns {@code true} the first time, so the
   * effect should run; {@code false} for a duplicate delivery.
   */
  public boolean firstDelivery(String consumerGroup, UUID eventId) {
    if (!TransactionSynchronizationManager.isActualTransactionActive()) {
      throw new IllegalStateException("Inbox.firstDelivery must run in the same transaction as the effect");
    }
    return jdbc.sql("""
            insert into processed_events (consumer_group, event_id) values (?, ?)
            on conflict do nothing""")
        .params(consumerGroup, eventId)
        .update() == 1;
  }

  public int purgeBefore(Instant cutoff, int limit) {
    return jdbc.sql("""
            delete from processed_events
            where (consumer_group, event_id) in (
              select consumer_group, event_id from processed_events
              where processed_at < :cutoff limit :limit)""")
        .param("cutoff", Timestamp.from(cutoff))
        .param("limit", limit)
        .update();
  }
}
