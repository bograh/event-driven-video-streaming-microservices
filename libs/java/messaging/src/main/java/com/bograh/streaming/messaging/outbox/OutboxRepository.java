package com.bograh.streaming.messaging.outbox;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.simple.JdbcClient;

/** JDBC access to {@code outbox_events}. All methods join the caller's transaction. */
public class OutboxRepository {

  private final JdbcClient jdbc;

  public OutboxRepository(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  public long insert(UUID eventId, String topic, String key, @Nullable String eventType,
      byte @Nullable [] payload,
      Instant occurredAt, @Nullable String traceparent, @Nullable String tracestate) {
    return jdbc.sql("""
            insert into outbox_events
              (event_id, topic, message_key, event_type, payload, occurred_at, traceparent, tracestate)
            values (?, ?, ?, ?, ?, ?, ?, ?)
            returning id""")
        .params(eventId, topic, key, eventType, payload, Timestamp.from(occurredAt), traceparent, tracestate)
        .query(Long.class)
        .single();
  }

  private static final org.springframework.jdbc.core.RowMapper<OutboxRow> ROW = (rs, n) -> new OutboxRow(
      rs.getLong("id"), rs.getObject("event_id", java.util.UUID.class), rs.getString("topic"),
      rs.getString("message_key"), rs.getString("event_type"), rs.getBytes("payload"),
      rs.getTimestamp("occurred_at").toInstant(), rs.getString("traceparent"), rs.getString("tracestate"));

  /** Locks the given rows if unsent and not locked by someone else (ADR-0081). */
  public java.util.List<OutboxRow> lockUnsentByIds(java.util.Collection<Long> ids) {
    if (ids.isEmpty()) return java.util.List.of();
    return jdbc.sql("""
            select * from outbox_events
            where id in (:ids) and sent_at is null
            order by id
            for update skip locked""")
        .param("ids", ids)
        .query(ROW)
        .list();
  }

  public void markSent(java.util.Collection<Long> ids, Instant at) {
    if (ids.isEmpty()) return;
    jdbc.sql("update outbox_events set sent_at = :at where id in (:ids)")
        .param("at", Timestamp.from(at))
        .param("ids", ids)
        .update();
  }

  /** The oldest unsent rows created before the cutoff, skipping rows locked elsewhere (ADR-0081). */
  public java.util.List<OutboxRow> lockSweepBatch(Instant createdBefore, int limit) {
    return jdbc.sql("""
            select * from outbox_events
            where sent_at is null and created_at < :cutoff
            order by created_at, id -- id breaks ties: rows of one transaction share created_at
            limit :limit
            for update skip locked""")
        .param("cutoff", Timestamp.from(createdBefore))
        .param("limit", limit)
        .query(ROW)
        .list();
  }

  /** Deletes up to {@code limit} sent rows older than the cutoff; unsent rows are never purged (ADR-0084). */
  public int purgeSentBefore(Instant cutoff, int limit) {
    return jdbc.sql("""
            delete from outbox_events
            where id in (select id from outbox_events
                         where sent_at is not null and sent_at < :cutoff
                         limit :limit)""")
        .param("cutoff", Timestamp.from(cutoff))
        .param("limit", limit)
        .update();
  }
}
