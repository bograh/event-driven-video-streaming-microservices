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

  public long insert(UUID eventId, String topic, String key, String eventType, byte[] payload,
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
}
