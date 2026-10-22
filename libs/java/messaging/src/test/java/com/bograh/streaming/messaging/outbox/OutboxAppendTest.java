package com.bograh.streaming.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import com.google.protobuf.StringValue;
import java.time.Instant;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(classes = TestApplication.class, properties = "streaming.messaging.outbox.sweep-interval=1h")
class OutboxAppendTest {

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @Autowired Outbox outbox;
  @Autowired TransactionTemplate tx;
  @Autowired DataSource dataSource;
  JdbcClient jdbc;

  @BeforeEach
  void clean() {
    jdbc = JdbcClient.create(dataSource);
    jdbc.sql("delete from outbox_events").update();
  }

  @Test
  void appendWritesARowWithMetadata() {
    Instant at = Instant.parse("2026-10-22T10:00:00Z");
    UUID id = tx.execute(s -> outbox.append("t.append.v1", "key-1", StringValue.of("hello"), at));

    var row = jdbc.sql("select topic, message_key, event_type, occurred_at, sent_at from outbox_events where event_id = ?")
        .param(id).query((rs, n) -> new Object[] {
            rs.getString(1), rs.getString(2), rs.getString(3), rs.getTimestamp(4).toInstant(), rs.getTimestamp(5)})
        .single();
    assertThat(row[0]).isEqualTo("t.append.v1");
    assertThat(row[1]).isEqualTo("key-1");
    assertThat(row[2]).isEqualTo("google.protobuf.StringValue");
    assertThat(row[3]).isEqualTo(at);
    assertThat(row[4]).isNull();
  }

  @Test
  void rollbackLeavesNoRow() {
    tx.executeWithoutResult(s -> {
      outbox.append("t.append.v1", "key-1", StringValue.of("x"));
      s.setRollbackOnly();
    });
    assertThat(jdbc.sql("select count(*) from outbox_events").query(Integer.class).single()).isZero();
  }

  @Test
  void appendOutsideATransactionIsRejected() {
    assertThatThrownBy(() -> outbox.append("t.append.v1", "key-1", StringValue.of("x")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("transaction");
  }
}
