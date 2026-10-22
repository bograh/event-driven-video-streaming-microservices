package com.bograh.streaming.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import com.google.protobuf.StringValue;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

// The sweeper is effectively disabled, so anything published here came from the after-commit dispatch.
@SpringBootTest(classes = TestApplication.class, properties = "streaming.messaging.outbox.sweep-interval=1h")
class OutboxDispatchTest {

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @Autowired Outbox outbox;
  @Autowired TransactionTemplate tx;
  @Autowired DataSource dataSource;
  @Autowired PlatformTransactionManager txManager;

  @Test
  void requiresNewTransactionDispatchesItsOwnEventsWhenOuterRollsBack() {
    String topicA = "t.dispatch.outer." + UUID.randomUUID();
    String topicB = "t.dispatch.inner." + UUID.randomUUID();
    TransactionTemplate inner = new TransactionTemplate(txManager);
    inner.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);

    tx.executeWithoutResult(s -> {
      outbox.append(topicA, "k", StringValue.of("a"));
      inner.executeWithoutResult(s2 -> outbox.append(topicB, "k", StringValue.of("b")));
      s.setRollbackOnly();
    });

    assertThat(OutboxRelayTest.readAll(topicB, 1)).hasSize(1);
    assertThat(OutboxRelayTest.readAll(topicA, 1)).isEmpty();
  }

  @Test
  void committedEventsArePublishedWithoutTheSweeper() {
    String topic = "t.dispatch." + UUID.randomUUID();

    tx.executeWithoutResult(s -> {
      outbox.append(topic, "k1", StringValue.of("a"));
      outbox.append(topic, "k2", StringValue.of("b"));
    });

    assertThat(OutboxRelayTest.readAll(topic, 2)).hasSize(2);
    awaitAllSent(topic);
  }

  @Test
  void rolledBackEventsAreNeverPublished() {
    String topic = "t.dispatch." + UUID.randomUUID();

    tx.executeWithoutResult(s -> {
      outbox.append(topic, "k1", StringValue.of("a"));
      s.setRollbackOnly();
    });

    assertThat(OutboxRelayTest.readAll(topic, 1)).isEmpty();
  }

  private void awaitAllSent(String topic) {
    JdbcClient jdbc = JdbcClient.create(dataSource);
    long deadline = System.currentTimeMillis() + 10_000;
    while (System.currentTimeMillis() < deadline) {
      Integer unsent = jdbc.sql("select count(*) from outbox_events where topic = ? and sent_at is null")
          .param(topic).query(Integer.class).single();
      if (unsent == 0) return;
      try { Thread.sleep(100); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
    }
    throw new AssertionError("rows for " + topic + " were not marked sent");
  }
}
