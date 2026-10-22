package com.bograh.streaming.messaging.inbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import java.time.Duration;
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

@SpringBootTest(classes = TestApplication.class)
class InboxTest {

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @Autowired Inbox inbox;
  @Autowired TransactionTemplate tx;
  @Autowired DataSource dataSource;
  JdbcClient jdbc;

  @BeforeEach
  void clean() {
    jdbc = JdbcClient.create(dataSource);
    jdbc.sql("delete from processed_events").update();
  }

  /** Boolean boxed explicitly: assertThat(tx.execute(lambda)) is ambiguous with Predicate overloads. */
  private boolean first(String group, UUID id) {
    Boolean result = tx.execute(s -> inbox.firstDelivery(group, id));
    return result;
  }

  @Test
  void secondDeliveryOfSameEventIsDetected() {
    UUID id = UUID.randomUUID();
    assertThat(first("notification", id)).isTrue();
    assertThat(first("notification", id)).isFalse();
  }

  @Test
  void groupsAreIndependent() {
    UUID id = UUID.randomUUID();
    assertThat(first("group-a", id)).isTrue();
    assertThat(first("group-b", id)).isTrue();
  }

  @Test
  void rolledBackEffectDoesNotRecordTheEvent() {
    UUID id = UUID.randomUUID();
    tx.executeWithoutResult(s -> {
      inbox.firstDelivery("notification", id);
      s.setRollbackOnly(); // the effect failed, so the event must be processed again
    });
    assertThat(first("notification", id)).isTrue();
  }

  @Test
  void requiresATransaction() {
    assertThatThrownBy(() -> inbox.firstDelivery("notification", UUID.randomUUID()))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void purgeRemovesOnlyOldEntries() {
    UUID old = UUID.randomUUID();
    UUID recent = UUID.randomUUID();
    tx.executeWithoutResult(s -> { inbox.firstDelivery("g", old); inbox.firstDelivery("g", recent); });
    jdbc.sql("update processed_events set processed_at = now() - interval '40 days' where event_id = ?")
        .param(old).update();

    assertThat(inbox.purgeBefore(Instant.now().minus(Duration.ofDays(35)), 1000)).isEqualTo(1);
    assertThat(jdbc.sql("select event_id from processed_events").query(UUID.class).list()).containsExactly(recent);
  }
}
