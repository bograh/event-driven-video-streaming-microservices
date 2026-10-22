package com.bograh.streaming.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import com.google.protobuf.StringValue;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(classes = TestApplication.class, properties = "streaming.messaging.outbox.sweep-interval=1h")
class OutboxSweepTest {

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @Autowired OutboxRepository repository;
  @Autowired OutboxRelay relay;
  @Autowired DataSource dataSource;
  JdbcClient jdbc;

  @BeforeEach
  void clean() {
    jdbc = JdbcClient.create(dataSource);
    jdbc.sql("delete from outbox_events").update();
  }

  /** Simulates a crash between commit and publish: a committed row that nobody dispatched. */
  private long strandedRow(String topic, Duration age) {
    long id = repository.insert(UUID.randomUUID(), topic, "k", "google.protobuf.StringValue",
        StringValue.of("v").toByteArray(), Instant.now(), null, null);
    jdbc.sql("update outbox_events set created_at = now() - make_interval(secs => ?) where id = ?")
        .params(age.toSeconds(), id).update();
    return id;
  }

  @Test
  void sweepPublishesStrandedRowsOlderThanGracePeriod() {
    String topic = "t.sweep." + UUID.randomUUID();
    strandedRow(topic, Duration.ofSeconds(60));
    strandedRow(topic, Duration.ofSeconds(1)); // younger than grace: left for the immediate publisher

    assertThat(relay.sweep(Duration.ofSeconds(10), 100)).isEqualTo(1);
    assertThat(OutboxRelayTest.readAll(topic, 1)).hasSize(1);
  }

  @Test
  void concurrentSweepsNeverPublishARowTwice() {
    String topic = "t.sweep." + UUID.randomUUID();
    for (int i = 0; i < 50; i++) strandedRow(topic, Duration.ofSeconds(60));

    var a = CompletableFuture.supplyAsync(() -> relay.sweep(Duration.ofSeconds(10), 10));
    var b = CompletableFuture.supplyAsync(() -> relay.sweep(Duration.ofSeconds(10), 10));
    int sent = a.join() + b.join();
    while (sent < 50) sent += relay.sweep(Duration.ofSeconds(10), 10);

    assertThat(sent).isEqualTo(50);
    assertThat(OutboxRelayTest.readAll(topic, 50)).hasSize(50);
  }

  @Test
  void purgeRemovesOnlyOldSentRows() {
    String topic = "t.purge." + UUID.randomUUID();
    long oldSent = strandedRow(topic, Duration.ofDays(5));
    long recentSent = strandedRow(topic, Duration.ofDays(5));
    long unsent = strandedRow(topic, Duration.ofDays(5));
    jdbc.sql("update outbox_events set sent_at = now() - interval '4 days' where id = ?").param(oldSent).update();
    jdbc.sql("update outbox_events set sent_at = now() - interval '1 day' where id = ?").param(recentSent).update();

    int purged = repository.purgeSentBefore(Instant.now().minus(Duration.ofDays(3)), 1000);

    assertThat(purged).isEqualTo(1);
    assertThat(jdbc.sql("select id from outbox_events order by id").query(Long.class).list())
        .containsExactly(recentSent, unsent);
  }
}
