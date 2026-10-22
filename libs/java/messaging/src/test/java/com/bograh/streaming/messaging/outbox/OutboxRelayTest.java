package com.bograh.streaming.messaging.outbox;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.headers.EventHeaders;
import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import com.google.protobuf.StringValue;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(classes = TestApplication.class, properties = "streaming.messaging.outbox.sweep-interval=1h")
public class OutboxRelayTest {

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

  /** Reads records from a topic with a fresh group; reused by tests in other packages. */
  public static List<ConsumerRecord<String, byte[]>> readAll(String topic, int expected) {
    Properties p = new Properties();
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Containers.kafka().getBootstrapServers());
    p.put(ConsumerConfig.GROUP_ID_CONFIG, "reader-" + UUID.randomUUID());
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    try (var c = new KafkaConsumer<>(p, new StringDeserializer(), new ByteArrayDeserializer())) {
      c.subscribe(List.of(topic));
      var out = new java.util.ArrayList<ConsumerRecord<String, byte[]>>();
      long deadline = System.currentTimeMillis() + 15_000;
      while (out.size() < expected && System.currentTimeMillis() < deadline) {
        c.poll(Duration.ofMillis(500)).forEach(out::add);
      }
      // Linger briefly to catch unexpected extra records.
      c.poll(Duration.ofMillis(1000)).forEach(out::add);
      return out;
    }
  }

  private long insertRow(String topic, String key, UUID eventId) {
    return repository.insert(eventId, topic, key, "google.protobuf.StringValue",
        StringValue.of("v").toByteArray(), Instant.parse("2026-10-22T10:00:00Z"),
        "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", null);
  }

  @Test
  void relayPublishesWithKeyHeadersAndMarksSent() {
    String topic = "t.relay." + UUID.randomUUID();
    UUID eventId = UUID.randomUUID();
    long id = insertRow(topic, "entity-1", eventId);

    assertThat(relay.relay(List.of(id))).isEqualTo(1);

    var records = readAll(topic, 1);
    assertThat(records).hasSize(1);
    var r = records.getFirst();
    assertThat(r.key()).isEqualTo("entity-1");
    Map<String, String> h = new java.util.HashMap<>();
    r.headers().forEach(x -> h.put(x.key(), new String(x.value(), UTF_8)));
    assertThat(h).containsEntry(EventHeaders.EVENT_ID, eventId.toString())
        .containsEntry(EventHeaders.EVENT_TYPE, "google.protobuf.StringValue")
        .containsEntry(EventHeaders.OCCURRED_AT, "2026-10-22T10:00:00Z")
        .containsEntry(EventHeaders.PRODUCER, "messaging-test")
        .containsEntry(EventHeaders.TRACEPARENT, "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
    assertThat(jdbc.sql("select sent_at is not null from outbox_events where id = ?").param(id)
        .query(Boolean.class).single()).isTrue();
  }

  @Test
  void alreadySentRowsAreNotRepublished() {
    String topic = "t.relay." + UUID.randomUUID();
    long id = insertRow(topic, "entity-1", UUID.randomUUID());

    relay.relay(List.of(id));
    assertThat(relay.relay(List.of(id))).isZero();

    assertThat(readAll(topic, 1)).hasSize(1);
  }

  @Test
  void failedPublishLeavesRowUnsent() {
    long id = insertRow("invalid topic name!", "entity-1", UUID.randomUUID());

    assertThat(relay.relay(List.of(id))).isZero();

    assertThat(jdbc.sql("select sent_at is null from outbox_events where id = ?").param(id)
        .query(Boolean.class).single()).isTrue();
  }
}
