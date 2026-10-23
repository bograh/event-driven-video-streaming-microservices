package com.bograh.streaming.messaging.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.outbox.OutboxRelayTest;
import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(classes = TestApplication.class, properties = {
    "streaming.messaging.consumer.initial-interval=50ms",
    "streaming.messaging.consumer.max-interval=200ms",
    "streaming.messaging.consumer.jitter=10ms"})
@Import(ErrorHandlingTest.Listeners.class)
class ErrorHandlingTest {

  static final String GROUP = "eh-group";
  static final String TOPIC = "t.errors.v1";
  /** Behaviour per record key: "permanent", "transient", "flaky2" (fails twice, then succeeds), "ok". */
  static final ConcurrentHashMap<String, AtomicInteger> ATTEMPTS = new ConcurrentHashMap<>();

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @TestConfiguration
  static class Listeners {
    @KafkaListener(id = "eh-listener", groupId = GROUP,
        topics = {TOPIC, TOPIC + "." + GROUP + ".redrive"})
    void onMessage(ConsumerRecord<String, byte[]> record) {
      String key = record.key();
      int attempt = ATTEMPTS.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
      if (key.startsWith("permanent")) throw new PermanentEventException("bad payload");
      if (key.startsWith("transient")) throw new IllegalStateException("db timeout");
      if (key.startsWith("flaky2") && attempt <= 2) throw new IllegalStateException("blip");
    }
  }

  @Autowired KafkaTemplate<String, byte[]> messagingKafkaTemplate;

  private void send(String topic, String key) {
    messagingKafkaTemplate.send(topic, key, new byte[] {1}).join();
  }

  private static String header(ConsumerRecord<?, ?> record, String name) {
    var h = record.headers().lastHeader(name);
    return h == null ? null : new String(h.value(), UTF_8);
  }

  private static ConsumerRecord<String, byte[]> onlyDltRecordFor(String key) {
    return OutboxRelayTest.readAll(TOPIC + "." + GROUP + ".dlt", 10).stream()
        .filter(r -> key.equals(r.key())).findFirst().orElseThrow();
  }

  private static void awaitAttempts(String key, int n) throws InterruptedException {
    long deadline = System.currentTimeMillis() + 20_000;
    while (System.currentTimeMillis() < deadline) {
      AtomicInteger a = ATTEMPTS.get(key);
      if (a != null && a.get() >= n) return;
      Thread.sleep(50);
    }
    throw new AssertionError(key + " did not reach " + n + " attempts: " + ATTEMPTS.get(key));
  }

  @Test
  void permanentFailureGoesStraightToGroupDlt() throws Exception {
    send(TOPIC, "permanent-1");
    awaitAttempts("permanent-1", 1);

    var dlt = onlyDltRecordFor("permanent-1");
    assertThat(header(dlt, DeadLetterHeaders.ORIGINAL_TOPIC)).isEqualTo(TOPIC);
    assertThat(header(dlt, DeadLetterHeaders.ORIGINAL_OFFSET)).matches("\\d+");
    assertThat(header(dlt, DeadLetterHeaders.CONSUMER_GROUP)).isEqualTo(GROUP);
    assertThat(header(dlt, DeadLetterHeaders.ERROR_CLASS)).isEqualTo(PermanentEventException.class.getName());
    assertThat(header(dlt, DeadLetterHeaders.ERROR_MESSAGE)).isEqualTo("bad payload");
    assertThat(header(dlt, DeadLetterHeaders.ATTEMPTS)).isEqualTo("1");
    assertThat(Instant.parse(header(dlt, DeadLetterHeaders.FAILED_AT))).isBefore(Instant.now().plusSeconds(1));
    assertThat(dlt.headers().lastHeader("kafka_dlt-original-topic")).isNull();
    Thread.sleep(500);
    assertThat(ATTEMPTS.get("permanent-1").get()).isEqualTo(1);
  }

  @Test
  void transientFailureIsRetriedFiveTimesThenDeadLettered() throws Exception {
    send(TOPIC, "transient-1");
    awaitAttempts("transient-1", 5);

    assertThat(onlyDltRecordFor("transient-1").key()).isEqualTo("transient-1");
    var dlt = onlyDltRecordFor("transient-1");
    assertThat(header(dlt, DeadLetterHeaders.ATTEMPTS)).isEqualTo("5");
    assertThat(header(dlt, DeadLetterHeaders.ERROR_CLASS)).isEqualTo("java.lang.IllegalStateException");
    Thread.sleep(500);
    assertThat(ATTEMPTS.get("transient-1").get()).isEqualTo(5);
  }

  @Test
  void recoveringRecordIsNotDeadLettered() throws Exception {
    send(TOPIC, "flaky2-1");
    awaitAttempts("flaky2-1", 3);
    Thread.sleep(1000);

    assertThat(OutboxRelayTest.readAll(TOPIC + "." + GROUP + ".dlt", 10))
        .noneMatch(r -> "flaky2-1".equals(r.key()));
  }

  @Test
  void failureFromRedriveTopicGoesToOriginalTopicsDlt() throws Exception {
    send(TOPIC + "." + GROUP + ".redrive", "permanent-redrive");
    awaitAttempts("permanent-redrive", 1);

    assertThat(header(onlyDltRecordFor("permanent-redrive"), DeadLetterHeaders.ORIGINAL_TOPIC))
        .isEqualTo(TOPIC + "." + GROUP + ".redrive");
    assertThat(OutboxRelayTest.readAll(TOPIC + "." + GROUP + ".redrive." + GROUP + ".dlt", 1)).isEmpty();
  }

  @Test
  void redrivenRecordKeepsOneCopyOfEachDltHeader() throws Exception {
    var headers = new RecordHeaders();
    headers.add(DeadLetterHeaders.ATTEMPTS, "9".getBytes(UTF_8));
    headers.add(DeadLetterHeaders.ERROR_MESSAGE, "old".getBytes(UTF_8));
    messagingKafkaTemplate.send(new ProducerRecord<>(TOPIC + "." + GROUP + ".redrive", null,
        "permanent-redrive-again", new byte[] {1}, headers)).join();
    awaitAttempts("permanent-redrive-again", 1);

    var dlt = onlyDltRecordFor("permanent-redrive-again");
    for (String name : DeadLetterHeaders.NAMES) {
      assertThat(dlt.headers().headers(name)).as(name).hasSize(1);
    }
    assertThat(header(dlt, DeadLetterHeaders.ATTEMPTS)).isEqualTo("1");
    assertThat(header(dlt, DeadLetterHeaders.ERROR_MESSAGE)).isEqualTo("bad payload");
  }
}
