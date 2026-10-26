package com.bograh.streaming.video.testsupport;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.bograh.streaming.messaging.headers.EventHeaders;
import com.google.protobuf.Message;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.kafka.core.KafkaTemplate;

/** Reads topics from the beginning and publishes events with the library's headers. */
public final class KafkaTestSupport {

  private static final Duration TIMEOUT = Duration.ofSeconds(20);

  private KafkaTestSupport() {}

  /** Waits until {@code count} records with {@code key} are on the topic; fails after 20 s. */
  public static List<ConsumerRecord<String, byte[]>> awaitRecords(String topic, String key, int count) {
    List<ConsumerRecord<String, byte[]>> found = read(topic, key, count, TIMEOUT);
    if (found.size() < count) {
      throw new AssertionError("Expected " + count + " record(s) with key " + key + " on " + topic + ", got " + found.size());
    }
    return found;
  }

  /** Every record with {@code key} on the topic now: reads every partition up to its end offset. */
  public static List<ConsumerRecord<String, byte[]>> recordsNow(String topic, String key) {
    Map<String, Object> config = Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Containers.kafka().getBootstrapServers(),
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    List<ConsumerRecord<String, byte[]>> found = new ArrayList<>();
    try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer())) {
      List<TopicPartition> partitions = consumer.partitionsFor(topic, TIMEOUT).stream()
          .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
      consumer.assign(partitions);
      consumer.seekToBeginning(partitions);
      Map<TopicPartition, Long> end = consumer.endOffsets(partitions, TIMEOUT);
      long deadline = System.nanoTime() + TIMEOUT.toNanos();
      while (partitions.stream().anyMatch(tp -> consumer.position(tp, TIMEOUT) < end.get(tp))) {
        if (System.nanoTime() > deadline) throw new AssertionError("Could not read " + topic + " to its end");
        for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(200))) {
          if (key.equals(r.key())) found.add(r);
        }
      }
    }
    return found;
  }

  public static UUID publish(KafkaTemplate<String, byte[]> template, String topic, String key, Message payload) {
    return publishRaw(template, topic, key, payload.toByteArray(), payload.getDescriptorForType().getFullName());
  }

  public static UUID publishRaw(KafkaTemplate<String, byte[]> template, String topic, String key, byte[] value,
      String eventType) {
    UUID eventId = UUID.randomUUID();
    var headers = new RecordHeaders();
    headers.add(EventHeaders.EVENT_ID, eventId.toString().getBytes(UTF_8));
    headers.add(EventHeaders.EVENT_TYPE, eventType.getBytes(UTF_8));
    headers.add(EventHeaders.OCCURRED_AT, Instant.now().toString().getBytes(UTF_8));
    headers.add(EventHeaders.PRODUCER, "test".getBytes(UTF_8));
    template.send(new ProducerRecord<>(topic, null, key, value, headers)).join();
    return eventId;
  }

  private static List<ConsumerRecord<String, byte[]>> read(String topic, String key, int count, Duration timeout) {
    Map<String, Object> config = Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Containers.kafka().getBootstrapServers(),
        ConsumerConfig.GROUP_ID_CONFIG, "test-reader-" + UUID.randomUUID(),
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    List<ConsumerRecord<String, byte[]>> found = new ArrayList<>();
    try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer())) {
      consumer.subscribe(List.of(topic));
      long deadline = System.nanoTime() + timeout.toNanos();
      while (found.size() < count && System.nanoTime() < deadline) {
        for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(200))) {
          if (key.equals(r.key())) found.add(r);
        }
      }
    }
    return found;
  }
}
