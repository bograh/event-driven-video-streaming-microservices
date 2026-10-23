package com.bograh.streaming.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

/** ADR-0088: an unreachable broker must cost one max.block.ms per batch, not per row. */
class OutboxPublisherBoundedBlockingTest {

  @Test
  void unreachableBrokerStopsTheBatchAtTheFirstFailure() {
    Map<String, Object> config = new HashMap<>();
    config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:1");
    config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
    config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000);
    var factory = new DefaultKafkaProducerFactory<String, byte[]>(config);
    var publisher = new OutboxPublisher(new KafkaTemplate<>(factory), "test", Duration.ofSeconds(35));

    List<OutboxRow> rows = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      rows.add(new OutboxRow(i, UUID.randomUUID(), "t.unreachable", "k" + i, "x.Type",
          new byte[] {1}, Instant.now(), null, null));
    }

    long start = System.nanoTime();
    List<Long> acknowledged = publisher.publish(rows);
    Duration took = Duration.ofNanos(System.nanoTime() - start);
    factory.destroy();

    assertThat(acknowledged).isEmpty();
    assertThat(took).isLessThan(Duration.ofSeconds(12));
  }
}
