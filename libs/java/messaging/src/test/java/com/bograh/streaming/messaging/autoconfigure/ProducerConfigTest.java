package com.bograh.streaming.messaging.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.MessagingProperties;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;

class ProducerConfigTest {

  private Map<String, Object> producerConfig(Map<String, String> props) {
    var binder = new Binder(new MapConfigurationPropertySource(props));
    KafkaProperties kafka = binder.bind("spring.kafka", KafkaProperties.class).get();
    MessagingProperties messaging = binder.bindOrCreate("streaming.messaging", MessagingProperties.class);
    return new MessagingAutoConfiguration().messagingProducerFactory(kafka, messaging).getConfigurationProperties();
  }

  @Test
  void bootSecuritySettingsReachTheProducer() {
    var config = producerConfig(Map.of(
        "spring.kafka.bootstrap-servers", "broker:9093",
        "spring.kafka.properties.security.protocol", "SSL",
        "spring.kafka.producer.client-id", "my-client"));

    assertThat(config).containsEntry("security.protocol", "SSL").containsEntry("client.id", "my-client");
    assertThat(config.get("bootstrap.servers").toString()).contains("broker:9093");
  }

  @Test
  void adr0083SettingsAlwaysWin() {
    var config = producerConfig(Map.of(
        "spring.kafka.bootstrap-servers", "broker:9093",
        "spring.kafka.producer.acks", "1",
        "spring.kafka.producer.compression-type", "none",
        "spring.kafka.producer.properties.max.block.ms", "60000",
        "spring.kafka.producer.properties.transactional.id", "tx"));

    assertThat(config).containsEntry("acks", "all").containsEntry("compression.type", "zstd")
        .containsEntry("enable.idempotence", true).containsEntry("max.block.ms", 5000).doesNotContainKey("transactional.id");
  }

  @Test
  void producerSpecificBootstrapServersWin() {
    var config = producerConfig(Map.of(
        "spring.kafka.bootstrap-servers", "global:9092",
        "spring.kafka.producer.bootstrap-servers", "producer:9092"));

    assertThat(config.get("bootstrap.servers").toString()).contains("producer:9092").doesNotContain("global");
  }
}
