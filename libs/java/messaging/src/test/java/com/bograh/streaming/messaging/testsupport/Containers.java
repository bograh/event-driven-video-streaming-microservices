package com.bograh.streaming.messaging.testsupport;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** One Postgres and one Kafka per test JVM, shared by all integration tests. */
public final class Containers {

  private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.6-alpine");
  private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");

  static {
    POSTGRES.start();
    KAFKA.start();
  }

  private Containers() {}

  public static PostgreSQLContainer postgres() { return POSTGRES; }

  public static KafkaContainer kafka() { return KAFKA; }

  public static void registerProperties(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    registry.add("spring.kafka.consumer.key-deserializer", () -> "org.apache.kafka.common.serialization.StringDeserializer");
    registry.add("spring.kafka.consumer.value-deserializer", () -> "org.apache.kafka.common.serialization.ByteArrayDeserializer");
    registry.add("spring.kafka.consumer.auto-offset-reset", () -> "earliest");
    registry.add("spring.application.name", () -> "messaging-test");
  }
}
