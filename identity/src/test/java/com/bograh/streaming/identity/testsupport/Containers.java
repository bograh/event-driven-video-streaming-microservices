package com.bograh.streaming.identity.testsupport;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** One Postgres and Kafka per test JVM, shared by all integration tests. */
public final class Containers {

  private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.6-alpine")
      .withDatabaseName("identity").withUsername("identity").withPassword("identity");
  private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");

  static {
    Startables.deepStart(POSTGRES, KAFKA).join();
  }

  private Containers() {}

  public static KafkaContainer kafka() { return KAFKA; }

  public static void registerProperties(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
  }
}
