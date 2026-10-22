package com.bograh.streaming.messaging.autoconfigure;

import com.bograh.streaming.messaging.MessagingProperties;
import com.bograh.streaming.messaging.schema.MessagingSchemaMigrator;
import com.bograh.streaming.messaging.outbox.Outbox;
import com.bograh.streaming.messaging.outbox.OutboxRepository;
import com.bograh.streaming.messaging.tracing.TraceContextCodec;
import java.time.Clock;
import javax.sql.DataSource;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.DependsOn;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Wires the messaging plumbing into a Spring Boot service (ADR-0073). */
@AutoConfiguration(afterName = {
    "org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration",
    "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration",
    "org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration"})
@EnableConfigurationProperties(MessagingProperties.class)
public class MessagingAutoConfiguration {

  @Bean
  public MessagingSchemaMigrator messagingSchemaMigrator(DataSource dataSource) {
    return new MessagingSchemaMigrator(dataSource);
  }

  @Bean
  public TraceContextCodec traceContextCodec() {
    return new TraceContextCodec();
  }

  @Bean
  @DependsOn("messagingSchemaMigrator")
  public OutboxRepository outboxRepository(DataSource dataSource) {
    return new OutboxRepository(JdbcClient.create(dataSource));
  }

  @Bean
  public Outbox outbox(OutboxRepository outboxRepository, TraceContextCodec traceContextCodec) {
    return new Outbox(outboxRepository, traceContextCodec, Clock.systemUTC());
  }
}
