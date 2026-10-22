package com.bograh.streaming.messaging.autoconfigure;

import com.bograh.streaming.messaging.MessagingProperties;
import com.bograh.streaming.messaging.schema.MessagingSchemaMigrator;
import javax.sql.DataSource;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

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
}
