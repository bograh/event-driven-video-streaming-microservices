package com.bograh.streaming.messaging.autoconfigure;

import com.bograh.streaming.messaging.MessagingProperties;
import com.bograh.streaming.messaging.schema.MessagingSchemaMigrator;
import com.bograh.streaming.messaging.inbox.Inbox;
import com.bograh.streaming.messaging.inbox.InboxPurger;
import com.bograh.streaming.messaging.outbox.Outbox;
import com.bograh.streaming.messaging.outbox.OutboxDispatcher;
import com.bograh.streaming.messaging.outbox.OutboxPurger;
import com.bograh.streaming.messaging.outbox.OutboxRepository;
import com.bograh.streaming.messaging.outbox.OutboxSweeper;
import com.bograh.streaming.messaging.tracing.TraceContextCodec;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import java.time.Clock;
import org.springframework.beans.factory.ObjectProvider;
import com.bograh.streaming.messaging.outbox.OutboxPublisher;
import com.bograh.streaming.messaging.outbox.OutboxRelay;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import com.bograh.streaming.messaging.consumer.MessagingErrorHandlers;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.core.env.Environment;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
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

  private static final String SERVICE_FLYWAY_BEAN = "flywayInitializer";
  private static final String MIGRATOR_BEAN = "messagingSchemaMigrator";

  /** Orders the library's migration after the service's Flyway when Boot's Flyway is present (ADR-0088). */
  @Bean
  static BeanFactoryPostProcessor messagingMigrationOrder() {
    return beanFactory -> {
      if (beanFactory.containsBeanDefinition(SERVICE_FLYWAY_BEAN)
          && beanFactory.containsBeanDefinition(MIGRATOR_BEAN)) {
        BeanDefinition migrator = beanFactory.getBeanDefinition(MIGRATOR_BEAN);
        String[] existing = migrator.getDependsOn() == null ? new String[0] : migrator.getDependsOn();
        String[] updated = java.util.Arrays.copyOf(existing, existing.length + 1);
        updated[existing.length] = SERVICE_FLYWAY_BEAN;
        migrator.setDependsOn(updated);
      }
    };
  }

  @Bean
  public MessagingSchemaMigrator messagingSchemaMigrator(DataSource dataSource) {
    return new MessagingSchemaMigrator(dataSource);
  }

  /**
   * Prefers the application's OpenTelemetry bean: Spring Boot's OpenTelemetry starter does not register
   * it as GlobalOpenTelemetry, so reading the global would capture no trace context (ADR-0068).
   */
  @Bean
  public TraceContextCodec traceContextCodec(ObjectProvider<OpenTelemetry> openTelemetry) {
    return TraceContextCodec.from(() ->
        openTelemetry.getIfAvailable(GlobalOpenTelemetry::get).getPropagators().getTextMapPropagator());
  }

  @Bean
  @DependsOn("messagingSchemaMigrator")
  public OutboxRepository outboxRepository(DataSource dataSource) {
    return new OutboxRepository(JdbcClient.create(dataSource));
  }

  @Bean
  public OutboxDispatcher outboxDispatcher(OutboxRelay outboxRelay, MessagingProperties props) {
    return new OutboxDispatcher(outboxRelay, props.outbox().publisherThreads(), props.outbox().publisherQueueCapacity());
  }

  @Bean
  public Outbox outbox(OutboxRepository outboxRepository, TraceContextCodec traceContextCodec,
      OutboxDispatcher outboxDispatcher) {
    return new Outbox(outboxRepository, traceContextCodec, Clock.systemUTC(), outboxDispatcher);
  }

  @Bean
  public ProducerFactory<String, byte[]> messagingProducerFactory(KafkaProperties kafka, MessagingProperties props) {
    // Start from Boot's spring.kafka producer settings (security, SSL, client id, extra
    // properties); the ADR-0083 settings below are applied last so they always win (ADR-0088).
    Map<String, Object> config = new HashMap<>(kafka.buildProducerProperties());
    // Bootstrap servers come from Boot's map, which already prefers spring.kafka.producer.bootstrap-servers.
    config.remove(ProducerConfig.TRANSACTIONAL_ID_CONFIG); // ADR-0083: idempotent, not transactional
    config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
    // ADR-0083
    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    config.put(ProducerConfig.ACKS_CONFIG, "all");
    config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
    config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, (int) props.producer().deliveryTimeout().toMillis());
    config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) props.producer().requestTimeout().toMillis());
    config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd");
    config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000); // ADR-0088: bound blocking when Kafka is down
    return new DefaultKafkaProducerFactory<>(config);
  }

  @Bean
  public KafkaTemplate<String, byte[]> messagingKafkaTemplate(ProducerFactory<String, byte[]> messagingProducerFactory) {
    KafkaTemplate<String, byte[]> template = new KafkaTemplate<>(messagingProducerFactory);
    template.setObservationEnabled(false); // keep the traceparent stored with the outbox row
    return template;
  }

  @Bean
  public OutboxPublisher outboxPublisher(KafkaTemplate<String, byte[]> messagingKafkaTemplate,
      MessagingProperties props, Environment env) {
    String producer = props.producerName() != null
        ? props.producerName()
        : env.getRequiredProperty("spring.application.name");
    Duration ackTimeout = props.producer().deliveryTimeout().plusSeconds(5);
    return new OutboxPublisher(messagingKafkaTemplate, producer, ackTimeout);
  }

  @Bean
  public OutboxRelay outboxRelay(OutboxRepository outboxRepository, OutboxPublisher outboxPublisher,
      PlatformTransactionManager transactionManager) {
    return new OutboxRelay(outboxRepository, outboxPublisher, new TransactionTemplate(transactionManager), Clock.systemUTC());
  }

  @Bean
  public OutboxSweeper outboxSweeper(OutboxRelay outboxRelay, MessagingProperties props) {
    return new OutboxSweeper(outboxRelay, props.outbox());
  }

  @Bean
  public OutboxPurger outboxPurger(OutboxRepository outboxRepository, MessagingProperties props) {
    return new OutboxPurger(outboxRepository, props.outbox(), Clock.systemUTC());
  }

  @Bean
  @DependsOn("messagingSchemaMigrator")
  public Inbox inbox(DataSource dataSource) {
    return new Inbox(JdbcClient.create(dataSource));
  }

  @Bean
  public InboxPurger inboxPurger(Inbox inbox, MessagingProperties props) {
    return new InboxPurger(inbox, props.inbox(), Clock.systemUTC());
  }

  @Bean
  @ConditionalOnMissingBean(CommonErrorHandler.class)
  public CommonErrorHandler messagingErrorHandler(KafkaTemplate<String, byte[]> messagingKafkaTemplate,
      MessagingProperties props) {
    return MessagingErrorHandlers.create(messagingKafkaTemplate, props.consumer());
  }
}
