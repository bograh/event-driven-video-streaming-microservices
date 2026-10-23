package com.bograh.streaming.messaging.consumer;

import com.bograh.streaming.messaging.MessagingProperties;
import com.google.protobuf.InvalidProtocolBufferException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import java.time.Instant;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;

/** Builds the consumer error handler that implements ADR-0036, ADR-0055 and ADR-0056. */
public final class MessagingErrorHandlers {

  private MessagingErrorHandlers() {}

  public static DefaultErrorHandler create(KafkaTemplate<String, byte[]> template, MessagingProperties.Consumer config) {
    if (config.maxAttempts() < 1) {
      throw new IllegalArgumentException(
          "streaming.messaging.consumer.max-attempts must be >= 1 but was " + config.maxAttempts());
    }
    DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template, (record, ex) -> {
      String group = consumerGroup();
      return new TopicPartition(DeadLetterTopics.dlt(DeadLetterTopics.originalTopic(record.topic(), group), group), -1);
    }) {
      @Override
      protected ProducerRecord<Object, Object> createProducerRecord(ConsumerRecord<?, ?> record,
          TopicPartition topicPartition, Headers headers, byte[] key, byte[] value) {
        DeadLetterHeaders.keepLastOnly(headers);
        return super.createProducerRecord(record, topicPartition, headers, key, value);
      }
    };
    // ADR-0093: the project's text headers instead of Spring's kafka_dlt-* ones.
    recoverer.excludeHeader(DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd.values());
    recoverer.setHeadersFunction((record, ex) -> {
      Throwable error = DeadLetterHeaders.listenerError(ex);
      int attempts = isPermanent(error) ? 1 : config.maxAttempts();
      return DeadLetterHeaders.build(record, consumerGroup(), error, attempts, Instant.now());
    });

    ExponentialBackOff backOff = new ExponentialBackOff(config.initialInterval().toMillis(), config.multiplier());
    backOff.setMaxInterval(config.maxInterval().toMillis());
    backOff.setJitter(config.jitter().toMillis());
    backOff.setMaxAttempts(config.maxAttempts() - 1); // retries after the first delivery

    DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
    handler.addNotRetryableExceptions(PermanentEventException.class, InvalidProtocolBufferException.class);
    // Open breaker: partitions are paused (Task 11); keep retrying, never dead-letter.
    handler.setBackOffFunction((record, ex) ->
        causedBy(ex, CallNotPermittedException.class) ? new FixedBackOff(1000L, FixedBackOff.UNLIMITED_ATTEMPTS) : null);
    return handler;
  }

  private static String consumerGroup() {
    String group = KafkaUtils.getConsumerGroupId();
    if (group == null) {
      throw new IllegalStateException("No consumer group on the listener thread; cannot name the DLT");
    }
    return group;
  }

  /** Mirrors the not-retryable exceptions below: dead-lettered on the first attempt. */
  static boolean isPermanent(Throwable error) {
    return causedBy(error, PermanentEventException.class) || causedBy(error, InvalidProtocolBufferException.class);
  }

  static boolean causedBy(Throwable ex, Class<? extends Throwable> type) {
    for (Throwable t = ex; t != null; t = t.getCause()) {
      if (type.isInstance(t)) return true;
    }
    return false;
  }
}
