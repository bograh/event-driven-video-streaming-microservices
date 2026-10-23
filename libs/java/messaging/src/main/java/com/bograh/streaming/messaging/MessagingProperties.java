package com.bograh.streaming.messaging;

import java.time.Duration;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Messaging plumbing settings; defaults from ADR-0086. Prefix {@code streaming.messaging}. */
@ConfigurationProperties("streaming.messaging")
public record MessagingProperties(
    /** Value of the {@code producer} header; defaults to {@code spring.application.name}. */
    @Nullable String producerName,
    @DefaultValue Outbox outbox,
    @DefaultValue Inbox inbox,
    @DefaultValue Consumer consumer,
    @DefaultValue Producer producer) {

  public record Outbox(
      @DefaultValue("5s") Duration sweepInterval,
      @DefaultValue("10s") Duration gracePeriod,
      @DefaultValue("100") int batchSize,
      @DefaultValue("4") int publisherThreads,
      @DefaultValue("1000") int publisherQueueCapacity,
      @DefaultValue("1h") Duration purgeInterval,
      @DefaultValue("3d") Duration retention) {}

  public record Inbox(
      @DefaultValue("1d") Duration purgeInterval,
      @DefaultValue("35d") Duration retention) {}

  public record Consumer(
      @DefaultValue("500ms") Duration initialInterval,
      @DefaultValue("2.0") double multiplier,
      @DefaultValue("10s") Duration maxInterval,
      @DefaultValue("100ms") Duration jitter,
      @DefaultValue("5") int maxAttempts) {}

  public record Producer(
      @DefaultValue("30s") Duration deliveryTimeout,
      @DefaultValue("10s") Duration requestTimeout) {}
}
