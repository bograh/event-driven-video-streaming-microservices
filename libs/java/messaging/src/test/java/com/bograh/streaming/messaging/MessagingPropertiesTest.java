package com.bograh.streaming.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

class MessagingPropertiesTest {

  @Configuration
  @EnableConfigurationProperties(MessagingProperties.class)
  static class PropsOnly {}

  private final ApplicationContextRunner runner = new ApplicationContextRunner().withUserConfiguration(PropsOnly.class);

  @Test
  void defaultsMatchAdr0086() {
    runner.run(ctx -> {
      MessagingProperties p = ctx.getBean(MessagingProperties.class);
      assertThat(p.outbox().sweepInterval()).isEqualTo(Duration.ofSeconds(5));
      assertThat(p.outbox().gracePeriod()).isEqualTo(Duration.ofSeconds(10));
      assertThat(p.outbox().batchSize()).isEqualTo(100);
      assertThat(p.outbox().publisherThreads()).isEqualTo(4);
      assertThat(p.outbox().publisherQueueCapacity()).isEqualTo(1000);
      assertThat(p.outbox().purgeInterval()).isEqualTo(Duration.ofHours(1));
      assertThat(p.outbox().retention()).isEqualTo(Duration.ofDays(3));
      assertThat(p.inbox().purgeInterval()).isEqualTo(Duration.ofDays(1));
      assertThat(p.inbox().retention()).isEqualTo(Duration.ofDays(35));
      assertThat(p.consumer().initialInterval()).isEqualTo(Duration.ofMillis(500));
      assertThat(p.consumer().multiplier()).isEqualTo(2.0);
      assertThat(p.consumer().maxInterval()).isEqualTo(Duration.ofSeconds(10));
      assertThat(p.consumer().jitter()).isEqualTo(Duration.ofMillis(100));
      assertThat(p.consumer().maxAttempts()).isEqualTo(5);
      assertThat(p.producer().deliveryTimeout()).isEqualTo(Duration.ofSeconds(30));
      assertThat(p.producer().requestTimeout()).isEqualTo(Duration.ofSeconds(10));
    });
  }

  @Test
  void valuesAreOverridable() {
    runner.withPropertyValues(
            "streaming.messaging.producer-name=video",
            "streaming.messaging.outbox.batch-size=10",
            "streaming.messaging.consumer.max-attempts=3")
        .run(ctx -> {
          MessagingProperties p = ctx.getBean(MessagingProperties.class);
          assertThat(p.producerName()).isEqualTo("video");
          assertThat(p.outbox().batchSize()).isEqualTo(10);
          assertThat(p.consumer().maxAttempts()).isEqualTo(3);
        });
  }
}
