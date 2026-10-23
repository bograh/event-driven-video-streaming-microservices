package com.bograh.streaming.messaging.consumer;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.bograh.streaming.messaging.MessagingProperties;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

class MessagingErrorHandlersTest {

  @Test
  void maxAttemptsBelowOneFailsFast() {
    var config = new MessagingProperties.Consumer(Duration.ofMillis(500), 2.0, Duration.ofSeconds(10),
        Duration.ofMillis(100), 0);

    assertThatThrownBy(() -> MessagingErrorHandlers.create(mock(KafkaTemplate.class), config))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("max-attempts");
  }
}
