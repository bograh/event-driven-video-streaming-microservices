package com.bograh.streaming.messaging.consumer;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

class CircuitBreakerPartitionPauserTest {

  @Test
  void rejectsABreakerThatNeverLeavesOpenOnItsOwn() {
    CircuitBreaker breaker = CircuitBreaker.of("manual", CircuitBreakerConfig.from(MessagingCircuitBreakers.defaultConfig())
        .automaticTransitionFromOpenToHalfOpenEnabled(false).build());

    assertThatThrownBy(() -> CircuitBreakerPartitionPauser.bind(breaker, mock(KafkaListenerEndpointRegistry.class), "l"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("half-open");
  }

  @Test
  void pausesImmediatelyWhenTheBreakerIsAlreadyOpen() {
    CircuitBreaker breaker = CircuitBreaker.of("open", MessagingCircuitBreakers.defaultConfig());
    breaker.transitionToOpenState();
    var registry = mock(KafkaListenerEndpointRegistry.class);
    var container = mock(MessageListenerContainer.class);
    when(registry.getListenerContainer("l")).thenReturn(container);

    CircuitBreakerPartitionPauser.bind(breaker, registry, "l");

    verify(container).pause();
  }
}
