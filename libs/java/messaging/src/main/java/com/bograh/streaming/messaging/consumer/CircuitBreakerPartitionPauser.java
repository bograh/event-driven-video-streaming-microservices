package com.bograh.streaming.messaging.consumer;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

/** Pauses listener containers while a dependency's breaker is open (ADR-0036). */
public final class CircuitBreakerPartitionPauser {

  private CircuitBreakerPartitionPauser() {}

  public static void bind(CircuitBreaker breaker, KafkaListenerEndpointRegistry registry, String... listenerIds) {
    breaker.getEventPublisher().onStateTransition(event -> {
      CircuitBreaker.State to = event.getStateTransition().getToState();
      boolean pause = to == CircuitBreaker.State.OPEN || to == CircuitBreaker.State.FORCED_OPEN;
      boolean resume = to == CircuitBreaker.State.HALF_OPEN || to == CircuitBreaker.State.CLOSED;
      for (String id : listenerIds) {
        MessageListenerContainer container = registry.getListenerContainer(id);
        if (container == null) continue;
        if (pause) container.pause();
        else if (resume) container.resume();
      }
    });
  }
}
