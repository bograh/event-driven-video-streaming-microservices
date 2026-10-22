package com.bograh.streaming.messaging.consumer;

import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import java.time.Duration;

/** Default circuit-breaker settings for consumer dependencies (ADR-0086). */
public final class MessagingCircuitBreakers {

  private MessagingCircuitBreakers() {}

  public static CircuitBreakerConfig defaultConfig() {
    return CircuitBreakerConfig.custom()
        .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
        .slidingWindowSize(20)
        .minimumNumberOfCalls(10)
        .failureRateThreshold(50f)
        .slowCallDurationThreshold(Duration.ofSeconds(5))
        .slowCallRateThreshold(50f)
        .waitDurationInOpenState(Duration.ofSeconds(30))
        .permittedNumberOfCallsInHalfOpenState(3)
        .automaticTransitionFromOpenToHalfOpenEnabled(true)
        .build();
  }
}
