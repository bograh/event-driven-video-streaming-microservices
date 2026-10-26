package com.bograh.streaming.video.consumer;

import com.bograh.streaming.messaging.consumer.CircuitBreakerPartitionPauser;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

@Configuration(proxyBeanMethods = false)
class ConsumerConfiguration {

  /** The cleanup listener calls S3: pause it while storage is down instead of burning retries (ADR-0036). */
  @Bean
  SmartInitializingSingleton pauseUploadCleanupWhileStorageIsDown(CircuitBreaker storageCircuitBreaker,
      KafkaListenerEndpointRegistry registry) {
    return () -> CircuitBreakerPartitionPauser.bind(storageCircuitBreaker, registry, UploadCleanupListener.LISTENER_ID);
  }
}
