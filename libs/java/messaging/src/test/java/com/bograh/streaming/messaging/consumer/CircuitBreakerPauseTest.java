package com.bograh.streaming.messaging.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.outbox.OutboxRelayTest;
import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(classes = TestApplication.class, properties = "streaming.messaging.outbox.sweep-interval=1h")
@Import(CircuitBreakerPauseTest.Setup.class)
class CircuitBreakerPauseTest {

  static final String TOPIC = "t.breaker.v1";
  static final String GROUP = "cb-group";
  static final String OPEN_TOPIC = "t.breaker-open.v1";
  static final String OPEN_GROUP = "cb-open-group";
  static final AtomicInteger HANDLED = new AtomicInteger();
  static final AtomicInteger OPEN_ATTEMPTS = new AtomicInteger();

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @TestConfiguration
  static class Setup {
    // Spring Kafka does not resolve a CircuitBreaker as a listener method argument (it is
    // treated as the payload and fails conversion), so the breakers are injected here.
    @Autowired CircuitBreaker downstream;
    @Autowired CircuitBreaker alwaysOpen;

    @Bean
    static CircuitBreaker downstream() {
      return CircuitBreaker.of("downstream", CircuitBreakerConfig.from(MessagingCircuitBreakers.defaultConfig())
          .waitDurationInOpenState(Duration.ofSeconds(2))
          .build());
    }

    @Bean
    static CircuitBreaker alwaysOpen() {
      CircuitBreaker cb = CircuitBreaker.ofDefaults("always-open");
      cb.transitionToForcedOpenState();
      return cb;
    }

    @KafkaListener(id = "cb-listener", groupId = GROUP, topics = TOPIC)
    void onMessage(ConsumerRecord<String, byte[]> record) {
      downstream.executeRunnable(HANDLED::incrementAndGet);
    }

    // Not bound to a pauser: the record is delivered while the breaker is OPEN.
    @KafkaListener(id = "cb-open-listener", groupId = OPEN_GROUP, topics = OPEN_TOPIC)
    void onOpen(ConsumerRecord<String, byte[]> record) {
      OPEN_ATTEMPTS.incrementAndGet();
      alwaysOpen.executeRunnable(() -> {});
    }
  }

  @Autowired CircuitBreaker downstream;
  @Autowired KafkaListenerEndpointRegistry registry;
  @Autowired KafkaTemplate<String, byte[]> messagingKafkaTemplate;

  @Test
  void openBreakerPausesConsumptionWithoutDeadLetteringThenResumes() throws Exception {
    CircuitBreakerPartitionPauser.bind(downstream, registry, "cb-listener");
    var container = registry.getListenerContainer("cb-listener");

    downstream.transitionToOpenState();
    awaitTrue(container::isPauseRequested);

    messagingKafkaTemplate.send(TOPIC, "k-1", new byte[] {1}).join();
    Thread.sleep(1500);
    assertThat(HANDLED.get()).isZero();

    downstream.transitionToHalfOpenState();
    awaitTrue(() -> HANDLED.get() == 1);
    assertThat(container.isPauseRequested()).isFalse();
    assertThat(OutboxRelayTest.readAll(TOPIC + "." + GROUP + ".dlt", 1)).isEmpty();
  }

  @Test
  void deliveryWhileOpenKeepsRetryingAndNeverDeadLetters() throws Exception {
    messagingKafkaTemplate.send(OPEN_TOPIC, "k-1", new byte[] {1}).join();
    awaitTrue(() -> OPEN_ATTEMPTS.get() >= 3);
    assertThat(OutboxRelayTest.readAll(OPEN_TOPIC + "." + OPEN_GROUP + ".dlt", 1)).isEmpty();
  }

  @Test
  void defaultsMatchAdr0086() {
    CircuitBreakerConfig c = MessagingCircuitBreakers.defaultConfig();
    assertThat(c.getFailureRateThreshold()).isEqualTo(50f);
    assertThat(c.getSlidingWindowSize()).isEqualTo(20);
    assertThat(c.getMinimumNumberOfCalls()).isEqualTo(10);
    assertThat(c.getSlowCallDurationThreshold()).isEqualTo(Duration.ofSeconds(5));
    assertThat(c.getPermittedNumberOfCallsInHalfOpenState()).isEqualTo(3);
  }

  private static void awaitTrue(java.util.function.BooleanSupplier condition) throws InterruptedException {
    long deadline = System.currentTimeMillis() + 15_000;
    while (!condition.getAsBoolean()) {
      if (System.currentTimeMillis() > deadline) throw new AssertionError("condition not met");
      Thread.sleep(50);
    }
  }
}
