package com.bograh.streaming.gateway.resilience;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.FakeServer;
import java.time.Duration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

/** Opens breakers, so each test gets a fresh context. A short time limit keeps the timeout test quick. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
    "streaming.gateway.resilience.timeout=300ms",
    "management.tracing.export.otlp.enabled=false",
    "management.otlp.metrics.export.enabled=false"})
@AutoConfigureWebTestClient
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class RouteResilienceTest {

  static final FakeServer VIDEO = FakeServer.start();

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry registry) {
    registry.add("streaming.gateway.video-uri", VIDEO::uri);
  }

  @Autowired WebTestClient client;

  @BeforeEach
  void reset() {
    VIDEO.reset();
  }

  @Test
  void aSlowAnswerTimesOutWith503() {
    // Warm up the fresh context's connections first, so only the time limit is measured.
    client.get().uri("/videos").exchange().expectStatus().isOk()
        .expectBody().returnResult();
    VIDEO.delay(Duration.ofSeconds(2));
    long start = System.nanoTime();

    client.get().uri("/videos").exchange()
        .expectStatus().isEqualTo(503)
        .expectHeader().valueEquals("Retry-After", "30")
        .expectBody().returnResult();

    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofMillis(900)); // below the 1 s library default
  }

  @Test
  void theBreakerOpensAfterRepeatedServerErrors() {
    VIDEO.respond(500, "{}");
    for (int i = 0; i < 10; i++) {
      client.get().uri("/videos").exchange().expectStatus().isEqualTo(503)
        .expectBody().returnResult();
    }
    assertThat(VIDEO.requests()).hasSize(10);

    VIDEO.reset();
    client.get().uri("/videos").exchange().expectStatus().isEqualTo(503)
        .expectBody().returnResult();

    assertThat(VIDEO.requests()).as("an open breaker does not call Video").isEmpty();
  }

  @Test
  void clientErrorsDoNotOpenTheBreaker() {
    VIDEO.respond(404, "{}");
    for (int i = 0; i < 12; i++) {
      client.get().uri("/videos/x").exchange().expectStatus().isNotFound()
        .expectBody().returnResult();
    }

    VIDEO.respond(200, "[]");
    client.get().uri("/videos").exchange().expectStatus().isOk()
        .expectBody().returnResult();
  }
}
