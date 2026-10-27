package com.bograh.streaming.gateway.media;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.FakeServer;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.http.MediaType;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

/** Storage that answers 500 to everything. Opens the media breaker, so the context is discarded. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
    "management.tracing.export.otlp.enabled=false",
    "management.otlp.metrics.export.enabled=false"})
@AutoConfigureWebTestClient
@DirtiesContext
class MediaOutageTest {

  static final FakeServer STORAGE = FakeServer.start();

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry registry) {
    registry.add("streaming.gateway.media.endpoint", STORAGE::uri);
  }

  @Autowired WebTestClient client;

  @Test
  void storageFailuresAre503AndOpenTheBreaker() {
    STORAGE.respond(500, "<Error><Code>InternalError</Code></Error>");
    String path = "/media/" + UUID.randomUUID() + "/hls/master.m3u8";

    client.get().uri(path).exchange().expectStatus().isEqualTo(503)
        .expectBody().returnResult();
    assertThat(STORAGE.requests()).as("one storage call per request: no SDK retries").hasSize(1);

    for (int i = 1; i < 10; i++) {
      client.get().uri(path).exchange()
          .expectStatus().isEqualTo(503)
          .expectHeader().valueEquals("Retry-After", "30")
          .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
          .expectBody().returnResult();
    }
    assertThat(STORAGE.requests()).hasSize(10);

    STORAGE.reset();
    client.get().uri(path).exchange().expectStatus().isEqualTo(503)
        .expectBody().returnResult();

    assertThat(STORAGE.requests()).as("an open breaker does not call storage").isEmpty();
  }
}
