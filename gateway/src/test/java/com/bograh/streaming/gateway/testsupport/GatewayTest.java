package com.bograh.streaming.gateway.testsupport;

import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.testcontainers.containers.GenericContainer;

/**
 * Base class for gateway integration tests. Keep the configuration identical in every subclass (no extra
 * properties or mock beans) so that they share one cached application context. Tests that need other
 * settings, or that open a breaker, declare their own context and dirty it.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
    // No telemetry backend in tests. Spans are still created, so propagation is tested.
    "management.tracing.export.otlp.enabled=false",
    "management.otlp.metrics.export.enabled=false"})
@AutoConfigureWebTestClient
public abstract class GatewayTest {

  /** Stands in for Video. Shared by every subclass, like the context. */
  protected static final FakeServer VIDEO = FakeServer.start();
  /** Stands in for Identity: JWKS, token endpoint and pages. */
  protected static final FakeIdentity IDENTITY = FakeIdentity.start();
  /** The BFF session store (ADR-0020). */
  private static final GenericContainer<?> REDIS =
      new GenericContainer<>("redis:8.10.2-alpine").withExposedPorts(6379);

  static {
    REDIS.start();
  }

  @Autowired protected WebTestClient client;
  @LocalServerPort protected int port;

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry registry) {
    registry.add("streaming.gateway.video-uri", VIDEO::uri);
    registry.add("streaming.gateway.auth.identity-uri", IDENTITY::uri);
    registry.add("streaming.gateway.auth.issuer", () -> TestTokens.ISSUER);
    registry.add("spring.data.redis.host", REDIS::getHost);
    registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
    Storage.registerProperties(registry);
  }

  @BeforeEach
  void resetFakes() {
    VIDEO.reset();
    IDENTITY.reset();
  }

  /** {@code Authorization} value for a valid bearer token (ADR-0114). */
  protected static String bearer(String userId, String... roles) {
    return "Bearer " + TestTokens.bearer(userId, roles);
  }
}
