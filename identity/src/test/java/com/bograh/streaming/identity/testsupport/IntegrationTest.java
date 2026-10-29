package com.bograh.streaming.identity.testsupport;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Base class for Spring integration tests. Keep the configuration identical in every subclass (no
 * extra properties or mock beans) so that all tests share one cached application context. Requests go
 * through MockMvc with the {@code /auth} context path ({@link #AUTH}).
 */
@SpringBootTest(properties = {
    // The admin seed runs at startup (spec §4.3).
    "streaming.identity.admin.email=" + IntegrationTest.ADMIN_EMAIL,
    "streaming.identity.admin.password=" + IntegrationTest.ADMIN_PASSWORD,
    // No telemetry backend in tests.
    "management.tracing.export.otlp.enabled=false",
    "management.otlp.metrics.export.enabled=false"})
@AutoConfigureMockMvc
public abstract class IntegrationTest {

  public static final String AUTH = "/auth";
  public static final String ISSUER = "http://localhost:8081/auth";
  public static final String ADMIN_EMAIL = "admin@example.com";
  public static final String ADMIN_PASSWORD = "admin-password-for-tests";
  public static final String GATEWAY_SECRET = "dev-gateway-secret";
  public static final String GATEWAY_REDIRECT = "http://localhost:8081/login/oauth2/code/identity";

  @DynamicPropertySource
  static void containers(DynamicPropertyRegistry registry) {
    Containers.registerProperties(registry);
  }
}
