package com.bograh.streaming.video.testsupport;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Base class for Spring integration tests. Keep the configuration identical in every subclass (no
 * extra properties or mock beans) so that all tests share one cached application context.
 */
@SpringBootTest(properties = {
    // The sweepers are exercised by calling them directly; keep their schedules out of the way.
    "streaming.video.orphans.interval=1h",
    "streaming.video.watchdog.interval=1h",
    // Quick consumer retries.
    "streaming.messaging.consumer.initial-interval=50ms",
    "streaming.messaging.consumer.max-interval=200ms",
    "streaming.messaging.consumer.jitter=10ms",
    // No telemetry backend in tests. Spans are still created, so traceparent propagation is tested.
    "management.tracing.export.otlp.enabled=false",
    "management.otlp.metrics.export.enabled=false"})
@AutoConfigureMockMvc
public abstract class IntegrationTest {

  @DynamicPropertySource
  static void containers(DynamicPropertyRegistry registry) {
    Containers.registerProperties(registry);
  }
}
