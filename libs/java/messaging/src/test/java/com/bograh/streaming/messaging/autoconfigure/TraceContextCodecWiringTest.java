package com.bograh.streaming.messaging.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.ContextPropagators;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;

class TraceContextCodecWiringTest {

  static final String TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";

  @Test
  void usesTheApplicationsOpenTelemetryBeanWhenPresent() {
    var beans = new DefaultListableBeanFactory();
    beans.registerSingleton("openTelemetry",
        OpenTelemetry.propagating(ContextPropagators.create(W3CTraceContextPropagator.getInstance())));
    var codec = new MessagingAutoConfiguration().traceContextCodec(beans.getBeanProvider(OpenTelemetry.class));
    var span = Span.wrap(SpanContext.create(TRACE_ID, "00f067aa0ba902b7", TraceFlags.getSampled(), TraceState.getDefault()));

    try (var scope = Context.root().with(span).makeCurrent()) {
      assertThat(codec.captureCurrent()).containsEntry("traceparent", "00-" + TRACE_ID + "-00f067aa0ba902b7-01");
    }
  }
}
