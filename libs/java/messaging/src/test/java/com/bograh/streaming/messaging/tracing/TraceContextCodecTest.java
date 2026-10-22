package com.bograh.streaming.messaging.tracing;

import static org.assertj.core.api.Assertions.assertThat;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import org.junit.jupiter.api.Test;

class TraceContextCodecTest {

  private final TraceContextCodec codec = new TraceContextCodec(W3CTraceContextPropagator.getInstance());

  @Test
  void capturesCurrentSpanAsTraceparent() {
    var ctx = SpanContext.create("0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331",
        TraceFlags.getSampled(), TraceState.getDefault());
    try (Scope ignored = Context.current().with(Span.wrap(ctx)).makeCurrent()) {
      assertThat(codec.captureCurrent())
          .containsEntry("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
    }
  }

  @Test
  void noActiveSpanCapturesNothing() {
    assertThat(codec.captureCurrent()).isEmpty();
  }
}
