package com.bograh.streaming.messaging.tracing;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapPropagator;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

/** Captures the current W3C trace context so it can be stored with an outbox row (ADR-0068). */
public class TraceContextCodec {

  private final Supplier<TextMapPropagator> propagator;

  /** Resolves the global propagator on every call, so an SDK registered later is not missed. */
  public TraceContextCodec() {
    this.propagator = () -> GlobalOpenTelemetry.getPropagators().getTextMapPropagator();
  }

  public TraceContextCodec(TextMapPropagator propagator) {
    this.propagator = () -> propagator;
  }

  /** Resolves the propagator on every call from {@code propagator}, e.g. an application bean. */
  public static TraceContextCodec from(Supplier<TextMapPropagator> propagator) {
    return new TraceContextCodec(propagator, true);
  }

  private TraceContextCodec(Supplier<TextMapPropagator> propagator, boolean lazy) {
    this.propagator = propagator;
  }

  /** Returns {@code traceparent} (and {@code tracestate} if any), or an empty map when no span is active. */
  public Map<String, String> captureCurrent() {
    Map<String, String> carrier = new HashMap<>();
    propagator.get().inject(Context.current(), carrier, (c, key, value) -> {
      if (c != null) c.put(key, value);
    });
    return carrier;
  }
}
