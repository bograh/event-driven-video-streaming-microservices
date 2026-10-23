package com.bograh.streaming.messaging.headers;

/** Kafka record header names (ADR-0076). */
public final class EventHeaders {
  public static final String EVENT_ID = "event-id";
  public static final String EVENT_TYPE = "event-type";
  public static final String OCCURRED_AT = "occurred-at";
  public static final String PRODUCER = "producer";
  public static final String TRACEPARENT = "traceparent";
  public static final String TRACESTATE = "tracestate";

  private EventHeaders() {}
}
