package com.bograh.streaming.messaging.outbox;

import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

public record OutboxRow(
    long id, UUID eventId, String topic, String key, @Nullable String eventType, byte @Nullable [] payload,
    Instant occurredAt, @Nullable String traceparent, @Nullable String tracestate) {}
