# messaging (Java)

Shared messaging plumbing for the Spring services (ADR-0073). Add the dependency and the
auto-configuration does the rest:

```xml
<dependency>
  <groupId>com.bograh.streaming</groupId>
  <artifactId>messaging</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
```

Build and install it locally first: `cd libs/java/messaging && ./mvnw -B install`.

## What you get

| Concern | API | Decisions |
|---|---|---|
| Publish an event | `outbox.append(topic, entityId, protoMessage)` inside the `@Transactional` method that changes state | ADR-0034, 0082 |
| Delete an entity's state-topic record | `outbox.appendTombstone(stateTopic, entityId)` in the deleting transaction: published as a null-value record (no `event-type` header) | ADR-0065 |
| Immediate async publish after commit; sweeper backstop; 3-day purge | automatic | ADR-0081, 0084 |
| Record headers (`event-id`, `event-type`, `occurred-at`, `producer`, `traceparent`) | automatic; read with `EventMetadata.from(record)`. `traceparent` comes from the application's `OpenTelemetry` bean when there is one (Boot's OpenTelemetry starter), otherwise from `GlobalOpenTelemetry`. | ADR-0076, 0068 |
| Idempotent DB side effects | `if (inbox.firstDelivery(group, metadata.eventId())) { …effect… }` in one transaction | ADR-0035, 0085 |
| Retries → `<topic>.<group>.dlt` | automatic for `@KafkaListener`s on Boot's container factory; throw `PermanentEventException` for permanent failures | ADR-0036, 0055 |
| Redrive | also listen on `DeadLetterTopics.redrive(topic, group)` | ADR-0056 |
| Pause on open breaker | `CircuitBreakerPartitionPauser.bind(breaker, registry, listenerId)`; build breakers from `MessagingCircuitBreakers.defaultConfig()` | ADR-0036, 0086 |

## Required configuration

```yaml
spring:
  application.name: video            # becomes the `producer` header (override: streaming.messaging.producer-name)
  kafka:
    bootstrap-servers: kafka:9092
    consumer:
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.ByteArrayDeserializer
    listener:
      observation-enabled: true      # continue traces from the traceparent header
```

Parse Protobuf in the listener (`VideoUploaded.parseFrom(record.value())`). A parse failure is a
permanent failure.

A consumer of a compacted state topic must check `EventMetadata.isTombstone(record)` before parsing the
value: a null value means the entity was deleted, and `parseFrom(null)` throws. The listener must
therefore take a `ConsumerRecord<String, byte[]>`, not a bare `byte[]` payload.

```java
@KafkaListener(id = "video-state", topics = "video.video-state.v1")
void onState(ConsumerRecord<String, byte[]> record) throws InvalidProtocolBufferException {
  if (EventMetadata.isTombstone(record)) {
    delete(record.key()); // the entity was deleted
    return;
  }
  Video state = Video.parseFrom(record.value());
  …
}
```

A `DataSource` is required (the outbox and inbox live in the service's database). The producer starts
from Boot's `spring.kafka` settings (security/SSL, client id, `spring.kafka.properties.*`); the
library's ADR-0083 settings (`acks=all`, idempotence, timeouts, zstd, `max.block.ms=5s`) are applied
last and always win (ADR-0088).

Per-key ordering is best-effort: relay retries and sweeps can reorder events, so consumers rely on a
version guard (ADR-0034).

### Circuit breakers

Build a breaker from `MessagingCircuitBreakers.defaultConfig()` and call
`CircuitBreakerPartitionPauser.bind(breaker, registry, listenerId)`: the listener container is paused
when the breaker opens and resumed when it goes half-open or closed. `listenerId` is the `@KafkaListener(id = "...")` of the listener to pause, and `registry` is Spring's
`KafkaListenerEndpointRegistry`. The breaker must have automatic open-to-half-open transition enabled
(the default config does), otherwise `bind` throws: a paused container makes no trial calls and would
never resume. If the breaker is already open at bind time the containers are paused immediately.
Spring Kafka cannot inject a
`CircuitBreaker` as an extra `@KafkaListener` method argument, so inject it into the bean that owns the
listener and wrap the dependency call with it.

### Dead-letter headers

A dead-lettered record keeps its key, value and headers and gains UTF-8 text headers shared with the Go
library (ADR-0093): `dlt-original-topic`, `dlt-original-partition`, `dlt-original-offset`,
`dlt-consumer-group`, `dlt-error-class`, `dlt-error-message` (at most 4,000 bytes), `dlt-attempts`
(1 for a permanent failure, otherwise `max-attempts`) and `dlt-failed-at`. Spring's `kafka_dlt-*`
headers are not written. Constants are in `DeadLetterHeaders`.

## Schema

The library migrates its own tables (`outbox_events`, `processed_events`) from
`classpath:db/messaging-migration`, tracking them in `flyway_schema_history_messaging` (ADR-0087).
Keep service migrations in `db/migration`. When the service uses Boot's Flyway, the library's migration
runs after it (ADR-0088). Purge tasks first run 1 minute after startup.

## Settings (`streaming.messaging.*`, defaults from ADR-0086)

`outbox.sweep-interval=5s`, `outbox.grace-period=10s`, `outbox.batch-size=100`,
`outbox.publisher-threads=4`, `outbox.publisher-queue-capacity=1000`, `outbox.purge-interval=1h`,
`outbox.retention=3d`, `inbox.purge-interval=1d`, `inbox.retention=35d`,
`consumer.initial-interval=500ms`, `consumer.multiplier=2.0`, `consumer.max-interval=10s`,
`consumer.jitter=100ms`, `consumer.max-attempts=5`, `producer.delivery-timeout=30s`,
`producer.request-timeout=10s`.

## Topics

Every topic used, including each consumer group's `.dlt` and `.redrive` topics, must be listed
in `deploy/compose/kafka/topics.conf` (ADR-0078).
