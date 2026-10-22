# Phase 0b — Java Messaging Library Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build `libs/java/messaging`, the shared Spring Boot library that gives every Spring service the transactional outbox (immediate async publish, `SKIP LOCKED` sweeper and purge), the inbox, record headers with trace context, and consumer error handling (classified retries, per-group DLT naming, redrive support, and pausing on an open circuit breaker).

**Architecture:** A plain Maven jar that imports the Spring Boot 4.1.2 BOM and registers one auto-configuration (`MessagingAutoConfiguration`) bound to `streaming.messaging.*` properties. Its tables live in each service's own database and are migrated by the library's own Flyway run (`classpath:db/messaging-migration`, history table `flyway_schema_history_messaging`). Publishing uses a library-owned `KafkaTemplate<String, byte[]>`. Consumers use Boot's listener container factory, into which the library's `CommonErrorHandler` bean is auto-applied. Everything is verified with Testcontainers (Postgres 18, Kafka 4.4).

**Tech Stack:** Java 25, Spring Boot 4.1.2 (Spring Framework 7.0.10, Spring for Apache Kafka 4.1.2), Flyway 12.4.0, PostgreSQL JDBC 42.7.14, protobuf-java 4.36.2, Resilience4j 2.4.0, OpenTelemetry API 1.62.0, Testcontainers 2.0.5, JUnit 6 (via `spring-boot-starter-test`).

**Spec and decisions:** `docs/superpowers/specs/2026-10-22-event-driven-video-streaming-architecture-design.md` §5 and §11, and ADRs 0034, 0035, 0036, 0055, 0056, 0068, 0073, 0076, 0080–0087.

## Global Constraints

- Java 25; Maven with a standalone `pom.xml` and its own Maven Wrapper (Maven 3.10.0); no aggregator POM — ADR-0039, ADR-0040.
- Library coordinates: `com.bograh.streaming:messaging:0.1.0-SNAPSHOT`; base package `com.bograh.streaming.messaging`; technical plumbing only, no business logic — ADR-0073.
- Record headers: `event-id` (UUID, assigned when the outbox row is written, kept on republish/replay), `event-type` (Protobuf full message name), `occurred-at` (ISO-8601 UTC), `producer` (deployable name), `traceparent`/`tracestate` (W3C). Record value = bare Protobuf bytes; key = entity ID string — ADR-0076, ADR-0033.
- Producer: `enable.idempotence=true`, `acks=all`, `max.in.flight.requests.per.connection=5`, `delivery.timeout.ms=30000`, `request.timeout.ms=10000`, `compression.type=zstd`, Kafka default (murmur2) partitioner; no Kafka transactions — ADR-0083.
- Outbox: state change + outbox row in one DB transaction; HTTP returns after commit; after-commit hook hands rows to a bounded executor (4 threads, queue 1,000); rejected → left for sweeper — ADR-0034, ADR-0082.
- Sweeper: every 5 s, rows unsent and older than 10 s, batch 100, `SELECT … FOR UPDATE SKIP LOCKED` in a short transaction, publish, await acks, mark `sent_at`, commit — ADR-0081, ADR-0086.
- Purge: hourly, sent rows older than 3 days; unsent rows never purged — ADR-0084.
- Inbox: `processed_events(consumer_group, event_id, processed_at)`, PK `(consumer_group, event_id)`, `INSERT … ON CONFLICT DO NOTHING` in the effect's transaction; daily purge of rows older than 35 days; inbox retention must exceed DLT retention (30 days) — ADR-0085.
- Consumer errors: permanent → straight to DLT; transient → exponential backoff 500 ms ×2, max 10 s, jitter ±20% (100 ms at the initial interval), 5 attempts total, then DLT; open breaker (`CallNotPermittedException`) → never DLT, retry indefinitely while partitions are paused; unclassified → transient — ADR-0036, ADR-0086.
- DLT topic `<topic>.<consumer-group>.dlt`; redrive topic `<topic>.<consumer-group>.redrive`, consumed with the same handler; a record failing from a redrive topic goes to the **original** topic's DLT — ADR-0055, ADR-0056.
- Circuit breaker defaults: failure-rate threshold 50% over a count-based window of 20 calls (minimum 10), slow call > 5 s counts as failure (slow-call threshold 50%), 30 s open, 3 permitted calls in half-open — ADR-0086.
- Library migrations: `classpath:db/messaging-migration`, own Flyway history table `flyway_schema_history_messaging` — ADR-0087.
- Consumers use `StringDeserializer` keys and `ByteArrayDeserializer` values and parse Protobuf in the handler (parse failure = permanent).
- Commit after every task; Conventional Commits; do not push.

---

## File Structure

```
libs/java/messaging/
  pom.xml, mvnw, mvnw.cmd, .mvn/wrapper/maven-wrapper.properties
  README.md                                                   # usage (Task 12)
  src/main/java/com/bograh/streaming/messaging/
    MessagingProperties.java                                  # streaming.messaging.* (Task 1)
    autoconfigure/MessagingAutoConfiguration.java             # wires every bean (Tasks 1–11)
    schema/MessagingSchemaMigrator.java                       # library Flyway run (Task 2)
    headers/EventHeaders.java                                 # header names (Task 3)
    headers/EventMetadata.java                                # parse headers from a ConsumerRecord (Task 3)
    tracing/TraceContextCodec.java                            # capture W3C trace context (Task 3)
    consumer/PermanentEventException.java                     # explicit permanent failure (Task 3)
    consumer/DeadLetterTopics.java                            # DLT/redrive naming (Task 4)
    outbox/OutboxRow.java                                     # row record (Task 5)
    outbox/OutboxRepository.java                              # JDBC access (Tasks 5, 6, 8)
    outbox/Outbox.java                                        # public append API (Tasks 5, 7)
    outbox/OutboxPublisher.java                               # rows -> Kafka, await acks (Task 6)
    outbox/OutboxRelay.java                                   # lock + publish + mark sent (Task 6)
    outbox/OutboxDispatcher.java                              # bounded async executor (Task 7)
    outbox/OutboxSweeper.java                                 # periodic sweep (Task 8)
    outbox/OutboxPurger.java                                  # periodic purge (Task 8)
    inbox/Inbox.java                                          # dedupe API (Task 9)
    inbox/InboxPurger.java                                    # periodic purge (Task 9)
    consumer/MessagingErrorHandlers.java                      # DefaultErrorHandler + DLT recoverer (Task 10)
    consumer/MessagingCircuitBreakers.java                    # default breaker config (Task 11)
    consumer/CircuitBreakerPartitionPauser.java               # breaker -> pause/resume (Task 11)
    support/PeriodicTask.java                                 # tiny SmartLifecycle scheduler (Task 8)
  src/main/resources/
    META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports
    db/messaging-migration/V1__outbox_and_inbox.sql
  src/test/java/com/bograh/streaming/messaging/
    testsupport/Containers.java                               # shared Postgres + Kafka containers
    testsupport/TestApplication.java                          # @SpringBootApplication for tests
    ... one test class per task (named in each task)
.github/workflows/libs-java-messaging.yml                     # (Task 12)
```

**Shared test infrastructure** (created in Task 2, reused afterwards): `Containers` starts one Postgres (`postgres:18.6-alpine`) and one Kafka (`apache/kafka:4.4.0`) per JVM, and exposes `registerProperties(DynamicPropertyRegistry)`.

---

### Task 1: Library scaffold, properties and auto-configuration skeleton

**Files:**
- Create: `libs/java/messaging/pom.xml`, Maven Wrapper files
- Create: `src/main/java/com/bograh/streaming/messaging/MessagingProperties.java`
- Create: `src/main/java/com/bograh/streaming/messaging/autoconfigure/MessagingAutoConfiguration.java`
- Create: `src/main/resources/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`
- Test: `src/test/java/com/bograh/streaming/messaging/MessagingPropertiesTest.java`

**Interfaces:**
- Produces: `MessagingProperties` (record) with nested records `Outbox`, `Inbox`, `Consumer`, `Producer` and the accessors used by later tasks: `producerName()`; `outbox().sweepInterval()`, `gracePeriod()`, `batchSize()`, `publisherThreads()`, `publisherQueueCapacity()`, `purgeInterval()`, `retention()`; `inbox().purgeInterval()`, `retention()`; `consumer().initialInterval()`, `multiplier()`, `maxInterval()`, `jitter()`, `maxAttempts()`; `producer().deliveryTimeout()`, `requestTimeout()`. `MessagingAutoConfiguration` is the class later tasks add `@Bean` methods to.

- [ ] **Step 1: `pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>

  <groupId>com.bograh.streaming</groupId>
  <artifactId>messaging</artifactId>
  <version>0.1.0-SNAPSHOT</version>
  <name>messaging</name>
  <description>Shared messaging plumbing for the Spring services (ADR-0073)</description>

  <properties>
    <maven.compiler.release>25</maven.compiler.release>
    <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    <spring-boot.version>4.1.2</spring-boot.version>
    <resilience4j.version>2.4.0</resilience4j.version>
  </properties>

  <dependencyManagement>
    <dependencies>
      <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-dependencies</artifactId>
        <version>${spring-boot.version}</version>
        <type>pom</type>
        <scope>import</scope>
      </dependency>
    </dependencies>
  </dependencyManagement>

  <dependencies>
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-kafka</artifactId>
    </dependency>
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-jdbc</artifactId>
    </dependency>
    <dependency>
      <groupId>org.flywaydb</groupId>
      <artifactId>flyway-core</artifactId>
    </dependency>
    <dependency>
      <groupId>org.flywaydb</groupId>
      <artifactId>flyway-database-postgresql</artifactId>
    </dependency>
    <dependency>
      <groupId>com.google.protobuf</groupId>
      <artifactId>protobuf-java</artifactId>
    </dependency>
    <dependency>
      <groupId>io.github.resilience4j</groupId>
      <artifactId>resilience4j-circuitbreaker</artifactId>
      <version>${resilience4j.version}</version>
    </dependency>
    <dependency>
      <groupId>io.opentelemetry</groupId>
      <artifactId>opentelemetry-api</artifactId>
    </dependency>

    <dependency>
      <groupId>org.postgresql</groupId>
      <artifactId>postgresql</artifactId>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-test</artifactId>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.testcontainers</groupId>
      <artifactId>testcontainers-junit-jupiter</artifactId>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.testcontainers</groupId>
      <artifactId>testcontainers-postgresql</artifactId>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.testcontainers</groupId>
      <artifactId>testcontainers-kafka</artifactId>
      <scope>test</scope>
    </dependency>
  </dependencies>

  <build>
    <plugins>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-compiler-plugin</artifactId>
        <version>3.16.0</version>
        <configuration>
          <parameters>true</parameters>
        </configuration>
      </plugin>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-surefire-plugin</artifactId>
        <version>3.6.0</version>
      </plugin>
    </plugins>
  </build>
</project>
```

Run: `cd libs/java/messaging && mvn -N org.apache.maven.plugins:maven-wrapper-plugin:3.3.4:wrapper -Dmaven=3.10.0`

- [ ] **Step 2: Write the failing properties test**

`src/test/java/com/bograh/streaming/messaging/MessagingPropertiesTest.java`:

```java
package com.bograh.streaming.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

class MessagingPropertiesTest {

  @Configuration
  @EnableConfigurationProperties(MessagingProperties.class)
  static class PropsOnly {}

  private final ApplicationContextRunner runner = new ApplicationContextRunner().withUserConfiguration(PropsOnly.class);

  @Test
  void defaultsMatchAdr0086() {
    runner.run(ctx -> {
      MessagingProperties p = ctx.getBean(MessagingProperties.class);
      assertThat(p.outbox().sweepInterval()).isEqualTo(Duration.ofSeconds(5));
      assertThat(p.outbox().gracePeriod()).isEqualTo(Duration.ofSeconds(10));
      assertThat(p.outbox().batchSize()).isEqualTo(100);
      assertThat(p.outbox().publisherThreads()).isEqualTo(4);
      assertThat(p.outbox().publisherQueueCapacity()).isEqualTo(1000);
      assertThat(p.outbox().purgeInterval()).isEqualTo(Duration.ofHours(1));
      assertThat(p.outbox().retention()).isEqualTo(Duration.ofDays(3));
      assertThat(p.inbox().purgeInterval()).isEqualTo(Duration.ofDays(1));
      assertThat(p.inbox().retention()).isEqualTo(Duration.ofDays(35));
      assertThat(p.consumer().initialInterval()).isEqualTo(Duration.ofMillis(500));
      assertThat(p.consumer().multiplier()).isEqualTo(2.0);
      assertThat(p.consumer().maxInterval()).isEqualTo(Duration.ofSeconds(10));
      assertThat(p.consumer().jitter()).isEqualTo(Duration.ofMillis(100));
      assertThat(p.consumer().maxAttempts()).isEqualTo(5);
      assertThat(p.producer().deliveryTimeout()).isEqualTo(Duration.ofSeconds(30));
      assertThat(p.producer().requestTimeout()).isEqualTo(Duration.ofSeconds(10));
    });
  }

  @Test
  void valuesAreOverridable() {
    runner.withPropertyValues(
            "streaming.messaging.producer-name=video",
            "streaming.messaging.outbox.batch-size=10",
            "streaming.messaging.consumer.max-attempts=3")
        .run(ctx -> {
          MessagingProperties p = ctx.getBean(MessagingProperties.class);
          assertThat(p.producerName()).isEqualTo("video");
          assertThat(p.outbox().batchSize()).isEqualTo(10);
          assertThat(p.consumer().maxAttempts()).isEqualTo(3);
        });
  }
}
```

Run: `./mvnw -B -q test -Dtest=MessagingPropertiesTest`
Expected: compilation FAIL (`MessagingProperties` does not exist).

- [ ] **Step 3: Implement `MessagingProperties`**

```java
package com.bograh.streaming.messaging;

import java.time.Duration;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Messaging plumbing settings; defaults from ADR-0086. Prefix {@code streaming.messaging}. */
@ConfigurationProperties("streaming.messaging")
public record MessagingProperties(
    /** Value of the {@code producer} header; defaults to {@code spring.application.name}. */
    @Nullable String producerName,
    @DefaultValue Outbox outbox,
    @DefaultValue Inbox inbox,
    @DefaultValue Consumer consumer,
    @DefaultValue Producer producer) {

  public record Outbox(
      @DefaultValue("5s") Duration sweepInterval,
      @DefaultValue("10s") Duration gracePeriod,
      @DefaultValue("100") int batchSize,
      @DefaultValue("4") int publisherThreads,
      @DefaultValue("1000") int publisherQueueCapacity,
      @DefaultValue("1h") Duration purgeInterval,
      @DefaultValue("3d") Duration retention) {}

  public record Inbox(
      @DefaultValue("1d") Duration purgeInterval,
      @DefaultValue("35d") Duration retention) {}

  public record Consumer(
      @DefaultValue("500ms") Duration initialInterval,
      @DefaultValue("2.0") double multiplier,
      @DefaultValue("10s") Duration maxInterval,
      @DefaultValue("100ms") Duration jitter,
      @DefaultValue("5") int maxAttempts) {}

  public record Producer(
      @DefaultValue("30s") Duration deliveryTimeout,
      @DefaultValue("10s") Duration requestTimeout) {}
}
```

(`org.jspecify.annotations.Nullable` comes with Spring Framework 7. If it is not on the classpath, use `org.springframework.lang.Nullable`.)

- [ ] **Step 4: Auto-configuration skeleton and registration**

`src/main/java/com/bograh/streaming/messaging/autoconfigure/MessagingAutoConfiguration.java`:

```java
package com.bograh.streaming.messaging.autoconfigure;

import com.bograh.streaming.messaging.MessagingProperties;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/** Wires the messaging plumbing into a Spring Boot service (ADR-0073). */
@AutoConfiguration(afterName = {
    "org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration",
    "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration",
    "org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration"})
@EnableConfigurationProperties(MessagingProperties.class)
public class MessagingAutoConfiguration {}
```

`src/main/resources/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`:

```
com.bograh.streaming.messaging.autoconfigure.MessagingAutoConfiguration
```

- [ ] **Step 5: Run the tests**

Run: `./mvnw -B -q test -Dtest=MessagingPropertiesTest`
Expected: 2 tests PASS.

- [ ] **Step 6: Commit**

```bash
git add libs/java/messaging
git commit -m "feat(messaging-java): library scaffold with ADR-0086 default properties"
```

---

### Task 2: Library schema and its own Flyway run

**Files:**
- Create: `src/main/resources/db/messaging-migration/V1__outbox_and_inbox.sql`
- Create: `src/main/java/com/bograh/streaming/messaging/schema/MessagingSchemaMigrator.java`
- Modify: `MessagingAutoConfiguration.java` (add the migrator bean)
- Create: `src/test/java/com/bograh/streaming/messaging/testsupport/Containers.java`
- Create: `src/test/java/com/bograh/streaming/messaging/testsupport/TestApplication.java`
- Test: `src/test/java/com/bograh/streaming/messaging/schema/MessagingSchemaMigratorTest.java`

**Interfaces:**
- Produces: tables `outbox_events` and `processed_events` (columns below); bean `messagingSchemaMigrator` (later beans declare `@DependsOn("messagingSchemaMigrator")`); `Containers.registerProperties(DynamicPropertyRegistry)`; `Containers.postgres()` and `Containers.kafka()`; `TestApplication`.

- [ ] **Step 1: Shared test containers and the test application**

`testsupport/Containers.java`:

```java
package com.bograh.streaming.messaging.testsupport;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** One Postgres and one Kafka per test JVM, shared by all integration tests. */
public final class Containers {

  private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.6-alpine");
  private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");

  static {
    POSTGRES.start();
    KAFKA.start();
  }

  private Containers() {}

  public static PostgreSQLContainer postgres() { return POSTGRES; }

  public static KafkaContainer kafka() { return KAFKA; }

  public static void registerProperties(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    registry.add("spring.kafka.consumer.key-deserializer", () -> "org.apache.kafka.common.serialization.StringDeserializer");
    registry.add("spring.kafka.consumer.value-deserializer", () -> "org.apache.kafka.common.serialization.ByteArrayDeserializer");
    registry.add("spring.kafka.consumer.auto-offset-reset", () -> "earliest");
    registry.add("spring.application.name", () -> "messaging-test");
  }
}
```

(If `PostgreSQLContainer` in Testcontainers 2.0.5 is generic, i.e. `PostgreSQLContainer<?>`, adjust the declarations. Use `org.testcontainers.postgresql.PostgreSQLContainer`, not the deprecated `org.testcontainers.containers` one.)

`testsupport/TestApplication.java`:

```java
package com.bograh.streaming.messaging.testsupport;

import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class TestApplication {}
```

- [ ] **Step 2: Write the failing migrator test**

`schema/MessagingSchemaMigratorTest.java`:

```java
package com.bograh.streaming.messaging.schema;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(classes = TestApplication.class)
class MessagingSchemaMigratorTest {

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @Autowired DataSource dataSource;

  @Test
  void createsLibraryTablesWithOwnHistoryTable() {
    JdbcClient jdbc = JdbcClient.create(dataSource);
    List<String> tables = jdbc.sql("""
        select table_name from information_schema.tables
        where table_schema = 'public' order by table_name""").query(String.class).list();

    assertThat(tables).contains("outbox_events", "processed_events", "flyway_schema_history_messaging");
    assertThat(tables).doesNotContain("flyway_schema_history");
  }

  @Test
  void runningAgainIsANoOp() {
    new MessagingSchemaMigrator(dataSource).afterPropertiesSet();

    Integer applied = JdbcClient.create(dataSource)
        .sql("select count(*) from flyway_schema_history_messaging where success")
        .query(Integer.class).single();
    assertThat(applied).isEqualTo(1);
  }
}
```

Run: `./mvnw -B -q test -Dtest=MessagingSchemaMigratorTest`
Expected: compilation FAIL (`MessagingSchemaMigrator` is missing).

- [ ] **Step 3: Migration SQL**

`src/main/resources/db/messaging-migration/V1__outbox_and_inbox.sql`:

```sql
-- Transactional outbox (ADR-0034, ADR-0081, ADR-0084)
CREATE TABLE outbox_events (
    id           bigserial    PRIMARY KEY,
    event_id     uuid         NOT NULL UNIQUE,
    topic        text         NOT NULL,
    message_key  text         NOT NULL,
    event_type   text         NOT NULL,
    payload      bytea        NOT NULL,
    occurred_at  timestamptz  NOT NULL,
    traceparent  text,
    tracestate   text,
    created_at   timestamptz  NOT NULL DEFAULT now(),
    sent_at      timestamptz
);

-- Sweeper: unsent rows by age. Purge: sent rows by sent_at.
CREATE INDEX outbox_events_unsent_idx ON outbox_events (created_at) WHERE sent_at IS NULL;
CREATE INDEX outbox_events_sent_idx   ON outbox_events (sent_at)    WHERE sent_at IS NOT NULL;

-- Inbox for idempotent database side effects (ADR-0035, ADR-0085)
CREATE TABLE processed_events (
    consumer_group  text         NOT NULL,
    event_id        uuid         NOT NULL,
    processed_at    timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);

CREATE INDEX processed_events_processed_at_idx ON processed_events (processed_at);
```

- [ ] **Step 4: `MessagingSchemaMigrator`**

```java
package com.bograh.streaming.messaging.schema;

import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.springframework.beans.factory.InitializingBean;

/**
 * Applies the library's own migrations with a dedicated history table, so library and
 * service migration versions never collide (ADR-0087).
 */
public class MessagingSchemaMigrator implements InitializingBean {

  public static final String LOCATION = "classpath:db/messaging-migration";
  public static final String HISTORY_TABLE = "flyway_schema_history_messaging";

  private final DataSource dataSource;

  public MessagingSchemaMigrator(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  @Override
  public void afterPropertiesSet() {
    Flyway.configure()
        .dataSource(dataSource)
        .locations(LOCATION)
        .table(HISTORY_TABLE)
        .baselineOnMigrate(true)
        .baselineVersion("0")
        .load()
        .migrate();
  }
}
```

(`baselineOnMigrate` with baseline version 0 lets the library's run start in a database that already has service tables.)

Add to `MessagingAutoConfiguration`:

```java
  @Bean
  public MessagingSchemaMigrator messagingSchemaMigrator(DataSource dataSource) {
    return new MessagingSchemaMigrator(dataSource);
  }
```

(imports: `javax.sql.DataSource`, `org.springframework.context.annotation.Bean`, `com.bograh.streaming.messaging.schema.MessagingSchemaMigrator`)

- [ ] **Step 5: Run the tests**

Run: `./mvnw -B -q test -Dtest=MessagingSchemaMigratorTest`
Expected: 2 tests PASS. If `flyway_schema_history` exists because Boot's Flyway auto-configuration ran, it means `spring-boot-starter-flyway` slipped in. The library depends on `flyway-core` only, so check the dependency tree.

- [ ] **Step 6: Commit**

```bash
git add libs/java/messaging
git commit -m "feat(messaging-java): outbox and inbox schema with dedicated flyway history"
```

---

### Task 3: Record headers, event metadata, trace capture and the permanent-failure type

**Files:**
- Create: `headers/EventHeaders.java`, `headers/EventMetadata.java`, `tracing/TraceContextCodec.java`, `consumer/PermanentEventException.java`
- Test: `headers/EventMetadataTest.java`, `tracing/TraceContextCodecTest.java`

**Interfaces:**
- Produces:
  - `EventHeaders.EVENT_ID = "event-id"`, `EVENT_TYPE = "event-type"`, `OCCURRED_AT = "occurred-at"`, `PRODUCER = "producer"`, `TRACEPARENT = "traceparent"`, `TRACESTATE = "tracestate"`.
  - `record EventMetadata(UUID eventId, String eventType, Instant occurredAt, String producer)`, with `static EventMetadata from(ConsumerRecord<?, ?> record)`, which throws `PermanentEventException` if a header is missing or malformed.
  - `class TraceContextCodec` with constructors `TraceContextCodec()` (uses `GlobalOpenTelemetry`) and `TraceContextCodec(TextMapPropagator)`, and method `Map<String, String> captureCurrent()`.
  - `class PermanentEventException extends RuntimeException` with constructors `(String)` and `(String, Throwable)`.

- [ ] **Step 1: Write the failing tests**

`headers/EventMetadataTest.java`:

```java
package com.bograh.streaming.messaging.headers;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.messaging.consumer.PermanentEventException;
import java.time.Instant;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class EventMetadataTest {

  private static ConsumerRecord<String, byte[]> record() {
    return new ConsumerRecord<>("video.video-uploaded.v1", 0, 0L, "k", new byte[0]);
  }

  @Test
  void parsesAllHeaders() {
    UUID id = UUID.randomUUID();
    var r = record();
    r.headers().add(EventHeaders.EVENT_ID, id.toString().getBytes(UTF_8));
    r.headers().add(EventHeaders.EVENT_TYPE, "streaming.video.v1.VideoUploaded".getBytes(UTF_8));
    r.headers().add(EventHeaders.OCCURRED_AT, "2026-10-22T10:15:30Z".getBytes(UTF_8));
    r.headers().add(EventHeaders.PRODUCER, "video".getBytes(UTF_8));

    EventMetadata m = EventMetadata.from(r);

    assertThat(m.eventId()).isEqualTo(id);
    assertThat(m.eventType()).isEqualTo("streaming.video.v1.VideoUploaded");
    assertThat(m.occurredAt()).isEqualTo(Instant.parse("2026-10-22T10:15:30Z"));
    assertThat(m.producer()).isEqualTo("video");
  }

  @Test
  void missingEventIdIsPermanent() {
    assertThatThrownBy(() -> EventMetadata.from(record()))
        .isInstanceOf(PermanentEventException.class)
        .hasMessageContaining(EventHeaders.EVENT_ID);
  }

  @Test
  void malformedEventIdIsPermanent() {
    var r = record();
    r.headers().add(EventHeaders.EVENT_ID, "not-a-uuid".getBytes(UTF_8));
    r.headers().add(EventHeaders.EVENT_TYPE, "t".getBytes(UTF_8));
    r.headers().add(EventHeaders.OCCURRED_AT, "2026-10-22T10:15:30Z".getBytes(UTF_8));
    r.headers().add(EventHeaders.PRODUCER, "p".getBytes(UTF_8));

    assertThatThrownBy(() -> EventMetadata.from(r)).isInstanceOf(PermanentEventException.class);
  }
}
```

`tracing/TraceContextCodecTest.java`:

```java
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
```

Run: `./mvnw -B -q test -Dtest='EventMetadataTest,TraceContextCodecTest'`
Expected: compilation FAIL.

- [ ] **Step 2: Implement**

`consumer/PermanentEventException.java`:

```java
package com.bograh.streaming.messaging.consumer;

/** A failure that will repeat on every attempt; the record goes straight to the DLT (ADR-0036). */
public class PermanentEventException extends RuntimeException {
  public PermanentEventException(String message) { super(message); }
  public PermanentEventException(String message, Throwable cause) { super(message, cause); }
}
```

`headers/EventHeaders.java`:

```java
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
```

`headers/EventMetadata.java`:

```java
package com.bograh.streaming.messaging.headers;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.bograh.streaming.messaging.consumer.PermanentEventException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

/** Event metadata carried in record headers (ADR-0076). */
public record EventMetadata(UUID eventId, String eventType, Instant occurredAt, String producer) {

  /** Reads the metadata; missing or malformed headers are permanent failures. */
  public static EventMetadata from(ConsumerRecord<?, ?> record) {
    try {
      return new EventMetadata(
          UUID.fromString(required(record, EventHeaders.EVENT_ID)),
          required(record, EventHeaders.EVENT_TYPE),
          Instant.parse(required(record, EventHeaders.OCCURRED_AT)),
          required(record, EventHeaders.PRODUCER));
    } catch (IllegalArgumentException | DateTimeParseException e) {
      throw new PermanentEventException("Malformed event headers on " + record.topic() + ": " + e.getMessage(), e);
    }
  }

  private static String required(ConsumerRecord<?, ?> record, String name) {
    Header header = record.headers().lastHeader(name);
    if (header == null || header.value() == null) {
      throw new PermanentEventException("Missing header '" + name + "' on " + record.topic());
    }
    return new String(header.value(), UTF_8);
  }
}
```

`tracing/TraceContextCodec.java`:

```java
package com.bograh.streaming.messaging.tracing;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapPropagator;
import java.util.HashMap;
import java.util.Map;

/** Captures the current W3C trace context so it can be stored with an outbox row (ADR-0068). */
public class TraceContextCodec {

  private final TextMapPropagator propagator;

  public TraceContextCodec() {
    this(GlobalOpenTelemetry.getPropagators().getTextMapPropagator());
  }

  public TraceContextCodec(TextMapPropagator propagator) {
    this.propagator = propagator;
  }

  /** Returns {@code traceparent} (and {@code tracestate} if any), or an empty map when no span is active. */
  public Map<String, String> captureCurrent() {
    Map<String, String> carrier = new HashMap<>();
    propagator.inject(Context.current(), carrier, (c, key, value) -> {
      if (c != null) c.put(key, value);
    });
    return carrier;
  }
}
```

- [ ] **Step 3: Run the tests**

Run: `./mvnw -B -q test -Dtest='EventMetadataTest,TraceContextCodecTest'`
Expected: 5 tests PASS.

- [ ] **Step 4: Commit**

```bash
git add libs/java/messaging
git commit -m "feat(messaging-java): event headers, metadata parsing and trace capture"
```

---

### Task 4: DLT and redrive topic naming

**Files:**
- Create: `consumer/DeadLetterTopics.java`
- Test: `consumer/DeadLetterTopicsTest.java`

**Interfaces:**
- Produces: `DeadLetterTopics.dlt(String topic, String group)` → `<topic>.<group>.dlt`; `redrive(String topic, String group)` → `<topic>.<group>.redrive`; `originalTopic(String topic, String group)`, which returns the base topic when given a redrive topic and returns any other topic unchanged.

- [ ] **Step 1: Write the failing test**

```java
package com.bograh.streaming.messaging.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class DeadLetterTopicsTest {

  @Test
  void namesFollowAdr0055And0056() {
    assertThat(DeadLetterTopics.dlt("video.video-uploaded.v1", "transcoder"))
        .isEqualTo("video.video-uploaded.v1.transcoder.dlt");
    assertThat(DeadLetterTopics.redrive("video.video-uploaded.v1", "transcoder"))
        .isEqualTo("video.video-uploaded.v1.transcoder.redrive");
  }

  @Test
  void redriveTopicMapsBackToOriginal() {
    assertThat(DeadLetterTopics.originalTopic("video.video-uploaded.v1.transcoder.redrive", "transcoder"))
        .isEqualTo("video.video-uploaded.v1");
  }

  @Test
  void otherTopicsAreUnchanged() {
    assertThat(DeadLetterTopics.originalTopic("video.video-uploaded.v1", "transcoder"))
        .isEqualTo("video.video-uploaded.v1");
    // A redrive topic of a different group is not this group's redrive topic.
    assertThat(DeadLetterTopics.originalTopic("video.video-uploaded.v1.thumbnailer.redrive", "transcoder"))
        .isEqualTo("video.video-uploaded.v1.thumbnailer.redrive");
  }
}
```

Run: `./mvnw -B -q test -Dtest=DeadLetterTopicsTest` → compilation FAIL.

- [ ] **Step 2: Implement**

```java
package com.bograh.streaming.messaging.consumer;

/** Per-consumer-group dead-letter and redrive topic names (ADR-0055, ADR-0056). */
public final class DeadLetterTopics {

  private DeadLetterTopics() {}

  public static String dlt(String topic, String group) {
    return topic + "." + group + ".dlt";
  }

  public static String redrive(String topic, String group) {
    return topic + "." + group + ".redrive";
  }

  /** For a record read from this group's redrive topic, the topic it originally came from. */
  public static String originalTopic(String topic, String group) {
    String suffix = "." + group + ".redrive";
    return topic.endsWith(suffix) ? topic.substring(0, topic.length() - suffix.length()) : topic;
  }
}
```

- [ ] **Step 3: Run the test** → 3 PASS.

- [ ] **Step 4: Commit**

```bash
git add libs/java/messaging
git commit -m "feat(messaging-java): dead-letter and redrive topic naming"
```

---

### Task 5: Appending to the outbox inside the caller's transaction

**Files:**
- Create: `outbox/OutboxRow.java`, `outbox/OutboxRepository.java`, `outbox/Outbox.java`
- Modify: `MessagingAutoConfiguration.java`
- Test: `outbox/OutboxAppendTest.java`

**Interfaces:**
- Consumes: `TraceContextCodec` (Task 3); tables from Task 2.
- Produces:
  - `record OutboxRow(long id, UUID eventId, String topic, String key, String eventType, byte[] payload, Instant occurredAt, @Nullable String traceparent, @Nullable String tracestate)`.
  - `OutboxRepository(JdbcClient)` with `long insert(UUID eventId, String topic, String key, String eventType, byte[] payload, Instant occurredAt, @Nullable String traceparent, @Nullable String tracestate)`. Task 6 adds the lock/mark methods and Task 8 the sweep/purge methods.
  - `Outbox` with `UUID append(String topic, String key, Message payload)` and `UUID append(String topic, String key, Message payload, Instant occurredAt)`. It requires an active transaction (otherwise `IllegalStateException`). In this task it doesn't dispatch yet; Task 7 adds that.
  - Beans `outboxRepository` and `outbox`, plus the bean `traceContextCodec`.

- [ ] **Step 1: Write the failing test**

`outbox/OutboxAppendTest.java`:

```java
package com.bograh.streaming.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import com.google.protobuf.StringValue;
import java.time.Instant;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(classes = TestApplication.class, properties = "streaming.messaging.outbox.sweep-interval=1h")
class OutboxAppendTest {

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @Autowired Outbox outbox;
  @Autowired TransactionTemplate tx;
  @Autowired DataSource dataSource;
  JdbcClient jdbc;

  @BeforeEach
  void clean() {
    jdbc = JdbcClient.create(dataSource);
    jdbc.sql("delete from outbox_events").update();
  }

  @Test
  void appendWritesARowWithMetadata() {
    Instant at = Instant.parse("2026-10-22T10:00:00Z");
    UUID id = tx.execute(s -> outbox.append("t.append.v1", "key-1", StringValue.of("hello"), at));

    var row = jdbc.sql("select topic, message_key, event_type, occurred_at, sent_at from outbox_events where event_id = ?")
        .param(id).query((rs, n) -> new Object[] {
            rs.getString(1), rs.getString(2), rs.getString(3), rs.getTimestamp(4).toInstant(), rs.getTimestamp(5)})
        .single();
    assertThat(row[0]).isEqualTo("t.append.v1");
    assertThat(row[1]).isEqualTo("key-1");
    assertThat(row[2]).isEqualTo("google.protobuf.StringValue");
    assertThat(row[3]).isEqualTo(at);
    assertThat(row[4]).isNull();
  }

  @Test
  void rollbackLeavesNoRow() {
    tx.executeWithoutResult(s -> {
      outbox.append("t.append.v1", "key-1", StringValue.of("x"));
      s.setRollbackOnly();
    });
    assertThat(jdbc.sql("select count(*) from outbox_events").query(Integer.class).single()).isZero();
  }

  @Test
  void appendOutsideATransactionIsRejected() {
    assertThatThrownBy(() -> outbox.append("t.append.v1", "key-1", StringValue.of("x")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("transaction");
  }
}
```

(`StringValue` is a Protobuf well-known type that ships with `protobuf-java`, so tests need no generated contracts.)

Run: `./mvnw -B -q test -Dtest=OutboxAppendTest` → compilation FAIL.

- [ ] **Step 2: `OutboxRow` and `OutboxRepository` (insert only)**

```java
package com.bograh.streaming.messaging.outbox;

import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

public record OutboxRow(
    long id, UUID eventId, String topic, String key, String eventType, byte[] payload,
    Instant occurredAt, @Nullable String traceparent, @Nullable String tracestate) {}
```

```java
package com.bograh.streaming.messaging.outbox;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.simple.JdbcClient;

/** JDBC access to {@code outbox_events}. All methods join the caller's transaction. */
public class OutboxRepository {

  private final JdbcClient jdbc;

  public OutboxRepository(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  public long insert(UUID eventId, String topic, String key, String eventType, byte[] payload,
      Instant occurredAt, @Nullable String traceparent, @Nullable String tracestate) {
    return jdbc.sql("""
            insert into outbox_events
              (event_id, topic, message_key, event_type, payload, occurred_at, traceparent, tracestate)
            values (?, ?, ?, ?, ?, ?, ?, ?)
            returning id""")
        .params(eventId, topic, key, eventType, payload, Timestamp.from(occurredAt), traceparent, tracestate)
        .query(Long.class)
        .single();
  }
}
```

- [ ] **Step 3: `Outbox`**

```java
package com.bograh.streaming.messaging.outbox;

import com.bograh.streaming.messaging.headers.EventHeaders;
import com.bograh.streaming.messaging.tracing.TraceContextCodec;
import com.google.protobuf.Message;
import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Appends events to the transactional outbox in the caller's transaction (ADR-0034).
 * The event ID is assigned here and survives republishes and replays (ADR-0035, ADR-0076).
 */
public class Outbox {

  private final OutboxRepository repository;
  private final TraceContextCodec traceContext;
  private final Clock clock;

  public Outbox(OutboxRepository repository, TraceContextCodec traceContext, Clock clock) {
    this.repository = repository;
    this.traceContext = traceContext;
    this.clock = clock;
  }

  public UUID append(String topic, String key, Message payload) {
    return append(topic, key, payload, clock.instant());
  }

  public UUID append(String topic, String key, Message payload, Instant occurredAt) {
    if (!TransactionSynchronizationManager.isActualTransactionActive()) {
      throw new IllegalStateException("Outbox.append must run inside the transaction that changes state");
    }
    UUID eventId = UUID.randomUUID();
    Map<String, String> trace = traceContext.captureCurrent();
    repository.insert(eventId, topic, key, payload.getDescriptorForType().getFullName(),
        payload.toByteArray(), occurredAt,
        trace.get(EventHeaders.TRACEPARENT), trace.get(EventHeaders.TRACESTATE));
    return eventId;
  }
}
```

- [ ] **Step 4: Wire the beans**

Add to `MessagingAutoConfiguration`:

```java
  @Bean
  public TraceContextCodec traceContextCodec() {
    return new TraceContextCodec();
  }

  @Bean
  @DependsOn("messagingSchemaMigrator")
  public OutboxRepository outboxRepository(DataSource dataSource) {
    return new OutboxRepository(JdbcClient.create(dataSource));
  }

  @Bean
  public Outbox outbox(OutboxRepository outboxRepository, TraceContextCodec traceContextCodec) {
    return new Outbox(outboxRepository, traceContextCodec, Clock.systemUTC());
  }
```

(imports: `org.springframework.context.annotation.DependsOn`, `org.springframework.jdbc.core.simple.JdbcClient`, `java.time.Clock`, plus the new types)

- [ ] **Step 5: Run the tests** → 3 PASS. Also run all tests so far: `./mvnw -B -q test` → all PASS.

- [ ] **Step 6: Commit**

```bash
git add libs/java/messaging
git commit -m "feat(messaging-java): append events to the outbox in the caller's transaction"
```

---

### Task 6: Publishing rows (producer settings, headers, lock, mark sent)

**Files:**
- Create: `outbox/OutboxPublisher.java`, `outbox/OutboxRelay.java`
- Modify: `outbox/OutboxRepository.java` (add `lockUnsentByIds`, `markSent`)
- Modify: `MessagingAutoConfiguration.java` (producer factory, template, publisher, relay)
- Test: `outbox/OutboxRelayTest.java`

**Interfaces:**
- Consumes: `OutboxRepository`, `OutboxRow`, `EventHeaders`, `MessagingProperties`.
- Produces:
  - `OutboxRepository.lockUnsentByIds(Collection<Long> ids)` → `List<OutboxRow>`, using `FOR UPDATE SKIP LOCKED`, unsent only, ordered by id.
  - `OutboxRepository.markSent(Collection<Long> ids, Instant at)`.
  - `OutboxPublisher(KafkaTemplate<String, byte[]>, String producerName, Duration ackTimeout)` with `List<Long> publish(List<OutboxRow> rows)`, which returns the ids Kafka acknowledged.
  - `OutboxRelay(OutboxRepository, OutboxPublisher, TransactionTemplate, Clock)` with `int relay(Collection<Long> ids)`. In one transaction it locks those unsent rows (skipping locked ones), publishes, marks the acknowledged ones sent and returns the count. Task 8 adds `int sweep(Duration gracePeriod, int batchSize)`.
  - Beans `messagingProducerFactory`, `messagingKafkaTemplate` (observation **disabled**, so the stored `traceparent` header is not overwritten), `outboxPublisher` and `outboxRelay`.

- [ ] **Step 1: Write the failing test**

`outbox/OutboxRelayTest.java`:

```java
package com.bograh.streaming.messaging.outbox;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.headers.EventHeaders;
import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import com.google.protobuf.StringValue;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(classes = TestApplication.class, properties = "streaming.messaging.outbox.sweep-interval=1h")
public class OutboxRelayTest {

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @Autowired OutboxRepository repository;
  @Autowired OutboxRelay relay;
  @Autowired DataSource dataSource;
  JdbcClient jdbc;

  @BeforeEach
  void clean() {
    jdbc = JdbcClient.create(dataSource);
    jdbc.sql("delete from outbox_events").update();
  }

  /** Reads records from a topic with a fresh group; reused by tests in other packages. */
  public static List<ConsumerRecord<String, byte[]>> readAll(String topic, int expected) {
    Properties p = new Properties();
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Containers.kafka().getBootstrapServers());
    p.put(ConsumerConfig.GROUP_ID_CONFIG, "reader-" + UUID.randomUUID());
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    try (var c = new KafkaConsumer<>(p, new StringDeserializer(), new ByteArrayDeserializer())) {
      c.subscribe(List.of(topic));
      var out = new java.util.ArrayList<ConsumerRecord<String, byte[]>>();
      long deadline = System.currentTimeMillis() + 15_000;
      while (out.size() < expected && System.currentTimeMillis() < deadline) {
        c.poll(Duration.ofMillis(500)).forEach(out::add);
      }
      // Linger briefly to catch unexpected extra records.
      c.poll(Duration.ofMillis(1000)).forEach(out::add);
      return out;
    }
  }

  private long insertRow(String topic, String key, UUID eventId) {
    return repository.insert(eventId, topic, key, "google.protobuf.StringValue",
        StringValue.of("v").toByteArray(), Instant.parse("2026-10-22T10:00:00Z"),
        "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", null);
  }

  @Test
  void relayPublishesWithKeyHeadersAndMarksSent() {
    String topic = "t.relay." + UUID.randomUUID();
    UUID eventId = UUID.randomUUID();
    long id = insertRow(topic, "entity-1", eventId);

    assertThat(relay.relay(List.of(id))).isEqualTo(1);

    var records = readAll(topic, 1);
    assertThat(records).hasSize(1);
    var r = records.getFirst();
    assertThat(r.key()).isEqualTo("entity-1");
    Map<String, String> h = new java.util.HashMap<>();
    r.headers().forEach(x -> h.put(x.key(), new String(x.value(), UTF_8)));
    assertThat(h).containsEntry(EventHeaders.EVENT_ID, eventId.toString())
        .containsEntry(EventHeaders.EVENT_TYPE, "google.protobuf.StringValue")
        .containsEntry(EventHeaders.OCCURRED_AT, "2026-10-22T10:00:00Z")
        .containsEntry(EventHeaders.PRODUCER, "messaging-test")
        .containsEntry(EventHeaders.TRACEPARENT, "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
    assertThat(jdbc.sql("select sent_at is not null from outbox_events where id = ?").param(id)
        .query(Boolean.class).single()).isTrue();
  }

  @Test
  void alreadySentRowsAreNotRepublished() {
    String topic = "t.relay." + UUID.randomUUID();
    long id = insertRow(topic, "entity-1", UUID.randomUUID());

    relay.relay(List.of(id));
    assertThat(relay.relay(List.of(id))).isZero();

    assertThat(readAll(topic, 1)).hasSize(1);
  }

  @Test
  void failedPublishLeavesRowUnsent() {
    long id = insertRow("invalid topic name!", "entity-1", UUID.randomUUID());

    assertThat(relay.relay(List.of(id))).isZero();

    assertThat(jdbc.sql("select sent_at is null from outbox_events where id = ?").param(id)
        .query(Boolean.class).single()).isTrue();
  }
}
```

Run: `./mvnw -B -q test -Dtest=OutboxRelayTest` → compilation FAIL.

- [ ] **Step 2: Repository lock/mark methods**

Add to `OutboxRepository`:

```java
  private static final org.springframework.jdbc.core.RowMapper<OutboxRow> ROW = (rs, n) -> new OutboxRow(
      rs.getLong("id"), rs.getObject("event_id", java.util.UUID.class), rs.getString("topic"),
      rs.getString("message_key"), rs.getString("event_type"), rs.getBytes("payload"),
      rs.getTimestamp("occurred_at").toInstant(), rs.getString("traceparent"), rs.getString("tracestate"));

  /** Locks the given rows if unsent and not locked by someone else (ADR-0081). */
  public java.util.List<OutboxRow> lockUnsentByIds(java.util.Collection<Long> ids) {
    if (ids.isEmpty()) return java.util.List.of();
    return jdbc.sql("""
            select * from outbox_events
            where id in (:ids) and sent_at is null
            order by id
            for update skip locked""")
        .param("ids", ids)
        .query(ROW)
        .list();
  }

  public void markSent(java.util.Collection<Long> ids, Instant at) {
    if (ids.isEmpty()) return;
    jdbc.sql("update outbox_events set sent_at = :at where id in (:ids)")
        .param("at", Timestamp.from(at))
        .param("ids", ids)
        .update();
  }
```

- [ ] **Step 3: `OutboxPublisher`**

```java
package com.bograh.streaming.messaging.outbox;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.bograh.streaming.messaging.headers.EventHeaders;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

/** Sends outbox rows as Kafka records with ADR-0076 headers and waits for acknowledgements. */
public class OutboxPublisher {

  private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

  private final KafkaTemplate<String, byte[]> template;
  private final String producerName;
  private final Duration ackTimeout;

  public OutboxPublisher(KafkaTemplate<String, byte[]> template, String producerName, Duration ackTimeout) {
    this.template = template;
    this.producerName = producerName;
    this.ackTimeout = ackTimeout;
  }

  /** Publishes the rows and returns the ids Kafka acknowledged; failures are logged and omitted. */
  public List<Long> publish(List<OutboxRow> rows) {
    List<CompletableFuture<SendResult<String, byte[]>>> futures = new ArrayList<>(rows.size());
    for (OutboxRow row : rows) {
      futures.add(send(row));
    }
    List<Long> acknowledged = new ArrayList<>(rows.size());
    for (int i = 0; i < rows.size(); i++) {
      OutboxRow row = rows.get(i);
      try {
        futures.get(i).get(ackTimeout.toMillis(), TimeUnit.MILLISECONDS);
        acknowledged.add(row.id());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        log.warn("Interrupted while publishing outbox row {}", row.id());
        break;
      } catch (Exception e) {
        log.warn("Publishing outbox row {} (event {}) to {} failed; it stays unsent",
            row.id(), row.eventId(), row.topic(), e);
      }
    }
    return acknowledged;
  }

  private CompletableFuture<SendResult<String, byte[]>> send(OutboxRow row) {
    try {
      RecordHeaders headers = new RecordHeaders();
      headers.add(EventHeaders.EVENT_ID, row.eventId().toString().getBytes(UTF_8));
      headers.add(EventHeaders.EVENT_TYPE, row.eventType().getBytes(UTF_8));
      headers.add(EventHeaders.OCCURRED_AT, row.occurredAt().toString().getBytes(UTF_8));
      headers.add(EventHeaders.PRODUCER, producerName.getBytes(UTF_8));
      if (row.traceparent() != null) headers.add(EventHeaders.TRACEPARENT, row.traceparent().getBytes(UTF_8));
      if (row.tracestate() != null) headers.add(EventHeaders.TRACESTATE, row.tracestate().getBytes(UTF_8));
      return template.send(new ProducerRecord<>(row.topic(), null, row.key(), row.payload(), headers));
    } catch (RuntimeException e) {
      return CompletableFuture.failedFuture(e);
    }
  }
}
```

- [ ] **Step 4: `OutboxRelay`**

```java
package com.bograh.streaming.messaging.outbox;

import java.time.Clock;
import java.util.Collection;
import java.util.List;
import org.springframework.transaction.support.TransactionTemplate;

/** Locks unsent rows, publishes them and marks the acknowledged ones sent, in one short transaction. */
public class OutboxRelay {

  private final OutboxRepository repository;
  private final OutboxPublisher publisher;
  private final TransactionTemplate tx;
  private final Clock clock;

  public OutboxRelay(OutboxRepository repository, OutboxPublisher publisher, TransactionTemplate tx, Clock clock) {
    this.repository = repository;
    this.publisher = publisher;
    this.tx = tx;
    this.clock = clock;
  }

  /** Publishes the given rows unless already sent or locked by another relay; returns how many were sent. */
  public int relay(Collection<Long> ids) {
    Integer sent = tx.execute(status -> publishAndMark(repository.lockUnsentByIds(ids)));
    return sent == null ? 0 : sent;
  }

  int publishAndMark(List<OutboxRow> rows) {
    if (rows.isEmpty()) return 0;
    List<Long> acknowledged = publisher.publish(rows);
    repository.markSent(acknowledged, clock.instant());
    return acknowledged.size();
  }
}
```

- [ ] **Step 5: Wire producer, template, publisher, relay**

Add to `MessagingAutoConfiguration`:

```java
  @Bean
  public ProducerFactory<String, byte[]> messagingProducerFactory(KafkaProperties kafka, MessagingProperties props) {
    Map<String, Object> config = new HashMap<>();
    config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", kafka.getBootstrapServers()));
    config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
    // ADR-0083
    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    config.put(ProducerConfig.ACKS_CONFIG, "all");
    config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
    config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, (int) props.producer().deliveryTimeout().toMillis());
    config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) props.producer().requestTimeout().toMillis());
    config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd");
    return new DefaultKafkaProducerFactory<>(config);
  }

  @Bean
  public KafkaTemplate<String, byte[]> messagingKafkaTemplate(ProducerFactory<String, byte[]> messagingProducerFactory) {
    KafkaTemplate<String, byte[]> template = new KafkaTemplate<>(messagingProducerFactory);
    template.setObservationEnabled(false); // keep the traceparent stored with the outbox row
    return template;
  }

  @Bean
  public OutboxPublisher outboxPublisher(KafkaTemplate<String, byte[]> messagingKafkaTemplate,
      MessagingProperties props, Environment env) {
    String producer = props.producerName() != null
        ? props.producerName()
        : env.getRequiredProperty("spring.application.name");
    Duration ackTimeout = props.producer().deliveryTimeout().plusSeconds(5);
    return new OutboxPublisher(messagingKafkaTemplate, producer, ackTimeout);
  }

  @Bean
  public OutboxRelay outboxRelay(OutboxRepository outboxRepository, OutboxPublisher outboxPublisher,
      PlatformTransactionManager transactionManager) {
    return new OutboxRelay(outboxRepository, outboxPublisher, new TransactionTemplate(transactionManager), Clock.systemUTC());
  }
```

(imports: `org.springframework.boot.kafka.autoconfigure.KafkaProperties`, `org.apache.kafka.clients.producer.ProducerConfig`, `org.apache.kafka.common.serialization.StringSerializer`, `org.apache.kafka.common.serialization.ByteArraySerializer`, `org.springframework.kafka.core.*`, `org.springframework.core.env.Environment`, `org.springframework.transaction.PlatformTransactionManager`, `org.springframework.transaction.support.TransactionTemplate`, `java.util.Map`, `java.util.HashMap`, `java.time.Duration`)

Beans of type `KafkaTemplate<String, byte[]>` and `ProducerFactory<String, byte[]>` can shadow Boot's auto-configured `kafkaTemplate` and `kafkaProducerFactory`, which are `@ConditionalOnMissingBean`. That's intended: services publish only through the outbox.

- [ ] **Step 6: Run the tests**

Run: `./mvnw -B -q test -Dtest=OutboxRelayTest` → 3 PASS. Then the full suite: `./mvnw -B -q test` → all PASS.

- [ ] **Step 7: Commit**

```bash
git add libs/java/messaging
git commit -m "feat(messaging-java): publish outbox rows with ADR-0076 headers and mark them sent"
```

---

### Task 7: Publishing asynchronously right after commit

**Files:**
- Create: `outbox/OutboxDispatcher.java`
- Modify: `outbox/Outbox.java` (register the after-commit hook)
- Modify: `MessagingAutoConfiguration.java`
- Test: `outbox/OutboxDispatchTest.java`

**Interfaces:**
- Consumes: `OutboxRelay.relay(Collection<Long>)`.
- Produces:
  - `OutboxDispatcher(OutboxRelay relay, int threads, int queueCapacity)`, implementing `SmartLifecycle`, with `void dispatch(List<Long> ids)`. It never blocks or throws; if its queue rejects work it logs at debug level and leaves the rows for the sweeper.
  - `Outbox` gains a constructor parameter `OutboxDispatcher` and registers, once per transaction, a `TransactionSynchronization` whose `afterCommit()` dispatches all ids appended in that transaction.

- [ ] **Step 1: Write the failing test**

`outbox/OutboxDispatchTest.java`:

```java
package com.bograh.streaming.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import com.google.protobuf.StringValue;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;

// The sweeper is effectively disabled, so anything published here came from the after-commit dispatch.
@SpringBootTest(classes = TestApplication.class, properties = "streaming.messaging.outbox.sweep-interval=1h")
class OutboxDispatchTest {

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @Autowired Outbox outbox;
  @Autowired TransactionTemplate tx;
  @Autowired DataSource dataSource;

  @Test
  void committedEventsArePublishedWithoutTheSweeper() {
    String topic = "t.dispatch." + UUID.randomUUID();

    tx.executeWithoutResult(s -> {
      outbox.append(topic, "k1", StringValue.of("a"));
      outbox.append(topic, "k2", StringValue.of("b"));
    });

    assertThat(OutboxRelayTest.readAll(topic, 2)).hasSize(2);
    awaitAllSent(topic);
  }

  @Test
  void rolledBackEventsAreNeverPublished() {
    String topic = "t.dispatch." + UUID.randomUUID();

    tx.executeWithoutResult(s -> {
      outbox.append(topic, "k1", StringValue.of("a"));
      s.setRollbackOnly();
    });

    assertThat(OutboxRelayTest.readAll(topic, 1)).isEmpty();
  }

  private void awaitAllSent(String topic) {
    JdbcClient jdbc = JdbcClient.create(dataSource);
    long deadline = System.currentTimeMillis() + 10_000;
    while (System.currentTimeMillis() < deadline) {
      Integer unsent = jdbc.sql("select count(*) from outbox_events where topic = ? and sent_at is null")
          .param(topic).query(Integer.class).single();
      if (unsent == 0) return;
      try { Thread.sleep(100); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
    }
    throw new AssertionError("rows for " + topic + " were not marked sent");
  }
}
```

Also add a unit test for saturation, `outbox/OutboxDispatcherTest.java`:

```java
package com.bograh.streaming.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThatCode;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;

class OutboxDispatcherTest {

  @Test
  void fullQueueNeverBlocksOrThrows() throws Exception {
    CountDownLatch release = new CountDownLatch(1);
    OutboxRelay blockingRelay = new OutboxRelay(null, null, null, null) {
      @Override public int relay(java.util.Collection<Long> ids) {
        try { release.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        return 0;
      }
    };
    OutboxDispatcher dispatcher = new OutboxDispatcher(blockingRelay, 1, 1);
    dispatcher.start();
    try {
      assertThatCode(() -> {
        for (long i = 0; i < 10; i++) dispatcher.dispatch(List.of(i)); // 1 running + 1 queued + 8 rejected
      }).doesNotThrowAnyException();
    } finally {
      release.countDown();
      dispatcher.stop();
    }
  }
}
```

Run: `./mvnw -B -q test -Dtest='OutboxDispatchTest,OutboxDispatcherTest'` → compilation FAIL.

- [ ] **Step 2: `OutboxDispatcher`**

```java
package com.bograh.streaming.messaging.outbox;

import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/** Publishes freshly committed outbox rows on a small bounded pool (ADR-0082). */
public class OutboxDispatcher implements SmartLifecycle {

  private static final Logger log = LoggerFactory.getLogger(OutboxDispatcher.class);

  private final OutboxRelay relay;
  private final int threads;
  private final int queueCapacity;
  private volatile ThreadPoolExecutor executor;

  public OutboxDispatcher(OutboxRelay relay, int threads, int queueCapacity) {
    this.relay = relay;
    this.threads = threads;
    this.queueCapacity = queueCapacity;
  }

  public void dispatch(List<Long> ids) {
    ThreadPoolExecutor ex = executor;
    if (ex == null || ids.isEmpty()) return;
    try {
      ex.execute(() -> {
        try {
          relay.relay(ids);
        } catch (RuntimeException e) {
          log.warn("Immediate publish of outbox rows {} failed; the sweeper will retry", ids, e);
        }
      });
    } catch (RejectedExecutionException e) {
      log.debug("Dispatcher saturated; outbox rows {} left for the sweeper", ids);
    }
  }

  @Override
  public void start() {
    AtomicInteger n = new AtomicInteger();
    executor = new ThreadPoolExecutor(threads, threads, 0L, TimeUnit.MILLISECONDS,
        new ArrayBlockingQueue<>(queueCapacity),
        r -> {
          Thread t = new Thread(r, "outbox-dispatch-" + n.incrementAndGet());
          t.setDaemon(true);
          return t;
        },
        new ThreadPoolExecutor.AbortPolicy());
  }

  @Override
  public void stop() {
    ThreadPoolExecutor ex = executor;
    executor = null;
    if (ex != null) {
      ex.shutdown();
      try {
        ex.awaitTermination(10, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  @Override
  public boolean isRunning() {
    return executor != null;
  }
}
```

- [ ] **Step 3: Register the after-commit hook in `Outbox`**

Change the `Outbox` constructor to accept the dispatcher, and collect the ids per transaction:

```java
  private final OutboxDispatcher dispatcher;

  public Outbox(OutboxRepository repository, TraceContextCodec traceContext, Clock clock, OutboxDispatcher dispatcher) {
    this.repository = repository;
    this.traceContext = traceContext;
    this.clock = clock;
    this.dispatcher = dispatcher;
  }
```

In `append(..., Instant occurredAt)`, capture the inserted id and register it:

```java
    long id = repository.insert(eventId, topic, key, payload.getDescriptorForType().getFullName(),
        payload.toByteArray(), occurredAt,
        trace.get(EventHeaders.TRACEPARENT), trace.get(EventHeaders.TRACESTATE));
    pendingIdsForCurrentTransaction().add(id);
    return eventId;
```

and add:

```java
  private static final Object PENDING_KEY = new Object();

  @SuppressWarnings("unchecked")
  private List<Long> pendingIdsForCurrentTransaction() {
    List<Long> pending = (List<Long>) TransactionSynchronizationManager.getResource(PENDING_KEY);
    if (pending == null) {
      List<Long> ids = new ArrayList<>();
      TransactionSynchronizationManager.bindResource(PENDING_KEY, ids);
      TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
        @Override
        public void afterCommit() {
          dispatcher.dispatch(List.copyOf(ids));
        }

        @Override
        public void afterCompletion(int status) {
          TransactionSynchronizationManager.unbindResourceIfPossible(PENDING_KEY);
        }
      });
      pending = ids;
    }
    return pending;
  }
```

(imports: `java.util.ArrayList`, `java.util.List`, `org.springframework.transaction.support.TransactionSynchronization`)

Make `OutboxRelay.relay` non-final, as it already is, so the unit test can subclass it.

- [ ] **Step 4: Wire the dispatcher**

In `MessagingAutoConfiguration`, add the bean and update the `outbox` bean:

```java
  @Bean
  public OutboxDispatcher outboxDispatcher(OutboxRelay outboxRelay, MessagingProperties props) {
    return new OutboxDispatcher(outboxRelay, props.outbox().publisherThreads(), props.outbox().publisherQueueCapacity());
  }

  @Bean
  public Outbox outbox(OutboxRepository outboxRepository, TraceContextCodec traceContextCodec,
      OutboxDispatcher outboxDispatcher) {
    return new Outbox(outboxRepository, traceContextCodec, Clock.systemUTC(), outboxDispatcher);
  }
```

- [ ] **Step 5: Run the tests**

Run: `./mvnw -B -q test -Dtest='OutboxDispatchTest,OutboxDispatcherTest'` → 3 PASS. Full suite: `./mvnw -B -q test` → all PASS.

- [ ] **Step 6: Commit**

```bash
git add libs/java/messaging
git commit -m "feat(messaging-java): publish outbox rows asynchronously after commit"
```

---

### Task 8: Sweeper and purge

**Files:**
- Create: `support/PeriodicTask.java`, `outbox/OutboxSweeper.java`, `outbox/OutboxPurger.java`
- Modify: `outbox/OutboxRepository.java` (`lockSweepBatch`, `purgeSentBefore`), `outbox/OutboxRelay.java` (`sweep`), `MessagingAutoConfiguration.java`
- Test: `outbox/OutboxSweepTest.java`

**Interfaces:**
- Produces:
  - `PeriodicTask(String name, Duration interval, Runnable action)`, implementing `SmartLifecycle`. It runs `action` with a fixed delay starting one interval after `start()`, logs and swallows exceptions, and runs on its own single daemon thread.
  - `OutboxRepository.lockSweepBatch(Instant createdBefore, int limit)` → `List<OutboxRow>`, using `SKIP LOCKED`, oldest first.
  - `OutboxRepository.purgeSentBefore(Instant cutoff, int limit)` → `int`, the number of rows deleted.
  - `OutboxRelay.sweep(Duration gracePeriod, int batchSize)` → `int`, the number sent.
  - `OutboxSweeper(OutboxRelay, MessagingProperties.Outbox)` extends `PeriodicTask`, and so does `OutboxPurger(OutboxRepository, MessagingProperties.Outbox, Clock)`.

- [ ] **Step 1: Write the failing test**

`outbox/OutboxSweepTest.java`:

```java
package com.bograh.streaming.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import com.google.protobuf.StringValue;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(classes = TestApplication.class, properties = "streaming.messaging.outbox.sweep-interval=1h")
class OutboxSweepTest {

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @Autowired OutboxRepository repository;
  @Autowired OutboxRelay relay;
  @Autowired DataSource dataSource;
  JdbcClient jdbc;

  @BeforeEach
  void clean() {
    jdbc = JdbcClient.create(dataSource);
    jdbc.sql("delete from outbox_events").update();
  }

  /** Simulates a crash between commit and publish: a committed row that nobody dispatched. */
  private long strandedRow(String topic, Duration age) {
    long id = repository.insert(UUID.randomUUID(), topic, "k", "google.protobuf.StringValue",
        StringValue.of("v").toByteArray(), Instant.now(), null, null);
    jdbc.sql("update outbox_events set created_at = now() - make_interval(secs => ?) where id = ?")
        .params(age.toSeconds(), id).update();
    return id;
  }

  @Test
  void sweepPublishesStrandedRowsOlderThanGracePeriod() {
    String topic = "t.sweep." + UUID.randomUUID();
    strandedRow(topic, Duration.ofSeconds(60));
    strandedRow(topic, Duration.ofSeconds(1)); // younger than grace: left for the immediate publisher

    assertThat(relay.sweep(Duration.ofSeconds(10), 100)).isEqualTo(1);
    assertThat(OutboxRelayTest.readAll(topic, 1)).hasSize(1);
  }

  @Test
  void concurrentSweepsNeverPublishARowTwice() {
    String topic = "t.sweep." + UUID.randomUUID();
    for (int i = 0; i < 50; i++) strandedRow(topic, Duration.ofSeconds(60));

    var a = CompletableFuture.supplyAsync(() -> relay.sweep(Duration.ofSeconds(10), 10));
    var b = CompletableFuture.supplyAsync(() -> relay.sweep(Duration.ofSeconds(10), 10));
    int sent = a.join() + b.join();
    while (sent < 50) sent += relay.sweep(Duration.ofSeconds(10), 10);

    assertThat(sent).isEqualTo(50);
    assertThat(OutboxRelayTest.readAll(topic, 50)).hasSize(50);
  }

  @Test
  void purgeRemovesOnlyOldSentRows() {
    String topic = "t.purge." + UUID.randomUUID();
    long oldSent = strandedRow(topic, Duration.ofDays(5));
    long recentSent = strandedRow(topic, Duration.ofDays(5));
    long unsent = strandedRow(topic, Duration.ofDays(5));
    jdbc.sql("update outbox_events set sent_at = now() - interval '4 days' where id = ?").param(oldSent).update();
    jdbc.sql("update outbox_events set sent_at = now() - interval '1 day' where id = ?").param(recentSent).update();

    int purged = repository.purgeSentBefore(Instant.now().minus(Duration.ofDays(3)), 1000);

    assertThat(purged).isEqualTo(1);
    assertThat(jdbc.sql("select id from outbox_events order by id").query(Long.class).list())
        .containsExactly(recentSent, unsent);
  }
}
```

Run: `./mvnw -B -q test -Dtest=OutboxSweepTest` → compilation FAIL.

- [ ] **Step 2: Repository methods**

Add to `OutboxRepository`:

```java
  /** The oldest unsent rows created before the cutoff, skipping rows locked elsewhere (ADR-0081). */
  public java.util.List<OutboxRow> lockSweepBatch(Instant createdBefore, int limit) {
    return jdbc.sql("""
            select * from outbox_events
            where sent_at is null and created_at < :cutoff
            order by created_at
            limit :limit
            for update skip locked""")
        .param("cutoff", Timestamp.from(createdBefore))
        .param("limit", limit)
        .query(ROW)
        .list();
  }

  /** Deletes up to {@code limit} sent rows older than the cutoff; unsent rows are never purged (ADR-0084). */
  public int purgeSentBefore(Instant cutoff, int limit) {
    return jdbc.sql("""
            delete from outbox_events
            where id in (select id from outbox_events
                         where sent_at is not null and sent_at < :cutoff
                         limit :limit)""")
        .param("cutoff", Timestamp.from(cutoff))
        .param("limit", limit)
        .update();
  }
```

- [ ] **Step 3: `OutboxRelay.sweep`**

```java
  /** One sweep: publish up to {@code batchSize} unsent rows older than the grace period. */
  public int sweep(java.time.Duration gracePeriod, int batchSize) {
    Integer sent = tx.execute(status ->
        publishAndMark(repository.lockSweepBatch(clock.instant().minus(gracePeriod), batchSize)));
    return sent == null ? 0 : sent;
  }
```

- [ ] **Step 4: `PeriodicTask`, `OutboxSweeper`, `OutboxPurger`**

```java
package com.bograh.streaming.messaging.support;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/** Runs an action at a fixed delay on its own daemon thread while the application runs. */
public class PeriodicTask implements SmartLifecycle {

  private static final Logger log = LoggerFactory.getLogger(PeriodicTask.class);

  private final String name;
  private final Duration interval;
  private final Runnable action;
  private volatile ScheduledExecutorService scheduler;

  public PeriodicTask(String name, Duration interval, Runnable action) {
    this.name = name;
    this.interval = interval;
    this.action = action;
  }

  @Override
  public void start() {
    scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
      Thread t = new Thread(r, name);
      t.setDaemon(true);
      return t;
    });
    scheduler.scheduleWithFixedDelay(() -> {
      try {
        action.run();
      } catch (RuntimeException e) {
        log.warn("{} failed; will retry next interval", name, e);
      }
    }, interval.toMillis(), interval.toMillis(), TimeUnit.MILLISECONDS);
  }

  @Override
  public void stop() {
    ScheduledExecutorService s = scheduler;
    scheduler = null;
    if (s != null) s.shutdownNow();
  }

  @Override
  public boolean isRunning() {
    return scheduler != null;
  }
}
```

```java
package com.bograh.streaming.messaging.outbox;

import com.bograh.streaming.messaging.MessagingProperties;
import com.bograh.streaming.messaging.support.PeriodicTask;

/** Backstop that publishes rows the immediate dispatch missed (ADR-0034, ADR-0081). */
public class OutboxSweeper extends PeriodicTask {
  public OutboxSweeper(OutboxRelay relay, MessagingProperties.Outbox config) {
    super("outbox-sweeper", config.sweepInterval(), () -> {
      // Drain: keep sweeping while full batches come back.
      while (relay.sweep(config.gracePeriod(), config.batchSize()) == config.batchSize()) { }
    });
  }
}
```

```java
package com.bograh.streaming.messaging.outbox;

import com.bograh.streaming.messaging.MessagingProperties;
import com.bograh.streaming.messaging.support.PeriodicTask;
import java.time.Clock;

/** Deletes sent rows older than the retention period, in batches (ADR-0084). */
public class OutboxPurger extends PeriodicTask {
  private static final int BATCH = 1000;

  public OutboxPurger(OutboxRepository repository, MessagingProperties.Outbox config, Clock clock) {
    super("outbox-purger", config.purgeInterval(), () -> {
      while (repository.purgeSentBefore(clock.instant().minus(config.retention()), BATCH) == BATCH) { }
    });
  }
}
```

- [ ] **Step 5: Wire them**

```java
  @Bean
  public OutboxSweeper outboxSweeper(OutboxRelay outboxRelay, MessagingProperties props) {
    return new OutboxSweeper(outboxRelay, props.outbox());
  }

  @Bean
  public OutboxPurger outboxPurger(OutboxRepository outboxRepository, MessagingProperties props) {
    return new OutboxPurger(outboxRepository, props.outbox(), Clock.systemUTC());
  }
```

- [ ] **Step 6: Run the tests**

Run: `./mvnw -B -q test -Dtest=OutboxSweepTest` → 3 PASS. Full suite → all PASS.

- [ ] **Step 7: Commit**

```bash
git add libs/java/messaging
git commit -m "feat(messaging-java): skip-locked outbox sweeper and retention purge"
```

---

### Task 9: Inbox and its purge

**Files:**
- Create: `inbox/Inbox.java`, `inbox/InboxPurger.java`
- Modify: `MessagingAutoConfiguration.java`
- Test: `inbox/InboxTest.java`

**Interfaces:**
- Produces:
  - `Inbox(JdbcClient)` with `boolean firstDelivery(String consumerGroup, UUID eventId)`. It requires an active transaction and returns `true` if the effect should run, `false` for a duplicate.
  - `int purgeBefore(Instant cutoff, int limit)`.
  - `InboxPurger(Inbox, MessagingProperties.Inbox, Clock)` extends `PeriodicTask`.
  - Beans `inbox` and `inboxPurger`.

- [ ] **Step 1: Write the failing test**

```java
package com.bograh.streaming.messaging.inbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(classes = TestApplication.class)
class InboxTest {

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @Autowired Inbox inbox;
  @Autowired TransactionTemplate tx;
  @Autowired DataSource dataSource;
  JdbcClient jdbc;

  @BeforeEach
  void clean() {
    jdbc = JdbcClient.create(dataSource);
    jdbc.sql("delete from processed_events").update();
  }

  @Test
  void secondDeliveryOfSameEventIsDetected() {
    UUID id = UUID.randomUUID();
    assertThat(tx.execute(s -> inbox.firstDelivery("notification", id))).isTrue();
    assertThat(tx.execute(s -> inbox.firstDelivery("notification", id))).isFalse();
  }

  @Test
  void groupsAreIndependent() {
    UUID id = UUID.randomUUID();
    assertThat(tx.execute(s -> inbox.firstDelivery("group-a", id))).isTrue();
    assertThat(tx.execute(s -> inbox.firstDelivery("group-b", id))).isTrue();
  }

  @Test
  void rolledBackEffectDoesNotRecordTheEvent() {
    UUID id = UUID.randomUUID();
    tx.executeWithoutResult(s -> {
      inbox.firstDelivery("notification", id);
      s.setRollbackOnly(); // the effect failed, so the event must be processed again
    });
    assertThat(tx.execute(s -> inbox.firstDelivery("notification", id))).isTrue();
  }

  @Test
  void requiresATransaction() {
    assertThatThrownBy(() -> inbox.firstDelivery("notification", UUID.randomUUID()))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void purgeRemovesOnlyOldEntries() {
    UUID old = UUID.randomUUID();
    UUID recent = UUID.randomUUID();
    tx.executeWithoutResult(s -> { inbox.firstDelivery("g", old); inbox.firstDelivery("g", recent); });
    jdbc.sql("update processed_events set processed_at = now() - interval '40 days' where event_id = ?")
        .param(old).update();

    assertThat(inbox.purgeBefore(Instant.now().minus(Duration.ofDays(35)), 1000)).isEqualTo(1);
    assertThat(jdbc.sql("select event_id from processed_events").query(UUID.class).list()).containsExactly(recent);
  }
}
```

Run: `./mvnw -B -q test -Dtest=InboxTest` → compilation FAIL.

- [ ] **Step 2: Implement**

```java
package com.bograh.streaming.messaging.inbox;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Deduplicates database side effects per consumer group (ADR-0035, ADR-0085). */
public class Inbox {

  private final JdbcClient jdbc;

  public Inbox(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  /**
   * Records the event in the caller's transaction. Returns {@code true} the first time, so the
   * effect should run; {@code false} for a duplicate delivery.
   */
  public boolean firstDelivery(String consumerGroup, UUID eventId) {
    if (!TransactionSynchronizationManager.isActualTransactionActive()) {
      throw new IllegalStateException("Inbox.firstDelivery must run in the same transaction as the effect");
    }
    return jdbc.sql("""
            insert into processed_events (consumer_group, event_id) values (?, ?)
            on conflict do nothing""")
        .params(consumerGroup, eventId)
        .update() == 1;
  }

  public int purgeBefore(Instant cutoff, int limit) {
    return jdbc.sql("""
            delete from processed_events
            where (consumer_group, event_id) in (
              select consumer_group, event_id from processed_events
              where processed_at < :cutoff limit :limit)""")
        .param("cutoff", Timestamp.from(cutoff))
        .param("limit", limit)
        .update();
  }
}
```

```java
package com.bograh.streaming.messaging.inbox;

import com.bograh.streaming.messaging.MessagingProperties;
import com.bograh.streaming.messaging.support.PeriodicTask;
import java.time.Clock;

/** Deletes inbox entries older than the retention period, which must exceed DLT retention (ADR-0085). */
public class InboxPurger extends PeriodicTask {
  private static final int BATCH = 1000;

  public InboxPurger(Inbox inbox, MessagingProperties.Inbox config, Clock clock) {
    super("inbox-purger", config.purgeInterval(), () -> {
      while (inbox.purgeBefore(clock.instant().minus(config.retention()), BATCH) == BATCH) { }
    });
  }
}
```

Wire:

```java
  @Bean
  @DependsOn("messagingSchemaMigrator")
  public Inbox inbox(DataSource dataSource) {
    return new Inbox(JdbcClient.create(dataSource));
  }

  @Bean
  public InboxPurger inboxPurger(Inbox inbox, MessagingProperties props) {
    return new InboxPurger(inbox, props.inbox(), Clock.systemUTC());
  }
```

- [ ] **Step 3: Run the tests** → 5 PASS; full suite → all PASS.

- [ ] **Step 4: Commit**

```bash
git add libs/java/messaging
git commit -m "feat(messaging-java): inbox deduplication with retention purge"
```

---

### Task 10: Consumer error handling — classify, retry, dead-letter per group

**Files:**
- Create: `consumer/MessagingErrorHandlers.java`
- Modify: `MessagingAutoConfiguration.java` (`CommonErrorHandler` bean)
- Test: `consumer/ErrorHandlingTest.java`

**Interfaces:**
- Consumes: `DeadLetterTopics`, `PermanentEventException`, `MessagingProperties.Consumer`, `messagingKafkaTemplate`.
- Produces:
  - `MessagingErrorHandlers.create(KafkaTemplate<String, byte[]> template, MessagingProperties.Consumer config)` → `DefaultErrorHandler`:
    - backoff is `ExponentialBackOff(initial, multiplier)` with `maxInterval`, `jitter`, and `maxAttempts = config.maxAttempts() - 1` (retries after the first attempt);
    - not retryable: `PermanentEventException` and `com.google.protobuf.InvalidProtocolBufferException`, in addition to Spring Kafka's default fatal exceptions;
    - a back-off function returns `FixedBackOff(1000, UNLIMITED_ATTEMPTS)` when the cause chain contains Resilience4j's `CallNotPermittedException`, so it never goes to the DLT (Task 11 relies on this);
    - the recoverer is a `DeadLetterPublishingRecoverer` whose destination is `TopicPartition(DeadLetterTopics.dlt(DeadLetterTopics.originalTopic(record.topic(), group), group), -1)`, with `group = KafkaUtils.getConsumerGroupId()`.
  - A `CommonErrorHandler` bean named `messagingErrorHandler`, which Boot applies to the auto-configured listener container factory.

- [ ] **Step 1: Write the failing test**

`consumer/ErrorHandlingTest.java`:

```java
package com.bograh.streaming.messaging.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.outbox.OutboxRelayTest;
import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(classes = TestApplication.class, properties = {
    "streaming.messaging.outbox.sweep-interval=1h",
    "streaming.messaging.consumer.initial-interval=50ms",
    "streaming.messaging.consumer.max-interval=200ms",
    "streaming.messaging.consumer.jitter=10ms"})
@Import(ErrorHandlingTest.Listeners.class)
class ErrorHandlingTest {

  static final String GROUP = "eh-group";
  static final String TOPIC = "t.errors.v1";
  /** Behaviour per record key: "permanent", "transient", "flaky2" (fails twice, then succeeds), "ok". */
  static final ConcurrentHashMap<String, AtomicInteger> ATTEMPTS = new ConcurrentHashMap<>();

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @TestConfiguration
  static class Listeners {
    @KafkaListener(id = "eh-listener", groupId = GROUP,
        topics = {TOPIC, TOPIC + "." + GROUP + ".redrive"})
    void onMessage(ConsumerRecord<String, byte[]> record) {
      String key = record.key();
      int attempt = ATTEMPTS.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
      if (key.startsWith("permanent")) throw new PermanentEventException("bad payload");
      if (key.startsWith("transient")) throw new IllegalStateException("db timeout");
      if (key.startsWith("flaky2") && attempt <= 2) throw new IllegalStateException("blip");
    }
  }

  @Autowired KafkaTemplate<String, byte[]> messagingKafkaTemplate;

  private void send(String topic, String key) {
    messagingKafkaTemplate.send(topic, key, new byte[] {1}).join();
  }

  private static ConsumerRecord<String, byte[]> onlyDltRecordFor(String key) {
    return OutboxRelayTest.readAll(TOPIC + "." + GROUP + ".dlt", 10).stream()
        .filter(r -> key.equals(r.key())).findFirst().orElseThrow();
  }

  private static void awaitAttempts(String key, int n) throws InterruptedException {
    long deadline = System.currentTimeMillis() + 20_000;
    while (System.currentTimeMillis() < deadline) {
      AtomicInteger a = ATTEMPTS.get(key);
      if (a != null && a.get() >= n) return;
      Thread.sleep(50);
    }
    throw new AssertionError(key + " did not reach " + n + " attempts: " + ATTEMPTS.get(key));
  }

  @Test
  void permanentFailureGoesStraightToGroupDlt() throws Exception {
    send(TOPIC, "permanent-1");
    awaitAttempts("permanent-1", 1);

    var dlt = onlyDltRecordFor("permanent-1");
    assertThat(dlt.headers().lastHeader("kafka_dlt-original-topic")).isNotNull();
    Thread.sleep(500);
    assertThat(ATTEMPTS.get("permanent-1").get()).isEqualTo(1);
  }

  @Test
  void transientFailureIsRetriedFiveTimesThenDeadLettered() throws Exception {
    send(TOPIC, "transient-1");
    awaitAttempts("transient-1", 5);

    assertThat(onlyDltRecordFor("transient-1").key()).isEqualTo("transient-1");
    Thread.sleep(500);
    assertThat(ATTEMPTS.get("transient-1").get()).isEqualTo(5);
  }

  @Test
  void recoveringRecordIsNotDeadLettered() throws Exception {
    send(TOPIC, "flaky2-1");
    awaitAttempts("flaky2-1", 3);
    Thread.sleep(1000);

    assertThat(OutboxRelayTest.readAll(TOPIC + "." + GROUP + ".dlt", 10))
        .noneMatch(r -> "flaky2-1".equals(r.key()));
  }

  @Test
  void failureFromRedriveTopicGoesToOriginalTopicsDlt() throws Exception {
    send(TOPIC + "." + GROUP + ".redrive", "permanent-redrive");
    awaitAttempts("permanent-redrive", 1);

    assertThat(onlyDltRecordFor("permanent-redrive")).isNotNull();
    assertThat(OutboxRelayTest.readAll(TOPIC + "." + GROUP + ".redrive." + GROUP + ".dlt", 1)).isEmpty();
  }
}
```

(The test Kafka container auto-creates topics, so DLT topics need no manifest here. In the compose stack they must be in `topics.conf`; each service's phase adds them.)

Run: `./mvnw -B -q test -Dtest=ErrorHandlingTest` → FAIL. Without the library's handler, Boot's default handler retries 10 times with no DLT, so `onlyDltRecordFor` throws.

- [ ] **Step 2: Implement `MessagingErrorHandlers`**

```java
package com.bograh.streaming.messaging.consumer;

import com.bograh.streaming.messaging.MessagingProperties;
import com.google.protobuf.InvalidProtocolBufferException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;

/** Builds the consumer error handler that implements ADR-0036, ADR-0055 and ADR-0056. */
public final class MessagingErrorHandlers {

  private MessagingErrorHandlers() {}

  public static DefaultErrorHandler create(KafkaTemplate<String, byte[]> template, MessagingProperties.Consumer config) {
    DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template, (record, ex) -> {
      String group = KafkaUtils.getConsumerGroupId();
      if (group == null) {
        throw new IllegalStateException("No consumer group on the listener thread; cannot name the DLT");
      }
      return new TopicPartition(DeadLetterTopics.dlt(DeadLetterTopics.originalTopic(record.topic(), group), group), -1);
    });

    ExponentialBackOff backOff = new ExponentialBackOff(config.initialInterval().toMillis(), config.multiplier());
    backOff.setMaxInterval(config.maxInterval().toMillis());
    backOff.setJitter(config.jitter().toMillis());
    backOff.setMaxAttempts(config.maxAttempts() - 1); // retries after the first delivery

    DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
    handler.addNotRetryableExceptions(PermanentEventException.class, InvalidProtocolBufferException.class);
    // Open breaker: partitions are paused (Task 11); keep retrying, never dead-letter.
    handler.setBackOffFunction((record, ex) ->
        causedBy(ex, CallNotPermittedException.class) ? new FixedBackOff(1000L, FixedBackOff.UNLIMITED_ATTEMPTS) : null);
    return handler;
  }

  static boolean causedBy(Throwable ex, Class<? extends Throwable> type) {
    for (Throwable t = ex; t != null; t = t.getCause()) {
      if (type.isInstance(t)) return true;
    }
    return false;
  }
}
```

Wire it:

```java
  @Bean
  @ConditionalOnMissingBean(CommonErrorHandler.class)
  public CommonErrorHandler messagingErrorHandler(KafkaTemplate<String, byte[]> messagingKafkaTemplate,
      MessagingProperties props) {
    return MessagingErrorHandlers.create(messagingKafkaTemplate, props.consumer());
  }
```

(imports: `org.springframework.kafka.listener.CommonErrorHandler`, `org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean`. In Boot 4 that annotation's package is unchanged.)

- [ ] **Step 3: Run the tests**

Run: `./mvnw -B -q test -Dtest=ErrorHandlingTest` → 4 PASS. Full suite → all PASS.
If `transientFailureIsRetriedFiveTimesThenDeadLettered` sees 4 or 6 attempts, check `setMaxAttempts`. Spring documents it as "maximum number of retries excluding the original invocation", so 4 retries give 5 deliveries.

- [ ] **Step 4: Commit**

```bash
git add libs/java/messaging
git commit -m "feat(messaging-java): classified retries and per-group dead-letter topics"
```

---

### Task 11: Pausing partitions on an open circuit breaker

**Files:**
- Create: `consumer/MessagingCircuitBreakers.java`, `consumer/CircuitBreakerPartitionPauser.java`
- Test: `consumer/CircuitBreakerPauseTest.java`

**Interfaces:**
- Consumes: Task 10's `CallNotPermittedException` back-off function.
- Produces:
  - `MessagingCircuitBreakers.defaultConfig()` → `CircuitBreakerConfig` with the ADR-0086 values.
  - `CircuitBreakerPartitionPauser.bind(CircuitBreaker breaker, KafkaListenerEndpointRegistry registry, String... listenerIds)`. On a transition to `OPEN` or `FORCED_OPEN` it pauses those listener containers; on a transition to `HALF_OPEN` or `CLOSED` it resumes them.

- [ ] **Step 1: Write the failing test**

```java
package com.bograh.streaming.messaging.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.outbox.OutboxRelayTest;
import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(classes = TestApplication.class, properties = "streaming.messaging.outbox.sweep-interval=1h")
@Import(CircuitBreakerPauseTest.Setup.class)
class CircuitBreakerPauseTest {

  static final String TOPIC = "t.breaker.v1";
  static final String GROUP = "cb-group";
  static final AtomicInteger HANDLED = new AtomicInteger();

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @TestConfiguration
  static class Setup {
    @Bean
    CircuitBreaker downstream() {
      return CircuitBreaker.of("downstream", CircuitBreakerConfig.from(MessagingCircuitBreakers.defaultConfig())
          .waitDurationInOpenState(Duration.ofSeconds(2))
          .build());
    }

    @KafkaListener(id = "cb-listener", groupId = GROUP, topics = TOPIC)
    void onMessage(ConsumerRecord<String, byte[]> record, CircuitBreaker downstream) {
      downstream.executeRunnable(HANDLED::incrementAndGet);
    }
  }

  @Autowired CircuitBreaker downstream;
  @Autowired KafkaListenerEndpointRegistry registry;
  @Autowired KafkaTemplate<String, byte[]> messagingKafkaTemplate;

  @Test
  void openBreakerPausesConsumptionWithoutDeadLetteringThenResumes() throws Exception {
    CircuitBreakerPartitionPauser.bind(downstream, registry, "cb-listener");
    var container = registry.getListenerContainer("cb-listener");

    downstream.transitionToOpenState();
    awaitTrue(container::isPauseRequested);

    messagingKafkaTemplate.send(TOPIC, "k-1", new byte[] {1}).join();
    Thread.sleep(1500);
    assertThat(HANDLED.get()).isZero();

    downstream.transitionToHalfOpenState();
    awaitTrue(() -> HANDLED.get() == 1);
    assertThat(container.isPauseRequested()).isFalse();
    assertThat(OutboxRelayTest.readAll(TOPIC + "." + GROUP + ".dlt", 1)).isEmpty();
  }

  @Test
  void defaultsMatchAdr0086() {
    CircuitBreakerConfig c = MessagingCircuitBreakers.defaultConfig();
    assertThat(c.getFailureRateThreshold()).isEqualTo(50f);
    assertThat(c.getSlidingWindowSize()).isEqualTo(20);
    assertThat(c.getMinimumNumberOfCalls()).isEqualTo(10);
    assertThat(c.getSlowCallDurationThreshold()).isEqualTo(Duration.ofSeconds(5));
    assertThat(c.getPermittedNumberOfCallsInHalfOpenState()).isEqualTo(3);
  }

  private static void awaitTrue(java.util.function.BooleanSupplier condition) throws InterruptedException {
    long deadline = System.currentTimeMillis() + 15_000;
    while (!condition.getAsBoolean()) {
      if (System.currentTimeMillis() > deadline) throw new AssertionError("condition not met");
      Thread.sleep(50);
    }
  }
}
```

(If Spring Kafka does not resolve a `CircuitBreaker` bean as an extra listener method argument, inject it into the `Setup` class through a field and call it from the method.)

Run: `./mvnw -B -q test -Dtest=CircuitBreakerPauseTest` → compilation FAIL.

- [ ] **Step 2: Implement**

```java
package com.bograh.streaming.messaging.consumer;

import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import java.time.Duration;

/** Default circuit-breaker settings for consumer dependencies (ADR-0086). */
public final class MessagingCircuitBreakers {

  private MessagingCircuitBreakers() {}

  public static CircuitBreakerConfig defaultConfig() {
    return CircuitBreakerConfig.custom()
        .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
        .slidingWindowSize(20)
        .minimumNumberOfCalls(10)
        .failureRateThreshold(50f)
        .slowCallDurationThreshold(Duration.ofSeconds(5))
        .slowCallRateThreshold(50f)
        .waitDurationInOpenState(Duration.ofSeconds(30))
        .permittedNumberOfCallsInHalfOpenState(3)
        .automaticTransitionFromOpenToHalfOpenEnabled(true)
        .build();
  }
}
```

```java
package com.bograh.streaming.messaging.consumer;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

/** Pauses listener containers while a dependency's breaker is open (ADR-0036). */
public final class CircuitBreakerPartitionPauser {

  private CircuitBreakerPartitionPauser() {}

  public static void bind(CircuitBreaker breaker, KafkaListenerEndpointRegistry registry, String... listenerIds) {
    breaker.getEventPublisher().onStateTransition(event -> {
      CircuitBreaker.State to = event.getStateTransition().getToState();
      boolean pause = to == CircuitBreaker.State.OPEN || to == CircuitBreaker.State.FORCED_OPEN;
      boolean resume = to == CircuitBreaker.State.HALF_OPEN || to == CircuitBreaker.State.CLOSED;
      for (String id : listenerIds) {
        MessageListenerContainer container = registry.getListenerContainer(id);
        if (container == null) continue;
        if (pause) container.pause();
        else if (resume) container.resume();
      }
    });
  }
}
```

- [ ] **Step 3: Run the tests** → 2 PASS; full suite → all PASS.

- [ ] **Step 4: Commit**

```bash
git add libs/java/messaging
git commit -m "feat(messaging-java): pause listener containers while a circuit breaker is open"
```

---

### Task 12: Usage README and CI workflow

**Files:**
- Create: `libs/java/messaging/README.md`
- Create: `.github/workflows/libs-java-messaging.yml`

- [ ] **Step 1: README**

`libs/java/messaging/README.md`:

````markdown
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
| Immediate async publish after commit; sweeper backstop; 3-day purge | automatic | ADR-0081, 0084 |
| Record headers (`event-id`, `event-type`, `occurred-at`, `producer`, `traceparent`) | automatic; read with `EventMetadata.from(record)` | ADR-0076, 0068 |
| Idempotent DB side effects | `if (inbox.firstDelivery(group, metadata.eventId())) { …effect… }` in one transaction | ADR-0035, 0085 |
| Retries → `<topic>.<group>.dlt` | automatic for `@KafkaListener`s on Boot's container factory; throw `PermanentEventException` for permanent failures | ADR-0036, 0055 |
| Redrive | also listen on `DeadLetterTopics.redrive(topic, group)` | ADR-0056 |
| Pause on open breaker | `CircuitBreakerPartitionPauser.bind(breaker, registry, listenerId)`; build breakers from `MessagingCircuitBreakers.defaultConfig()` | ADR-0036, 0086 |

## Required configuration

```yaml
spring:
  application.name: video            # becomes the `producer` header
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

## Schema

The library migrates its own tables (`outbox_events`, `processed_events`) from
`classpath:db/messaging-migration`, tracking them in `flyway_schema_history_messaging` (ADR-0087).
Keep service migrations in `db/migration`.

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
````

- [ ] **Step 2: CI workflow**

`.github/workflows/libs-java-messaging.yml`:

```yaml
name: libs-java-messaging
on:
  push:
    branches: [main]
    paths: ["libs/java/messaging/**", ".github/workflows/libs-java-messaging.yml", ".github/actions/**"]
  pull_request:
    paths: ["libs/java/messaging/**", ".github/workflows/libs-java-messaging.yml", ".github/actions/**"]

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    timeout-minutes: 20
    steps:
      - uses: actions/checkout@v5
      - uses: ./.github/actions/setup-java25
      - run: ./mvnw -B verify
        working-directory: libs/java/messaging
```

Run: `docker run --rm -v "$PWD:/repo" -w /repo rhysd/actionlint:latest -color` → exit 0.

- [ ] **Step 3: Full verification**

Run: `cd libs/java/messaging && ./mvnw -B verify`
Expected: BUILD SUCCESS. All tests pass, and the output is clean apart from Testcontainers' and Kafka's normal INFO logging.

- [ ] **Step 4: Commit**

```bash
git add libs/java/messaging/README.md .github/workflows/libs-java-messaging.yml
git commit -m "docs(messaging-java): usage guide and CI workflow"
```
