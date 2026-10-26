# Phase 1b — Video service Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the Video service (spec `docs/superpowers/specs/2026-10-23-phase-1-video-pipeline-design.md` §4): the upload API, the lifecycle, the result and cleanup consumers, the sweepers and storage, all publishing through the transactional outbox.

**Architecture:**
* `video/` is a Spring Boot 4.1.2 web MVC application on Java 25.
* It stores videos in its own Postgres database (`videos` table, Flyway) and talks to SeaweedFS through the AWS SDK v2 S3 client behind a Resilience4j breaker.
* Every state change bumps `version` and writes, in the same transaction, the event and the full state record (`video.video-state.v1`) through the `messaging` library's outbox.
* Media Processing results come in on group `video`, and Video's own `VideoDeleted` on group `video-upload-cleanup`.

**Tech Stack:**
* Spring Boot 4.1.2 (webmvc, validation, actuator, jdbc/`JdbcClient`, flyway, kafka, opentelemetry) and Jackson 3 (`tools.jackson.*`).
* AWS SDK for Java 2.57.3 (`s3`) and Resilience4j 2.4.0.
* `com.bograh.streaming:messaging` and `com.bograh.streaming:contracts` 0.1.0-SNAPSHOT.
* Testcontainers 2 (Postgres 18.6, Kafka 4.4.0, SeaweedFS 4.48) and Awaitility.

## Global Constraints

* Java 25, Spring Boot **4.1.2** (`spring-boot-starter-parent`), Maven wrapper copied from `libs/java/messaging` (Maven 3.10.0).
* Package root `com.bograh.streaming.video`. Artifact `com.bograh.streaming:video:0.1.0-SNAPSHOT`, final jar name `video.jar`.
* AWS SDK BOM `software.amazon.awssdk:bom:2.57.3`. S3 clients use path-style addressing and checksum calculation and validation `WHEN_REQUIRED` (spike findings, `spikes/seaweedfs/FINDINGS.md`).
* Pre-signing uses a **separate public endpoint** (`streaming.storage.public-endpoint`) so URLs are signed for the host the client uses. Server-side calls use `streaming.storage.endpoint`.
* Buckets: `uploads` (source objects, key `{videoId}/source`) and `media` (written by Media Processing; Video only reads keys).
* Upload limits (ADR-0101): max 2 GiB, part 64 MiB, at most 32 parts, pre-signed URLs valid 1 h, orphan expiry after 24 h, swept every 15 min.
* Watchdog (ADR-0095): PROCESSING longer than 2 h becomes FAILED with `TIMED_OUT`; runs every 1 min.
* Sweepers claim rows with `FOR UPDATE SKIP LOCKED` in batches of 100.
* States (ADR-0097): `AWAITING_UPLOAD, PROCESSING, READY, FAILED, EXPIRED, DELETED`.
* Identity headers (provisional, spec §4.2): `X-User-Id`, `X-User-Roles` (comma-separated). Missing user on an authenticated endpoint → 401. Not the owner → 404.
* Errors are RFC 9457 problem details (`application/problem+json`).
* Every change bumps `version` and writes its event **and** the state record in the same transaction (ADR-0034, ADR-0065). A deletion writes `VideoDeleted` and a **tombstone** on `video.video-state.v1`. Creation and expiry write only the state record.
* Topic names (from `deploy/compose/kafka/topics.conf`):
  * produced: `video.video-uploaded.v1`, `video.video-ready.v1`, `video.video-processing-failed.v1`, `video.video-details-changed.v1`, `video.video-deleted.v1`, `video.video-state.v1`;
  * consumed by group `video`: `media-processing.transcoding-completed.v1`, `media-processing.transcoding-failed.v1`, `media-processing.thumbnail-generated.v1`, `media-processing.thumbnail-failed.v1` (and each one's `.video.redrive`);
  * consumed by group `video-upload-cleanup`: `video.video-deleted.v1` (and `.video-upload-cleanup.redrive`).
* Consumers start from the earliest offset (ADR-0107): `spring.kafka.consumer.auto-offset-reset: earliest`.
* S3 breaker: `MessagingCircuitBreakers.defaultConfig()` (ADR-0086). S3 4xx responses are **not** failures. Every S3 call has a 10 s timeout.
* Never stage or commit anything under `.superpowers/`.
* Boot 4 notes:
  * Jackson 3 lives in `tools.jackson.*`: `JsonMapper`, `JsonNode`, `TypeReference`, and its exceptions are unchecked. Use `JsonNode.asString()`, not `asText()`. Jackson annotations stay in `com.fasterxml.jackson.annotation`.
  * `@AutoConfigureMockMvc` is `org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc`.
  * Testcontainers 2 classes are `org.testcontainers.postgresql.PostgreSQLContainer` and `org.testcontainers.kafka.KafkaContainer`.
* `@Nullable` is `org.jspecify.annotations.Nullable`.

### Details this plan fixes (within the spec, no ADR needed)

* **Creation writes the state record:** creating a video writes only the state record, with no event. Spec §4.4 says every change writes the state.
* **Paging:** `limit` defaults to 20.
* **Complete-upload holds the row lock across S3:** `complete-upload` keeps the row locked while it calls S3, which bounds the transaction at about 2 × 10 s. If S3 answers 404 `NoSuchUpload`, an earlier attempt already completed the upload, and the HEAD size check decides.
* **No-op PATCH:** a PATCH that changes nothing does not bump the version.
* **Result edge cases:**
  * A result with an unspecified failure reason maps to `PROCESSING_ERROR`.
  * A `ThumbnailGenerated` for an unknown video is ignored.
  * A `TranscodingCompleted` or `TranscodingFailed` for an unknown video is rejected and counted under status `UNKNOWN`.
* **Orphan sweeper cleans storage before expiring:** it cleans storage, then marks the video EXPIRED, all in the batch transaction. If cleaning fails, the row stays for the next run.
* **CI moves to 1b:** the `video` CI workflow is added in 1b, not 1d, so this PR is tested in CI.
* **Library trace fix:** the library's `TraceContextCodec` learns to use the application's `OpenTelemetry` bean (Task 11), so `traceparent` reaches the outbox under Boot's starter.

### Building and running tests

The service depends on two local SNAPSHOT jars. Install them once (and again after changing them):

```bash
(cd contracts/java && ./mvnw -B -q install -DskipTests)
(cd libs/java/messaging && ./mvnw -B -q install -DskipTests)
```

Run one test class from `video/`: `./mvnw -B -q test -Dtest=ClassName`. Run everything with `./mvnw -B verify`. Docker must be running (Testcontainers).

## File structure

```
video/
  pom.xml, mvnw, mvnw.cmd, .mvn/wrapper/maven-wrapper.properties, Dockerfile, README.md
  src/main/java/com/bograh/streaming/video/
    VideoApplication.java
    config/      ClockConfiguration, VideoProperties
    domain/      VideoStatus, FailureReason, VideoRendition, VideoRecord, StorageKeys, PageCursor,
                 VideoRepository, VideoNotFoundException, InvalidStateException, InvalidCursorException
    events/      Topics, VideoMessages, VideoEventWriter
    storage/     StorageProperties, StorageConfiguration, UploadStorage, PresignedPart, UploadedPart, UploadCleaner
    identity/    CurrentUser, CurrentUserArgumentResolver, UnauthenticatedException, IdentityConfiguration
    service/     UploadService, CreatedUpload, VideoQueryService, VideoPage, VideoCommandService,
                 InvalidRequestException, UploadIncompleteException
    api/         VideoController, ApiExceptionHandler, CreateVideoRequest, CreateVideoResponse,
                 CompleteUploadRequest, UpdateVideoRequest, VideoResponse, PageResponse, PlaybackResponse
    consumer/    ResultOutcome, ResultHandler, ResultsListener, UploadCleanupListener, ConsumerConfiguration
    sweeper/     OrphanSweeper, Watchdog, SweeperConfiguration
  src/main/resources/application.yaml
  src/main/resources/db/migration/V1__videos.sql
  src/test/java/com/bograh/streaming/video/
    testsupport/ Containers, IntegrationTest, KafkaTestSupport, VideoFixtures, ApiClient
    …one test class per task (named in each task)
.github/workflows/video.yml
.dockerignore
```

Each task below lists its exact files.

---

### Task 1: Service skeleton, schema, test containers and CI

**Files:**
- Create: `video/pom.xml`
- Create: `video/mvnw`, `video/mvnw.cmd`, `video/.mvn/wrapper/maven-wrapper.properties` (copied)
- Create: `video/src/main/java/com/bograh/streaming/video/VideoApplication.java`
- Create: `video/src/main/java/com/bograh/streaming/video/config/ClockConfiguration.java`
- Create: `video/src/main/resources/application.yaml`
- Create: `video/src/main/resources/db/migration/V1__videos.sql`
- Create: `video/src/test/java/com/bograh/streaming/video/testsupport/Containers.java`
- Create: `video/src/test/java/com/bograh/streaming/video/testsupport/IntegrationTest.java`
- Test: `video/src/test/java/com/bograh/streaming/video/ApplicationStartsTest.java`
- Create: `.github/workflows/video.yml`

**Interfaces:**
- Produces:
  * `Containers.registerProperties(DynamicPropertyRegistry)`, `Containers.kafka()`, `Containers.s3()` (a test `S3Client`), `Containers.UPLOADS_BUCKET = "uploads"`, `Containers.MEDIA_BUCKET = "media"`;
  * the abstract base class `IntegrationTest`, which every Spring test extends so that all of them share one cached context;
  * a `Clock` bean that ticks in microseconds, the precision of Postgres `timestamptz`.

- [ ] **Step 1: Copy the Maven wrapper**

```bash
mkdir -p video/.mvn/wrapper
cp libs/java/messaging/mvnw libs/java/messaging/mvnw.cmd video/
cp libs/java/messaging/.mvn/wrapper/maven-wrapper.properties video/.mvn/wrapper/
```

- [ ] **Step 2: Write `video/pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>

  <parent>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-parent</artifactId>
    <version>4.1.2</version>
    <relativePath/>
  </parent>

  <groupId>com.bograh.streaming</groupId>
  <artifactId>video</artifactId>
  <version>0.1.0-SNAPSHOT</version>
  <name>video</name>
  <description>Video service: uploads, lifecycle and catalogue (spec 2026-10-23-phase-1, §4)</description>

  <properties>
    <java.version>25</java.version>
    <aws-sdk.version>2.57.3</aws-sdk.version>
    <resilience4j.version>2.4.0</resilience4j.version>
    <streaming.version>0.1.0-SNAPSHOT</streaming.version>
  </properties>

  <dependencyManagement>
    <dependencies>
      <dependency>
        <groupId>software.amazon.awssdk</groupId>
        <artifactId>bom</artifactId>
        <version>${aws-sdk.version}</version>
        <type>pom</type>
        <scope>import</scope>
      </dependency>
    </dependencies>
  </dependencyManagement>

  <dependencies>
    <dependency>
      <groupId>com.bograh.streaming</groupId>
      <artifactId>messaging</artifactId>
      <version>${streaming.version}</version>
    </dependency>
    <dependency>
      <groupId>com.bograh.streaming</groupId>
      <artifactId>contracts</artifactId>
      <version>${streaming.version}</version>
    </dependency>

    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-webmvc</artifactId>
    </dependency>
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-validation</artifactId>
    </dependency>
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-actuator</artifactId>
    </dependency>
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-jdbc</artifactId>
    </dependency>
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-flyway</artifactId>
    </dependency>
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-kafka</artifactId>
    </dependency>
    <dependency>
      <groupId>org.flywaydb</groupId>
      <artifactId>flyway-database-postgresql</artifactId>
    </dependency>
    <dependency>
      <groupId>org.postgresql</groupId>
      <artifactId>postgresql</artifactId>
      <scope>runtime</scope>
    </dependency>
    <dependency>
      <groupId>software.amazon.awssdk</groupId>
      <artifactId>s3</artifactId>
    </dependency>
    <dependency>
      <groupId>io.github.resilience4j</groupId>
      <artifactId>resilience4j-circuitbreaker</artifactId>
      <version>${resilience4j.version}</version>
    </dependency>

    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-test</artifactId>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-webmvc-test</artifactId>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.awaitility</groupId>
      <artifactId>awaitility</artifactId>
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
    <finalName>video</finalName>
    <plugins>
      <plugin>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-maven-plugin</artifactId>
      </plugin>
    </plugins>
  </build>
</project>
```

- [ ] **Step 3: Write the application class and clock**

`video/src/main/java/com/bograh/streaming/video/VideoApplication.java`:

```java
package com.bograh.streaming.video;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class VideoApplication {

  public static void main(String[] args) {
    SpringApplication.run(VideoApplication.class, args);
  }
}
```

`video/src/main/java/com/bograh/streaming/video/config/ClockConfiguration.java`:

```java
package com.bograh.streaming.video.config;

import java.time.Clock;
import java.time.Duration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class ClockConfiguration {

  /** Ticks in microseconds, the precision of Postgres timestamptz, so stored and in-memory instants agree. */
  @Bean
  Clock clock() {
    return Clock.tick(Clock.systemUTC(), Duration.ofNanos(1_000));
  }
}
```

- [ ] **Step 4: Write `application.yaml`**

Local defaults point at the compose stack's host ports (Postgres 5432, Kafka 29092, SeaweedFS 8333). Compose (phase 1d) overrides them with `SPRING_*` and `STREAMING_*` environment variables.

```yaml
spring:
  application:
    name: video
  datasource:
    url: jdbc:postgresql://localhost:5432/video
    username: video
    password: video
  kafka:
    bootstrap-servers: localhost:29092
    consumer:
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.ByteArrayDeserializer
      auto-offset-reset: earliest # ADR-0107
    listener:
      observation-enabled: true # continue traces from the traceparent header (ADR-0068)
  mvc:
    problemdetails:
      enabled: true

server:
  port: 8080

management:
  endpoints:
    web:
      exposure:
        include: health,info
```

- [ ] **Step 5: Write the migration**

`video/src/main/resources/db/migration/V1__videos.sql`:

```sql
-- Video service schema (spec 2026-10-23-phase-1 §4.4). The messaging library adds outbox_events and
-- processed_events itself (ADR-0087).
create table videos (
  id                    uuid primary key,
  owner_id              text             not null,
  title                 text             not null,
  description           text             not null default '',
  status                text             not null,
  version               bigint           not null,
  source_size_bytes     bigint           not null,
  content_type          text             not null,
  multipart_upload_id   text,
  thumbnail_key         text,
  master_playlist_key   text,
  renditions            jsonb            not null default '[]',
  duration_seconds      double precision,
  failure_reason        text,
  failure_detail        text,
  created_at            timestamptz      not null,
  updated_at            timestamptz      not null,
  processing_started_at timestamptz,
  constraint videos_status_check
    check (status in ('AWAITING_UPLOAD', 'PROCESSING', 'READY', 'FAILED', 'EXPIRED', 'DELETED'))
);

-- Public catalogue: READY videos, newest first (keyset on created_at, id).
create index videos_catalogue_idx on videos (status, created_at, id);
-- The owner's list.
create index videos_owner_idx on videos (owner_id, created_at, id);
-- Orphan sweeper (ADR-0101) and watchdog (ADR-0095).
create index videos_awaiting_upload_idx on videos (created_at) where status = 'AWAITING_UPLOAD';
create index videos_processing_idx on videos (processing_started_at) where status = 'PROCESSING';
```

- [ ] **Step 6: Write the shared test containers**

`video/src/test/java/com/bograh/streaming/video/testsupport/Containers.java`:

```java
package com.bograh.streaming.video.testsupport;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.S3Exception;

/** One Postgres, Kafka and SeaweedFS per test JVM, shared by all integration tests. */
public final class Containers {

  public static final String ACCESS_KEY = "devaccesskey";
  public static final String SECRET_KEY = "devsecretkey";
  public static final String UPLOADS_BUCKET = "uploads";
  public static final String MEDIA_BUCKET = "media";

  private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.6-alpine")
      .withDatabaseName("video").withUsername("video").withPassword("video");
  private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");
  private static final GenericContainer<?> SEAWEED =
      new GenericContainer<>(DockerImageName.parse("chrislusf/seaweedfs:4.48"))
          .withCopyFileToContainer(
              MountableFile.forHostPath(Path.of("../deploy/compose/seaweedfs/s3.json")), "/etc/seaweedfs/s3.json")
          .withCommand("server", "-dir=/data", "-s3", "-s3.port=8333",
              "-s3.config=/etc/seaweedfs/s3.json", "-master.volumeSizeLimitMB=128", "-volume.max=100")
          .withExposedPorts(8333)
          .waitingFor(Wait.forHttp("/").forPort(8333)
              .forStatusCodeMatching(code -> code == 200 || code == 403)
              .withStartupTimeout(Duration.ofMinutes(2)));

  private static final S3Client S3;

  static {
    Startables.deepStart(POSTGRES, KAFKA, SEAWEED).join();
    S3 = S3Client.builder()
        .endpointOverride(URI.create(s3Endpoint()))
        .region(Region.US_EAST_1)
        .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY)))
        .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
        .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
        .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
        .build();
    createBucket(UPLOADS_BUCKET);
    createBucket(MEDIA_BUCKET);
  }

  private Containers() {}

  public static KafkaContainer kafka() { return KAFKA; }

  /** A plain S3 client for test setup and assertions. */
  public static S3Client s3() { return S3; }

  public static String s3Endpoint() {
    return "http://" + SEAWEED.getHost() + ":" + SEAWEED.getMappedPort(8333);
  }

  public static void registerProperties(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    registry.add("streaming.storage.endpoint", Containers::s3Endpoint);
    registry.add("streaming.storage.public-endpoint", Containers::s3Endpoint);
    registry.add("streaming.storage.access-key", () -> ACCESS_KEY);
    registry.add("streaming.storage.secret-key", () -> SECRET_KEY);
  }

  /** The S3 gateway answers before the filer and volume are ready for writes, so retry. */
  private static void createBucket(String bucket) {
    RuntimeException last = null;
    for (int i = 0; i < 30; i++) {
      try {
        S3.createBucket(b -> b.bucket(bucket));
        return;
      } catch (S3Exception e) {
        if ("BucketAlreadyOwnedByYou".equals(e.awsErrorDetails().errorCode())) return;
        last = e;
      } catch (RuntimeException e) {
        last = e;
      }
      try {
        Thread.sleep(1000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
    throw new IllegalStateException("Could not create bucket " + bucket, last);
  }
}
```

`video/src/test/java/com/bograh/streaming/video/testsupport/IntegrationTest.java`:

```java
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
    // No telemetry backend in tests.
    "management.tracing.export.enabled=false",
    "management.otlp.metrics.export.enabled=false"})
@AutoConfigureMockMvc
public abstract class IntegrationTest {

  @DynamicPropertySource
  static void containers(DynamicPropertyRegistry registry) {
    Containers.registerProperties(registry);
  }
}
```

- [ ] **Step 7: Write the failing test**

`video/src/test/java/com/bograh/streaming/video/ApplicationStartsTest.java`:

```java
package com.bograh.streaming.video;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.video.testsupport.IntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;

class ApplicationStartsTest extends IntegrationTest {

  @Autowired JdbcClient jdbc;

  @Test
  void serviceAndLibraryTablesExist() {
    var tables = jdbc.sql("""
            select table_name from information_schema.tables
            where table_schema = 'public' order by table_name""")
        .query(String.class).list();

    assertThat(tables).contains("videos", "outbox_events", "processed_events");
  }
}
```

- [ ] **Step 8: Run it and make it pass**

Install the local jars (see "Building and running tests"), then:

Run: `cd video && ./mvnw -B -q test -Dtest=ApplicationStartsTest`
Expected: PASS. If the context fails to start, read the cause. Do not weaken the test.

- [ ] **Step 9: Add the CI workflow**

`.github/workflows/video.yml`:

```yaml
name: video
on:
  push:
    branches: [main]
    paths:
      - "video/**"
      - "contracts/proto/**"
      - "contracts/java/**"
      - "libs/java/messaging/**"
      - "deploy/compose/seaweedfs/**"
      - "deploy/compose/kafka/topics.conf"
      - ".github/workflows/video.yml"
      - ".github/actions/**"
  pull_request:
    paths:
      - "video/**"
      - "contracts/proto/**"
      - "contracts/java/**"
      - "libs/java/messaging/**"
      - "deploy/compose/seaweedfs/**"
      - "deploy/compose/kafka/topics.conf"
      - ".github/workflows/video.yml"
      - ".github/actions/**"

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    timeout-minutes: 25
    steps:
      - uses: actions/checkout@v5
      - uses: ./.github/actions/setup-java25
      - name: Install contracts
        run: ./mvnw -B -q install -DskipTests
        working-directory: contracts/java
      - name: Install messaging library
        run: ./mvnw -B -q install -DskipTests
        working-directory: libs/java/messaging
      - run: ./mvnw -B verify
        working-directory: video
```

- [ ] **Step 10: Commit**

```bash
git add video .github/workflows/video.yml
git commit -m "feat(video): service skeleton, videos schema, test containers and CI"
```

---

### Task 2: Domain model and repository

**Files:**
- Create: `video/src/main/java/com/bograh/streaming/video/domain/VideoStatus.java`
- Create: `video/src/main/java/com/bograh/streaming/video/domain/FailureReason.java`
- Create: `video/src/main/java/com/bograh/streaming/video/domain/VideoRendition.java`
- Create: `video/src/main/java/com/bograh/streaming/video/domain/VideoRecord.java`
- Create: `video/src/main/java/com/bograh/streaming/video/domain/StorageKeys.java`
- Create: `video/src/main/java/com/bograh/streaming/video/domain/PageCursor.java`
- Create: `video/src/main/java/com/bograh/streaming/video/domain/VideoRepository.java`
- Create: `video/src/main/java/com/bograh/streaming/video/domain/VideoNotFoundException.java`
- Create: `video/src/main/java/com/bograh/streaming/video/domain/InvalidStateException.java`
- Create: `video/src/main/java/com/bograh/streaming/video/domain/InvalidCursorException.java`
- Create: `video/src/test/java/com/bograh/streaming/video/testsupport/VideoFixtures.java`
- Test: `video/src/test/java/com/bograh/streaming/video/domain/VideoRecordTest.java`
- Test: `video/src/test/java/com/bograh/streaming/video/domain/PageCursorTest.java`
- Test: `video/src/test/java/com/bograh/streaming/video/domain/VideoRepositoryTest.java`

**Interfaces:**
- Consumes: `IntegrationTest` (Task 1).
- Produces:
  * `enum VideoStatus { AWAITING_UPLOAD, PROCESSING, READY, FAILED, EXPIRED, DELETED }`
  * `enum FailureReason { INVALID_INPUT, UNSUPPORTED_FORMAT, PROCESSING_ERROR, ATTEMPTS_EXHAUSTED, TIMED_OUT }`
  * `record VideoRendition(String name, int width, int height, int bandwidthBps)`
  * `record VideoRecord(...)`, whose transitions each return a copy with `version + 1` and `updatedAt = now`:
    * `static newUpload(UUID id, String ownerId, String title, String description, long sourceSizeBytes, String contentType, String multipartUploadId, Instant now)` (version 1, AWAITING_UPLOAD)
    * `startProcessing(Instant)`, `ready(String masterPlaylistKey, List<VideoRendition>, double durationSeconds, Instant)`, `failed(FailureReason, String detail, Instant)`, `withDetails(String title, String description, Instant)`, `withThumbnail(String key, Instant)`, `expired(Instant)`, `deleted(Instant)`
  * `StorageKeys.source(UUID) → "{id}/source"`
  * `record PageCursor(Instant createdAt, UUID id)` with `encode()`, `static decode(String)` (throws `InvalidCursorException`) and `static of(VideoRecord)`
  * `VideoRepository`:
    * `insert(VideoRecord)` and `find(UUID) → Optional`
    * `lock(UUID) → Optional` (`FOR UPDATE`)
    * `update(VideoRecord)`, which requires the stored version to be `version - 1`
    * `listReady(@Nullable PageCursor after, int limit)` and `listByOwner(String ownerId, @Nullable PageCursor after, int limit)`, both newest first and excluding DELETED for the owner
    * `claimOrphans(Instant createdBefore, int limit)` and `claimStuck(Instant processingStartedBefore, int limit)`, both `FOR UPDATE SKIP LOCKED`
  * `VideoNotFoundException()`, `InvalidStateException(String)`, `InvalidCursorException()`, all unchecked
  * Test fixtures: `VideoFixtures.video(String ownerId, VideoStatus status, Instant createdAt)`, `VideoFixtures.now()`

- [ ] **Step 1: Write the domain types**

`VideoStatus.java`:

```java
package com.bograh.streaming.video.domain;

/** Video lifecycle states (ADR-0097). */
public enum VideoStatus {
  AWAITING_UPLOAD,
  PROCESSING,
  READY,
  FAILED,
  EXPIRED,
  DELETED
}
```

`FailureReason.java`:

```java
package com.bograh.streaming.video.domain;

/** Why processing failed (ADR-0094). Names match the contract enum without its FAILURE_REASON_ prefix. */
public enum FailureReason {
  INVALID_INPUT,
  UNSUPPORTED_FORMAT,
  PROCESSING_ERROR,
  ATTEMPTS_EXHAUSTED,
  TIMED_OUT
}
```

`VideoRendition.java`:

```java
package com.bograh.streaming.video.domain;

/** One HLS rendition of a READY video. Stored as JSON in videos.renditions. */
public record VideoRendition(String name, int width, int height, int bandwidthBps) {}
```

`StorageKeys.java`:

```java
package com.bograh.streaming.video.domain;

import java.util.UUID;

/** Object keys owned by Video. */
public final class StorageKeys {

  private StorageKeys() {}

  /** The uploaded source in the uploads bucket. */
  public static String source(UUID videoId) {
    return videoId + "/source";
  }
}
```

The exceptions:

```java
package com.bograh.streaming.video.domain;

/** The video does not exist, or the caller may not see it (spec §4.2: never reveal existence). */
public class VideoNotFoundException extends RuntimeException {
  public VideoNotFoundException() { super("Video not found"); }
}
```

```java
package com.bograh.streaming.video.domain;

/** The operation is not allowed in the video's current state (HTTP 409). */
public class InvalidStateException extends RuntimeException {
  public InvalidStateException(String message) { super(message); }
}
```

```java
package com.bograh.streaming.video.domain;

/** A page cursor that this service did not issue. */
public class InvalidCursorException extends RuntimeException {
  public InvalidCursorException() { super("Invalid cursor"); }
}
```

- [ ] **Step 2: Write `VideoRecord`**

```java
package com.bograh.streaming.video.domain;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/**
 * A row of the videos table. Every transition returns a copy with the version bumped (ADR-0034); the
 * caller checks whether the transition is allowed.
 */
public record VideoRecord(
    UUID id,
    String ownerId,
    String title,
    String description,
    VideoStatus status,
    long version,
    long sourceSizeBytes,
    String contentType,
    @Nullable String multipartUploadId,
    @Nullable String thumbnailKey,
    @Nullable String masterPlaylistKey,
    List<VideoRendition> renditions,
    @Nullable Double durationSeconds,
    @Nullable FailureReason failureReason,
    @Nullable String failureDetail,
    Instant createdAt,
    Instant updatedAt,
    @Nullable Instant processingStartedAt) {

  public VideoRecord {
    renditions = List.copyOf(renditions);
  }

  public static VideoRecord newUpload(UUID id, String ownerId, String title, String description,
      long sourceSizeBytes, String contentType, String multipartUploadId, Instant now) {
    return new VideoRecord(id, ownerId, title, description, VideoStatus.AWAITING_UPLOAD, 1, sourceSizeBytes,
        contentType, multipartUploadId, null, null, List.of(), null, null, null, now, now, null);
  }

  public VideoRecord startProcessing(Instant now) {
    return new VideoRecord(id, ownerId, title, description, VideoStatus.PROCESSING, version + 1, sourceSizeBytes,
        contentType, multipartUploadId, thumbnailKey, masterPlaylistKey, renditions, durationSeconds,
        failureReason, failureDetail, createdAt, now, now);
  }

  /** Clears any failure: a late success replaces it (ADR-0044). */
  public VideoRecord ready(String masterPlaylistKey, List<VideoRendition> renditions, double durationSeconds,
      Instant now) {
    return new VideoRecord(id, ownerId, title, description, VideoStatus.READY, version + 1, sourceSizeBytes,
        contentType, multipartUploadId, thumbnailKey, masterPlaylistKey, renditions, durationSeconds,
        null, null, createdAt, now, processingStartedAt);
  }

  public VideoRecord failed(FailureReason reason, String detail, Instant now) {
    return new VideoRecord(id, ownerId, title, description, VideoStatus.FAILED, version + 1, sourceSizeBytes,
        contentType, multipartUploadId, thumbnailKey, masterPlaylistKey, renditions, durationSeconds,
        reason, detail, createdAt, now, processingStartedAt);
  }

  public VideoRecord withDetails(String title, String description, Instant now) {
    return new VideoRecord(id, ownerId, title, description, status, version + 1, sourceSizeBytes,
        contentType, multipartUploadId, thumbnailKey, masterPlaylistKey, renditions, durationSeconds,
        failureReason, failureDetail, createdAt, now, processingStartedAt);
  }

  public VideoRecord withThumbnail(String thumbnailKey, Instant now) {
    return new VideoRecord(id, ownerId, title, description, status, version + 1, sourceSizeBytes,
        contentType, multipartUploadId, thumbnailKey, masterPlaylistKey, renditions, durationSeconds,
        failureReason, failureDetail, createdAt, now, processingStartedAt);
  }

  public VideoRecord expired(Instant now) {
    return withStatus(VideoStatus.EXPIRED, now);
  }

  public VideoRecord deleted(Instant now) {
    return withStatus(VideoStatus.DELETED, now);
  }

  private VideoRecord withStatus(VideoStatus newStatus, Instant now) {
    return new VideoRecord(id, ownerId, title, description, newStatus, version + 1, sourceSizeBytes,
        contentType, multipartUploadId, thumbnailKey, masterPlaylistKey, renditions, durationSeconds,
        failureReason, failureDetail, createdAt, now, processingStartedAt);
  }
}
```

- [ ] **Step 3: Write `PageCursor`**

```java
package com.bograh.streaming.video.domain;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.UUID;

/** Keyset position (created_at, id) for newest-first pagination. Opaque to clients. */
public record PageCursor(Instant createdAt, UUID id) {

  public static PageCursor of(VideoRecord video) {
    return new PageCursor(video.createdAt(), video.id());
  }

  public String encode() {
    return Base64.getUrlEncoder().withoutPadding().encodeToString((createdAt + "|" + id).getBytes(UTF_8));
  }

  public static PageCursor decode(String token) {
    try {
      String raw = new String(Base64.getUrlDecoder().decode(token), UTF_8);
      int bar = raw.indexOf('|');
      if (bar < 0) throw new InvalidCursorException();
      return new PageCursor(Instant.parse(raw.substring(0, bar)), UUID.fromString(raw.substring(bar + 1)));
    } catch (IllegalArgumentException | DateTimeParseException e) {
      throw new InvalidCursorException();
    }
  }
}
```

- [ ] **Step 4: Write the unit tests**

`VideoRecordTest.java`:

```java
package com.bograh.streaming.video.domain;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class VideoRecordTest {

  static final Instant T0 = Instant.parse("2026-10-26T10:00:00Z");
  static final Instant T1 = T0.plusSeconds(60);

  VideoRecord upload() {
    return VideoRecord.newUpload(UUID.randomUUID(), "u-1", "Title", "", 10, "video/mp4", "up-1", T0);
  }

  @Test
  void newUploadStartsAtVersionOneAwaitingUpload() {
    VideoRecord v = upload();

    assertThat(v.status()).isEqualTo(VideoStatus.AWAITING_UPLOAD);
    assertThat(v.version()).isEqualTo(1);
    assertThat(v.createdAt()).isEqualTo(T0);
    assertThat(v.updatedAt()).isEqualTo(T0);
    assertThat(v.processingStartedAt()).isNull();
  }

  @Test
  void startProcessingBumpsVersionAndRecordsStart() {
    VideoRecord v = upload().startProcessing(T1);

    assertThat(v.status()).isEqualTo(VideoStatus.PROCESSING);
    assertThat(v.version()).isEqualTo(2);
    assertThat(v.updatedAt()).isEqualTo(T1);
    assertThat(v.processingStartedAt()).isEqualTo(T1);
    assertThat(v.createdAt()).isEqualTo(T0);
  }

  @Test
  void readyAfterFailureClearsTheFailure() {
    VideoRecord failed = upload().startProcessing(T0).failed(FailureReason.TIMED_OUT, "slow", T0);

    VideoRecord ready = failed.ready("k/hls/master.m3u8", List.of(new VideoRendition("360p", 640, 360, 800_000)), 9.5, T1);

    assertThat(ready.status()).isEqualTo(VideoStatus.READY);
    assertThat(ready.version()).isEqualTo(4);
    assertThat(ready.failureReason()).isNull();
    assertThat(ready.failureDetail()).isNull();
    assertThat(ready.masterPlaylistKey()).isEqualTo("k/hls/master.m3u8");
    assertThat(ready.durationSeconds()).isEqualTo(9.5);
    assertThat(ready.renditions()).hasSize(1);
  }

  @Test
  void detailsAndThumbnailKeepTheStatus() {
    VideoRecord v = upload().startProcessing(T0);

    VideoRecord changed = v.withDetails("New", "Desc", T1).withThumbnail("id/thumbnails/poster.jpg", T1);

    assertThat(changed.status()).isEqualTo(VideoStatus.PROCESSING);
    assertThat(changed.version()).isEqualTo(4);
    assertThat(changed.title()).isEqualTo("New");
    assertThat(changed.description()).isEqualTo("Desc");
    assertThat(changed.thumbnailKey()).isEqualTo("id/thumbnails/poster.jpg");
  }

  @Test
  void expiredAndDeletedBumpTheVersion() {
    assertThat(upload().expired(T1)).extracting(VideoRecord::status, VideoRecord::version)
        .containsExactly(VideoStatus.EXPIRED, 2L);
    assertThat(upload().deleted(T1)).extracting(VideoRecord::status, VideoRecord::version)
        .containsExactly(VideoStatus.DELETED, 2L);
  }
}
```

`PageCursorTest.java`:

```java
package com.bograh.streaming.video.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class PageCursorTest {

  @Test
  void roundTrips() {
    PageCursor cursor = new PageCursor(Instant.parse("2026-10-26T10:00:00.123456Z"), UUID.randomUUID());

    assertThat(PageCursor.decode(cursor.encode())).isEqualTo(cursor);
  }

  @Test
  void rejectsGarbage() {
    assertThatThrownBy(() -> PageCursor.decode("not a cursor!")).isInstanceOf(InvalidCursorException.class);
    assertThatThrownBy(() -> PageCursor.decode("bm8tYmFy")).isInstanceOf(InvalidCursorException.class); // "no-bar"
    assertThatThrownBy(() -> PageCursor.decode("eHx5")).isInstanceOf(InvalidCursorException.class);     // "x|y"
  }
}
```

- [ ] **Step 5: Run the unit tests**

Run: `cd video && ./mvnw -B -q test -Dtest='VideoRecordTest,PageCursorTest'`
Expected: PASS.

- [ ] **Step 6: Write the fixtures and the failing repository test**

`video/src/test/java/com/bograh/streaming/video/testsupport/VideoFixtures.java`:

```java
package com.bograh.streaming.video.testsupport;

import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRendition;
import com.bograh.streaming.video.domain.VideoStatus;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

/** Builds rows in a given state for tests that insert directly through VideoRepository. */
public final class VideoFixtures {

  private VideoFixtures() {}

  /** Now, at the microsecond precision Postgres stores. */
  public static Instant now() {
    return Instant.now().truncatedTo(ChronoUnit.MICROS);
  }

  public static VideoRecord video(String ownerId, VideoStatus status, Instant createdAt) {
    UUID id = UUID.randomUUID();
    boolean ready = status == VideoStatus.READY;
    return new VideoRecord(id, ownerId, "Video " + id, "", status, 1, 10, "video/mp4", null, null,
        ready ? id + "/hls/master.m3u8" : null,
        ready ? List.of(new VideoRendition("360p", 640, 360, 800_000)) : List.of(),
        ready ? 10.0 : null, null, null, createdAt, createdAt,
        status == VideoStatus.PROCESSING ? createdAt : null);
  }
}
```

`video/src/test/java/com/bograh/streaming/video/domain/VideoRepositoryTest.java`:

```java
package com.bograh.streaming.video.domain;

import static com.bograh.streaming.video.testsupport.VideoFixtures.now;
import static com.bograh.streaming.video.testsupport.VideoFixtures.video;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.video.testsupport.IntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;

class VideoRepositoryTest extends IntegrationTest {

  @Autowired VideoRepository repository;
  @Autowired TransactionTemplate tx;

  static String owner() {
    return "owner-" + UUID.randomUUID();
  }

  @Test
  void insertsAndFindsEveryColumn() {
    Instant t = now();
    VideoRecord v = video(owner(), VideoStatus.READY, t)
        .failed(FailureReason.TIMED_OUT, "late", t)
        .ready("k/hls/master.m3u8", List.of(new VideoRendition("720p", 1280, 720, 2_800_000)), 12.25, t)
        .withThumbnail("k/thumbnails/poster.jpg", t);

    repository.insert(v);

    assertThat(repository.find(v.id())).contains(v);
  }

  @Test
  void findMissingIsEmpty() {
    assertThat(repository.find(UUID.randomUUID())).isEmpty();
  }

  @Test
  void updateRequiresThePreviousVersion() {
    VideoRecord v = video(owner(), VideoStatus.AWAITING_UPLOAD, now());
    repository.insert(v);

    VideoRecord processing = v.startProcessing(now());
    tx.executeWithoutResult(s -> repository.update(processing));
    assertThat(repository.find(v.id())).contains(processing);

    // Writing a copy based on the stale row (version 1 -> 2 again) must fail.
    assertThatThrownBy(() -> tx.executeWithoutResult(s -> repository.update(v.expired(now()))))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void listReadyIsNewestFirstWithKeysetPaging() {
    // Far-future timestamps keep these ahead of READY rows written by other tests.
    Instant base = Instant.parse("2199-01-01T00:00:00Z").plusSeconds(UUID.randomUUID().hashCode() & 0xffff);
    VideoRecord oldest = video(owner(), VideoStatus.READY, base);
    VideoRecord tieA = video(owner(), VideoStatus.READY, base.plusSeconds(1));
    VideoRecord tieB = video(owner(), VideoStatus.READY, base.plusSeconds(1));
    VideoRecord processing = video(owner(), VideoStatus.PROCESSING, base.plusSeconds(2));
    List.of(oldest, tieA, tieB, processing).forEach(repository::insert);
    VideoRecord higherTie = tieA.id().compareTo(tieB.id()) > 0 ? tieA : tieB;
    VideoRecord lowerTie = higherTie == tieA ? tieB : tieA;

    List<VideoRecord> page = repository.listReady(new PageCursor(base.plusSeconds(3), new UUID(0, 0)), 2);
    assertThat(page).extracting(VideoRecord::id).containsExactly(higherTie.id(), lowerTie.id());

    List<VideoRecord> next = repository.listReady(PageCursor.of(page.get(1)), 1);
    assertThat(next).extracting(VideoRecord::id).containsExactly(oldest.id());
  }

  @Test
  void listByOwnerExcludesDeletedAndOtherOwners() {
    String me = owner();
    Instant t = now();
    VideoRecord a = video(me, VideoStatus.AWAITING_UPLOAD, t);
    VideoRecord b = video(me, VideoStatus.FAILED, t.plusMillis(1));
    VideoRecord deleted = video(me, VideoStatus.DELETED, t.plusMillis(2));
    VideoRecord other = video(owner(), VideoStatus.READY, t.plusMillis(3));
    List.of(a, b, deleted, other).forEach(repository::insert);

    assertThat(repository.listByOwner(me, null, 10)).extracting(VideoRecord::id).containsExactly(b.id(), a.id());
    assertThat(repository.listByOwner(me, PageCursor.of(b), 10)).extracting(VideoRecord::id).containsExactly(a.id());
  }

  @Test
  void claimOrphansReturnsOnlyOldAwaitingUploads() {
    Instant t = now();
    VideoRecord old = video(owner(), VideoStatus.AWAITING_UPLOAD, t.minus(Duration.ofHours(25)));
    VideoRecord fresh = video(owner(), VideoStatus.AWAITING_UPLOAD, t.minus(Duration.ofHours(1)));
    VideoRecord oldButReady = video(owner(), VideoStatus.READY, t.minus(Duration.ofHours(25)));
    List.of(old, fresh, oldButReady).forEach(repository::insert);

    List<VideoRecord> claimed = tx.execute(s -> repository.claimOrphans(t.minus(Duration.ofHours(24)), 1000));

    assertThat(claimed).extracting(VideoRecord::id).contains(old.id()).doesNotContain(fresh.id(), oldButReady.id());
  }

  @Test
  void claimStuckReturnsOnlyLongProcessing() {
    Instant t = now();
    VideoRecord stuck = video(owner(), VideoStatus.PROCESSING, t.minus(Duration.ofHours(3)));
    VideoRecord recent = video(owner(), VideoStatus.PROCESSING, t.minus(Duration.ofMinutes(5)));
    List.of(stuck, recent).forEach(repository::insert);

    List<VideoRecord> claimed = tx.execute(s -> repository.claimStuck(t.minus(Duration.ofHours(2)), 1000));

    assertThat(claimed).extracting(VideoRecord::id).contains(stuck.id()).doesNotContain(recent.id());
  }

  @Test
  void claimSkipsRowsLockedByAnotherTransaction() throws Exception {
    Instant t = now();
    VideoRecord locked = video(owner(), VideoStatus.AWAITING_UPLOAD, t.minus(Duration.ofHours(30)));
    repository.insert(locked);
    CountDownLatch held = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CompletableFuture<Void> holder = CompletableFuture.runAsync(() -> tx.executeWithoutResult(s -> {
      repository.lock(locked.id());
      held.countDown();
      try {
        release.await(10, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }));
    try {
      assertThat(held.await(10, TimeUnit.SECONDS)).isTrue();

      List<VideoRecord> claimed = tx.execute(s -> repository.claimOrphans(t.minus(Duration.ofHours(24)), 1000));

      assertThat(claimed).extracting(VideoRecord::id).doesNotContain(locked.id());
    } finally {
      release.countDown();
      holder.get(10, TimeUnit.SECONDS);
    }
  }
}
```

- [ ] **Step 7: Run it to verify it fails**

Run: `cd video && ./mvnw -B -q test -Dtest=VideoRepositoryTest`
Expected: compilation failure, because `VideoRepository` does not exist.

- [ ] **Step 8: Write `VideoRepository`**

```java
package com.bograh.streaming.video.domain;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/** The videos table (spec §4.4). Writers lock the row first; update() also checks the version. */
@Repository
public class VideoRepository {

  private static final String COLUMNS = """
      id, owner_id, title, description, status, version, source_size_bytes, content_type,
      multipart_upload_id, thumbnail_key, master_playlist_key, renditions, duration_seconds,
      failure_reason, failure_detail, created_at, updated_at, processing_started_at""";
  private static final TypeReference<List<VideoRendition>> RENDITIONS = new TypeReference<>() {};

  private final JdbcClient jdbc;
  private final JsonMapper json;

  public VideoRepository(JdbcClient jdbc, JsonMapper json) {
    this.jdbc = jdbc;
    this.json = json;
  }

  public void insert(VideoRecord video) {
    jdbc.sql("""
            insert into videos (%s)
            values (:id, :ownerId, :title, :description, :status, :version, :sourceSizeBytes, :contentType,
                    :multipartUploadId, :thumbnailKey, :masterPlaylistKey, cast(:renditions as jsonb),
                    :durationSeconds, :failureReason, :failureDetail, :createdAt, :updatedAt,
                    :processingStartedAt)""".formatted(COLUMNS))
        .params(params(video))
        .update();
  }

  public Optional<VideoRecord> find(UUID id) {
    return jdbc.sql("select " + COLUMNS + " from videos where id = :id")
        .param("id", id).query(this::map).optional();
  }

  /** Locks the row until the surrounding transaction ends. */
  public Optional<VideoRecord> lock(UUID id) {
    return jdbc.sql("select " + COLUMNS + " from videos where id = :id for update")
        .param("id", id).query(this::map).optional();
  }

  /** Writes every mutable column. The stored row must be at {@code video.version() - 1}. */
  public void update(VideoRecord video) {
    Map<String, Object> params = params(video);
    params.put("previousVersion", video.version() - 1);
    int rows = jdbc.sql("""
            update videos set title = :title, description = :description, status = :status, version = :version,
                   multipart_upload_id = :multipartUploadId, thumbnail_key = :thumbnailKey,
                   master_playlist_key = :masterPlaylistKey, renditions = cast(:renditions as jsonb),
                   duration_seconds = :durationSeconds, failure_reason = :failureReason,
                   failure_detail = :failureDetail, updated_at = :updatedAt,
                   processing_started_at = :processingStartedAt
            where id = :id and version = :previousVersion""")
        .params(params)
        .update();
    if (rows != 1) {
      throw new IllegalStateException("Video " + video.id() + " is not at version " + (video.version() - 1));
    }
  }

  /** READY videos, newest first, strictly after {@code after} when given. */
  public List<VideoRecord> listReady(@Nullable PageCursor after, int limit) {
    if (after == null) {
      return jdbc.sql("select " + COLUMNS + """
               from videos where status = 'READY'
              order by created_at desc, id desc limit :limit""")
          .param("limit", limit).query(this::map).list();
    }
    return jdbc.sql("select " + COLUMNS + """
             from videos where status = 'READY' and (created_at, id) < (:createdAt, :id)
            order by created_at desc, id desc limit :limit""")
        .param("createdAt", timestamp(after.createdAt())).param("id", after.id()).param("limit", limit)
        .query(this::map).list();
  }

  /** The owner's videos in every state except DELETED, newest first. */
  public List<VideoRecord> listByOwner(String ownerId, @Nullable PageCursor after, int limit) {
    if (after == null) {
      return jdbc.sql("select " + COLUMNS + """
               from videos where owner_id = :ownerId and status <> 'DELETED'
              order by created_at desc, id desc limit :limit""")
          .param("ownerId", ownerId).param("limit", limit).query(this::map).list();
    }
    return jdbc.sql("select " + COLUMNS + """
             from videos where owner_id = :ownerId and status <> 'DELETED'
              and (created_at, id) < (:createdAt, :id)
            order by created_at desc, id desc limit :limit""")
        .param("ownerId", ownerId).param("createdAt", timestamp(after.createdAt())).param("id", after.id())
        .param("limit", limit).query(this::map).list();
  }

  /** AWAITING_UPLOAD videos created before the cutoff, locked; rows locked elsewhere are skipped. */
  public List<VideoRecord> claimOrphans(Instant createdBefore, int limit) {
    return jdbc.sql("select " + COLUMNS + """
             from videos where status = 'AWAITING_UPLOAD' and created_at < :cutoff
            order by created_at limit :limit for update skip locked""")
        .param("cutoff", timestamp(createdBefore)).param("limit", limit).query(this::map).list();
  }

  /** PROCESSING videos that started before the cutoff, locked; rows locked elsewhere are skipped. */
  public List<VideoRecord> claimStuck(Instant processingStartedBefore, int limit) {
    return jdbc.sql("select " + COLUMNS + """
             from videos where status = 'PROCESSING' and processing_started_at < :cutoff
            order by processing_started_at limit :limit for update skip locked""")
        .param("cutoff", timestamp(processingStartedBefore)).param("limit", limit).query(this::map).list();
  }

  private Map<String, Object> params(VideoRecord v) {
    Map<String, Object> p = new HashMap<>();
    p.put("id", v.id());
    p.put("ownerId", v.ownerId());
    p.put("title", v.title());
    p.put("description", v.description());
    p.put("status", v.status().name());
    p.put("version", v.version());
    p.put("sourceSizeBytes", v.sourceSizeBytes());
    p.put("contentType", v.contentType());
    p.put("multipartUploadId", v.multipartUploadId());
    p.put("thumbnailKey", v.thumbnailKey());
    p.put("masterPlaylistKey", v.masterPlaylistKey());
    p.put("renditions", json.writeValueAsString(v.renditions()));
    p.put("durationSeconds", v.durationSeconds());
    p.put("failureReason", v.failureReason() == null ? null : v.failureReason().name());
    p.put("failureDetail", v.failureDetail());
    p.put("createdAt", timestamp(v.createdAt()));
    p.put("updatedAt", timestamp(v.updatedAt()));
    p.put("processingStartedAt", v.processingStartedAt() == null ? null : timestamp(v.processingStartedAt()));
    return p;
  }

  private VideoRecord map(ResultSet rs, int row) throws SQLException {
    String failureReason = rs.getString("failure_reason");
    OffsetDateTime started = rs.getObject("processing_started_at", OffsetDateTime.class);
    return new VideoRecord(
        rs.getObject("id", UUID.class),
        rs.getString("owner_id"),
        rs.getString("title"),
        rs.getString("description"),
        VideoStatus.valueOf(rs.getString("status")),
        rs.getLong("version"),
        rs.getLong("source_size_bytes"),
        rs.getString("content_type"),
        rs.getString("multipart_upload_id"),
        rs.getString("thumbnail_key"),
        rs.getString("master_playlist_key"),
        json.readValue(rs.getString("renditions"), RENDITIONS),
        rs.getObject("duration_seconds", Double.class),
        failureReason == null ? null : FailureReason.valueOf(failureReason),
        rs.getString("failure_detail"),
        rs.getObject("created_at", OffsetDateTime.class).toInstant(),
        rs.getObject("updated_at", OffsetDateTime.class).toInstant(),
        started == null ? null : started.toInstant());
  }

  private static OffsetDateTime timestamp(Instant instant) {
    return instant.atOffset(ZoneOffset.UTC);
  }
}
```

- [ ] **Step 9: Run the tests**

Run: `cd video && ./mvnw -B -q test -Dtest='VideoRecordTest,PageCursorTest,VideoRepositoryTest'`
Expected: PASS.

- [ ] **Step 10: Commit**

```bash
git add video
git commit -m "feat(video): video record, lifecycle transitions and repository"
```

---

### Task 3: Events — topics, Protobuf mapping and the event writer

**Files:**
- Create: `video/src/main/java/com/bograh/streaming/video/events/Topics.java`
- Create: `video/src/main/java/com/bograh/streaming/video/events/VideoMessages.java`
- Create: `video/src/main/java/com/bograh/streaming/video/events/VideoEventWriter.java`
- Create: `video/src/test/java/com/bograh/streaming/video/testsupport/KafkaTestSupport.java`
- Test: `video/src/test/java/com/bograh/streaming/video/events/TopicsManifestTest.java`
- Test: `video/src/test/java/com/bograh/streaming/video/events/VideoMessagesTest.java`
- Test: `video/src/test/java/com/bograh/streaming/video/events/VideoEventWriterTest.java`

**Interfaces:**
- Consumes: `VideoRecord`, `FailureReason`, `VideoRendition`, `StorageKeys` (Task 2); the library's `Outbox` bean.
- Produces:
  * `Topics.*` string constants (below), plus `Topics.RESULTS_GROUP = "video"` and `Topics.UPLOAD_CLEANUP_GROUP = "video-upload-cleanup"`
  * `VideoMessages.toProto(VideoRecord) → contracts Video`, `VideoMessages.reason(contracts FailureReason) → domain FailureReason`, `VideoMessages.renditions(List<contracts Rendition>) → List<VideoRendition>`
  * `VideoEventWriter` with these methods, each called inside the transaction that wrote the row and each writing its event plus the state record:
    * `created(VideoRecord)` and `expired(VideoRecord)` write the state record only
    * `uploaded(VideoRecord)`: `VideoUploaded` with `source_key = StorageKeys.source(id)`
    * `ready(VideoRecord)`: `VideoReady`
    * `processingFailed(VideoRecord)`: `VideoProcessingFailed`
    * `detailsChanged(VideoRecord)`: `VideoDetailsChanged`
    * `deleted(VideoRecord)`: `VideoDeleted` and a tombstone on the state topic
  * Test helpers:
    * `KafkaTestSupport.awaitRecords(String topic, String key, int count) → List<ConsumerRecord<String, byte[]>>`
    * `KafkaTestSupport.recordsNow(String topic, String key) → List<…>`, which reads what is there and does not wait for more
    * `KafkaTestSupport.publish(KafkaTemplate<String, byte[]>, String topic, String key, Message) → UUID eventId`
    * `KafkaTestSupport.publishRaw(KafkaTemplate<String, byte[]>, String topic, String key, byte[] value, String eventType) → UUID eventId`

- [ ] **Step 1: Write `Topics`**

```java
package com.bograh.streaming.video.events;

/** Topics Video produces and consumes, and its consumer groups (spec §3.2). */
public final class Topics {

  private Topics() {}

  public static final String VIDEO_UPLOADED = "video.video-uploaded.v1";
  public static final String VIDEO_READY = "video.video-ready.v1";
  public static final String VIDEO_PROCESSING_FAILED = "video.video-processing-failed.v1";
  public static final String VIDEO_DETAILS_CHANGED = "video.video-details-changed.v1";
  public static final String VIDEO_DELETED = "video.video-deleted.v1";
  /** Compacted; value is a bare Video, a null value means deleted (ADR-0065). */
  public static final String VIDEO_STATE = "video.video-state.v1";

  public static final String TRANSCODING_COMPLETED = "media-processing.transcoding-completed.v1";
  public static final String TRANSCODING_FAILED = "media-processing.transcoding-failed.v1";
  public static final String THUMBNAIL_GENERATED = "media-processing.thumbnail-generated.v1";
  public static final String THUMBNAIL_FAILED = "media-processing.thumbnail-failed.v1";

  /** Consumes the four media-processing result topics. */
  public static final String RESULTS_GROUP = "video";
  /** Consumes Video's own VideoDeleted to remove the raw upload (ADR-0102). */
  public static final String UPLOAD_CLEANUP_GROUP = "video-upload-cleanup";
}
```

- [ ] **Step 2: Write the manifest test (fails until every topic is listed; they already are)**

`TopicsManifestTest.java` guards ADR-0078: every topic Video uses, including each group's `.dlt` and `.redrive`, must be in `deploy/compose/kafka/topics.conf`.

```java
package com.bograh.streaming.video.events;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.consumer.DeadLetterTopics;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class TopicsManifestTest {

  static Set<String> manifest() throws Exception {
    return Files.readAllLines(Path.of("../deploy/compose/kafka/topics.conf")).stream()
        .map(String::strip)
        .filter(line -> !line.isEmpty() && !line.startsWith("#"))
        .map(line -> line.split("\\s+")[0])
        .collect(Collectors.toSet());
  }

  @Test
  void everyTopicVideoUsesIsProvisioned() throws Exception {
    Set<String> topics = manifest();

    assertThat(topics).contains(Topics.VIDEO_UPLOADED, Topics.VIDEO_READY, Topics.VIDEO_PROCESSING_FAILED,
        Topics.VIDEO_DETAILS_CHANGED, Topics.VIDEO_DELETED, Topics.VIDEO_STATE);
    for (String consumed : List.of(Topics.TRANSCODING_COMPLETED, Topics.TRANSCODING_FAILED,
        Topics.THUMBNAIL_GENERATED, Topics.THUMBNAIL_FAILED)) {
      assertThat(topics).contains(consumed,
          DeadLetterTopics.dlt(consumed, Topics.RESULTS_GROUP),
          DeadLetterTopics.redrive(consumed, Topics.RESULTS_GROUP));
    }
    assertThat(topics).contains(
        DeadLetterTopics.dlt(Topics.VIDEO_DELETED, Topics.UPLOAD_CLEANUP_GROUP),
        DeadLetterTopics.redrive(Topics.VIDEO_DELETED, Topics.UPLOAD_CLEANUP_GROUP));
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=TopicsManifestTest`
Expected: PASS (phase 1a provisioned these topics). If it fails, the constants are wrong: fix the constants, not the manifest.

- [ ] **Step 3: Write the failing mapping test**

`VideoMessagesTest.java`:

```java
package com.bograh.streaming.video.events;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.contracts.common.v1.Rendition;
import com.bograh.streaming.video.domain.FailureReason;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRendition;
import com.bograh.streaming.video.domain.VideoStatus;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class VideoMessagesTest {

  static final Instant T0 = Instant.parse("2026-10-26T10:00:00.123456Z");

  @Test
  void mapsAnAwaitingUploadVideoWithoutOptionalFields() {
    VideoRecord v = VideoRecord.newUpload(UUID.randomUUID(), "u-1", "Title", "Desc", 10, "video/mp4", "up", T0);

    var proto = VideoMessages.toProto(v);

    assertThat(proto.getVideoId()).isEqualTo(v.id().toString());
    assertThat(proto.getOwnerId()).isEqualTo("u-1");
    assertThat(proto.getTitle()).isEqualTo("Title");
    assertThat(proto.getDescription()).isEqualTo("Desc");
    assertThat(proto.getStatus())
        .isEqualTo(com.bograh.streaming.contracts.video.v1.VideoStatus.VIDEO_STATUS_AWAITING_UPLOAD);
    assertThat(proto.getVersion()).isEqualTo(1);
    assertThat(proto.getCreatedAt().getSeconds()).isEqualTo(T0.getEpochSecond());
    assertThat(proto.getCreatedAt().getNanos()).isEqualTo(T0.getNano());
    assertThat(proto.hasThumbnailKey()).isFalse();
    assertThat(proto.hasMasterPlaylistKey()).isFalse();
    assertThat(proto.getRenditionsList()).isEmpty();
    assertThat(proto.getFailureReason())
        .isEqualTo(com.bograh.streaming.contracts.common.v1.FailureReason.FAILURE_REASON_UNSPECIFIED);
  }

  @Test
  void mapsReadyAndFailedFields() {
    VideoRecord base = VideoRecord.newUpload(UUID.randomUUID(), "u-1", "T", "", 10, "video/mp4", "up", T0);
    VideoRecord ready = base.startProcessing(T0)
        .ready("k/hls/master.m3u8", List.of(new VideoRendition("720p", 1280, 720, 2_800_000)), 9.5, T0)
        .withThumbnail("k/thumbnails/poster.jpg", T0);
    VideoRecord failed = base.startProcessing(T0).failed(FailureReason.TIMED_OUT, "no result", T0);

    var readyProto = VideoMessages.toProto(ready);
    var failedProto = VideoMessages.toProto(failed);

    assertThat(readyProto.getStatus()).isEqualTo(com.bograh.streaming.contracts.video.v1.VideoStatus.VIDEO_STATUS_READY);
    assertThat(readyProto.getMasterPlaylistKey()).isEqualTo("k/hls/master.m3u8");
    assertThat(readyProto.getThumbnailKey()).isEqualTo("k/thumbnails/poster.jpg");
    assertThat(readyProto.getDurationSeconds()).isEqualTo(9.5);
    assertThat(readyProto.getRenditions(0)).isEqualTo(
        Rendition.newBuilder().setName("720p").setWidth(1280).setHeight(720).setBandwidthBps(2_800_000).build());
    assertThat(failedProto.getFailureReason())
        .isEqualTo(com.bograh.streaming.contracts.common.v1.FailureReason.FAILURE_REASON_TIMED_OUT);
    assertThat(failedProto.getFailureDetail()).isEqualTo("no result");
  }

  @Test
  void everyDomainStatusAndReasonHasAContractValue() {
    for (VideoStatus s : VideoStatus.values()) {
      VideoRecord v = new VideoRecord(UUID.randomUUID(), "u", "t", "", s, 1, 1, "video/mp4", null, null, null,
          List.of(), null, null, null, T0, T0, null);
      assertThat(VideoMessages.toProto(v).getStatus().name()).isEqualTo("VIDEO_STATUS_" + s.name());
    }
    for (FailureReason r : FailureReason.values()) {
      var proto = com.bograh.streaming.contracts.common.v1.FailureReason.valueOf("FAILURE_REASON_" + r.name());
      assertThat(VideoMessages.reason(proto)).isEqualTo(r);
    }
  }

  @Test
  void unspecifiedOrUnknownReasonBecomesProcessingError() {
    assertThat(VideoMessages.reason(com.bograh.streaming.contracts.common.v1.FailureReason.FAILURE_REASON_UNSPECIFIED))
        .isEqualTo(FailureReason.PROCESSING_ERROR);
    assertThat(VideoMessages.reason(com.bograh.streaming.contracts.common.v1.FailureReason.UNRECOGNIZED))
        .isEqualTo(FailureReason.PROCESSING_ERROR);
  }

  @Test
  void mapsRenditionsFromResults() {
    var renditions = VideoMessages.renditions(List.of(
        Rendition.newBuilder().setName("360p").setWidth(640).setHeight(360).setBandwidthBps(800_000).build()));

    assertThat(renditions).containsExactly(new VideoRendition("360p", 640, 360, 800_000));
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=VideoMessagesTest`
Expected: compilation failure, because `VideoMessages` does not exist.

- [ ] **Step 4: Write `VideoMessages`**

```java
package com.bograh.streaming.video.events;

import com.bograh.streaming.contracts.common.v1.Rendition;
import com.bograh.streaming.contracts.video.v1.Video;
import com.bograh.streaming.video.domain.FailureReason;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRendition;
import com.google.protobuf.Timestamp;
import java.time.Instant;
import java.util.List;

/** Maps between the domain and the Protobuf contracts (spec §3.1). */
public final class VideoMessages {

  private static final String STATUS_PREFIX = "VIDEO_STATUS_";
  private static final String REASON_PREFIX = "FAILURE_REASON_";

  private VideoMessages() {}

  /** The full state carried by every Video event and the state topic (ADR-0026, ADR-0060). */
  public static Video toProto(VideoRecord v) {
    Video.Builder b = Video.newBuilder()
        .setVideoId(v.id().toString())
        .setOwnerId(v.ownerId())
        .setTitle(v.title())
        .setDescription(v.description())
        .setStatus(com.bograh.streaming.contracts.video.v1.VideoStatus.valueOf(STATUS_PREFIX + v.status().name()))
        .setVersion(v.version())
        .setCreatedAt(timestamp(v.createdAt()))
        .setUpdatedAt(timestamp(v.updatedAt()))
        .setDurationSeconds(v.durationSeconds() == null ? 0 : v.durationSeconds())
        .setFailureDetail(v.failureDetail() == null ? "" : v.failureDetail());
    if (v.thumbnailKey() != null) b.setThumbnailKey(v.thumbnailKey());
    if (v.masterPlaylistKey() != null) b.setMasterPlaylistKey(v.masterPlaylistKey());
    if (v.failureReason() != null) {
      b.setFailureReason(
          com.bograh.streaming.contracts.common.v1.FailureReason.valueOf(REASON_PREFIX + v.failureReason().name()));
    }
    for (VideoRendition r : v.renditions()) {
      b.addRenditions(Rendition.newBuilder()
          .setName(r.name()).setWidth(r.width()).setHeight(r.height()).setBandwidthBps(r.bandwidthBps()));
    }
    return b.build();
  }

  /** Unspecified or unknown reasons become PROCESSING_ERROR: the video still fails, with a generic reason. */
  public static FailureReason reason(com.bograh.streaming.contracts.common.v1.FailureReason proto) {
    return switch (proto) {
      case FAILURE_REASON_INVALID_INPUT -> FailureReason.INVALID_INPUT;
      case FAILURE_REASON_UNSUPPORTED_FORMAT -> FailureReason.UNSUPPORTED_FORMAT;
      case FAILURE_REASON_ATTEMPTS_EXHAUSTED -> FailureReason.ATTEMPTS_EXHAUSTED;
      case FAILURE_REASON_TIMED_OUT -> FailureReason.TIMED_OUT;
      case FAILURE_REASON_PROCESSING_ERROR, FAILURE_REASON_UNSPECIFIED, UNRECOGNIZED -> FailureReason.PROCESSING_ERROR;
    };
  }

  public static List<VideoRendition> renditions(List<Rendition> renditions) {
    return renditions.stream()
        .map(r -> new VideoRendition(r.getName(), r.getWidth(), r.getHeight(), r.getBandwidthBps()))
        .toList();
  }

  private static Timestamp timestamp(Instant instant) {
    return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build();
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=VideoMessagesTest`
Expected: PASS.

- [ ] **Step 5: Write the Kafka test helper**

`video/src/test/java/com/bograh/streaming/video/testsupport/KafkaTestSupport.java`:

```java
package com.bograh.streaming.video.testsupport;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.bograh.streaming.messaging.headers.EventHeaders;
import com.google.protobuf.Message;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.kafka.core.KafkaTemplate;

/** Reads topics from the beginning and publishes events with the library's headers. */
public final class KafkaTestSupport {

  private static final Duration TIMEOUT = Duration.ofSeconds(20);

  private KafkaTestSupport() {}

  /** Waits until {@code count} records with {@code key} are on the topic; fails after 20 s. */
  public static List<ConsumerRecord<String, byte[]>> awaitRecords(String topic, String key, int count) {
    List<ConsumerRecord<String, byte[]>> found = read(topic, key, count, TIMEOUT);
    if (found.size() < count) {
      throw new AssertionError("Expected " + count + " record(s) with key " + key + " on " + topic + ", got " + found.size());
    }
    return found;
  }

  /** Every record with {@code key} currently on the topic (reads for about 2 s). */
  public static List<ConsumerRecord<String, byte[]>> recordsNow(String topic, String key) {
    return read(topic, key, Integer.MAX_VALUE, Duration.ofSeconds(2));
  }

  public static UUID publish(KafkaTemplate<String, byte[]> template, String topic, String key, Message payload) {
    return publishRaw(template, topic, key, payload.toByteArray(), payload.getDescriptorForType().getFullName());
  }

  public static UUID publishRaw(KafkaTemplate<String, byte[]> template, String topic, String key, byte[] value,
      String eventType) {
    UUID eventId = UUID.randomUUID();
    var headers = new RecordHeaders();
    headers.add(EventHeaders.EVENT_ID, eventId.toString().getBytes(UTF_8));
    headers.add(EventHeaders.EVENT_TYPE, eventType.getBytes(UTF_8));
    headers.add(EventHeaders.OCCURRED_AT, Instant.now().toString().getBytes(UTF_8));
    headers.add(EventHeaders.PRODUCER, "test".getBytes(UTF_8));
    template.send(new ProducerRecord<>(topic, null, key, value, headers)).join();
    return eventId;
  }

  private static List<ConsumerRecord<String, byte[]>> read(String topic, String key, int count, Duration timeout) {
    Map<String, Object> config = Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Containers.kafka().getBootstrapServers(),
        ConsumerConfig.GROUP_ID_CONFIG, "test-reader-" + UUID.randomUUID(),
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    List<ConsumerRecord<String, byte[]>> found = new ArrayList<>();
    try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer())) {
      consumer.subscribe(List.of(topic));
      long deadline = System.nanoTime() + timeout.toNanos();
      while (found.size() < count && System.nanoTime() < deadline) {
        for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(200))) {
          if (key.equals(r.key())) found.add(r);
        }
      }
    }
    return found;
  }
}
```

- [ ] **Step 6: Write the failing writer test**

`VideoEventWriterTest.java`:

```java
package com.bograh.streaming.video.events;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static com.bograh.streaming.video.testsupport.VideoFixtures.now;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.contracts.video.v1.Video;
import com.bograh.streaming.contracts.video.v1.VideoDeleted;
import com.bograh.streaming.contracts.video.v1.VideoDetailsChanged;
import com.bograh.streaming.contracts.video.v1.VideoProcessingFailed;
import com.bograh.streaming.contracts.video.v1.VideoReady;
import com.bograh.streaming.contracts.video.v1.VideoUploaded;
import com.bograh.streaming.messaging.headers.EventHeaders;
import com.bograh.streaming.video.domain.FailureReason;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRendition;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;

class VideoEventWriterTest extends IntegrationTest {

  @Autowired VideoEventWriter events;
  @Autowired TransactionTemplate tx;

  static VideoRecord processing() {
    return VideoRecord.newUpload(UUID.randomUUID(), "u-1", "T", "", 10, "video/mp4", "up", now()).startProcessing(now());
  }

  void write(Consumer<VideoEventWriter> action) {
    tx.executeWithoutResult(s -> action.accept(events));
  }

  static String eventType(ConsumerRecord<String, byte[]> r) {
    var h = r.headers().lastHeader(EventHeaders.EVENT_TYPE);
    return h == null ? null : new String(h.value(), UTF_8);
  }

  static Video state(VideoRecord v, int nth) throws Exception {
    var records = awaitRecords(Topics.VIDEO_STATE, v.id().toString(), nth);
    return Video.parseFrom(records.get(nth - 1).value());
  }

  @Test
  void createdWritesOnlyTheState() throws Exception {
    VideoRecord v = VideoRecord.newUpload(UUID.randomUUID(), "u-1", "T", "", 10, "video/mp4", "up", now());

    write(w -> w.created(v));

    assertThat(state(v, 1).getVersion()).isEqualTo(1);
  }

  @Test
  void uploadedWritesVideoUploadedWithTheSourceKeyAndTheState() throws Exception {
    VideoRecord v = processing();

    write(w -> w.uploaded(v));

    var record = awaitRecords(Topics.VIDEO_UPLOADED, v.id().toString(), 1).get(0);
    assertThat(eventType(record)).isEqualTo("streaming.video.v1.VideoUploaded");
    VideoUploaded event = VideoUploaded.parseFrom(record.value());
    assertThat(event.getSourceKey()).isEqualTo(v.id() + "/source");
    assertThat(event.getVideo()).isEqualTo(VideoMessages.toProto(v));
    assertThat(state(v, 1)).isEqualTo(VideoMessages.toProto(v));
  }

  @Test
  void readyFailedAndDetailsChangedEachWriteTheirEventAndTheState() throws Exception {
    VideoRecord ready = processing().ready("k/hls/master.m3u8", List.of(new VideoRendition("360p", 640, 360, 1)), 1.0, now());
    VideoRecord failed = processing().failed(FailureReason.INVALID_INPUT, "not a video", now());
    VideoRecord changed = processing().withDetails("New", "D", now());

    write(w -> {
      w.ready(ready);
      w.processingFailed(failed);
      w.detailsChanged(changed);
    });

    assertThat(VideoReady.parseFrom(awaitRecords(Topics.VIDEO_READY, ready.id().toString(), 1).get(0).value()).getVideo())
        .isEqualTo(VideoMessages.toProto(ready));
    assertThat(VideoProcessingFailed.parseFrom(
        awaitRecords(Topics.VIDEO_PROCESSING_FAILED, failed.id().toString(), 1).get(0).value()).getVideo())
        .isEqualTo(VideoMessages.toProto(failed));
    assertThat(VideoDetailsChanged.parseFrom(
        awaitRecords(Topics.VIDEO_DETAILS_CHANGED, changed.id().toString(), 1).get(0).value()).getVideo())
        .isEqualTo(VideoMessages.toProto(changed));
    assertThat(state(ready, 1).getStatus().name()).isEqualTo("VIDEO_STATUS_READY");
    assertThat(state(failed, 1).getStatus().name()).isEqualTo("VIDEO_STATUS_FAILED");
    assertThat(state(changed, 1).getTitle()).isEqualTo("New");
  }

  @Test
  void deletedWritesVideoDeletedAndAStateTombstone() throws Exception {
    VideoRecord v = processing().deleted(now());

    write(w -> w.deleted(v));

    assertThat(VideoDeleted.parseFrom(awaitRecords(Topics.VIDEO_DELETED, v.id().toString(), 1).get(0).value())
        .getVideo().getStatus().name()).isEqualTo("VIDEO_STATUS_DELETED");
    var tombstone = awaitRecords(Topics.VIDEO_STATE, v.id().toString(), 1).get(0);
    assertThat(tombstone.value()).isNull();
    assertThat(tombstone.headers().lastHeader(EventHeaders.EVENT_TYPE)).isNull();
  }

  @Test
  void expiredWritesOnlyTheState() throws Exception {
    VideoRecord v = VideoRecord.newUpload(UUID.randomUUID(), "u-1", "T", "", 10, "video/mp4", "up", now()).expired(now());

    write(w -> w.expired(v));

    assertThat(state(v, 1).getStatus().name()).isEqualTo("VIDEO_STATUS_EXPIRED");
  }

  @Test
  void writingOutsideATransactionFails() {
    assertThatThrownBy(() -> events.uploaded(processing())).isInstanceOf(IllegalStateException.class);
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=VideoEventWriterTest`
Expected: compilation failure, because `VideoEventWriter` does not exist.

- [ ] **Step 7: Write `VideoEventWriter`**

```java
package com.bograh.streaming.video.events;

import com.bograh.streaming.contracts.video.v1.Video;
import com.bograh.streaming.contracts.video.v1.VideoDeleted;
import com.bograh.streaming.contracts.video.v1.VideoDetailsChanged;
import com.bograh.streaming.contracts.video.v1.VideoProcessingFailed;
import com.bograh.streaming.contracts.video.v1.VideoReady;
import com.bograh.streaming.contracts.video.v1.VideoUploaded;
import com.bograh.streaming.messaging.outbox.Outbox;
import com.bograh.streaming.video.domain.StorageKeys;
import com.bograh.streaming.video.domain.VideoRecord;
import org.springframework.stereotype.Component;

/**
 * Writes Video's events and its state record to the outbox. Call inside the transaction that wrote the
 * row (ADR-0034); every change also writes the full state to the compacted state topic (ADR-0065).
 */
@Component
public class VideoEventWriter {

  private final Outbox outbox;

  public VideoEventWriter(Outbox outbox) {
    this.outbox = outbox;
  }

  /** A new upload: no consumer reacts to it, so only the state is written. */
  public void created(VideoRecord video) {
    state(video, VideoMessages.toProto(video));
  }

  public void uploaded(VideoRecord video) {
    Video state = VideoMessages.toProto(video);
    outbox.append(Topics.VIDEO_UPLOADED, key(video),
        VideoUploaded.newBuilder().setVideo(state).setSourceKey(StorageKeys.source(video.id())).build());
    state(video, state);
  }

  public void ready(VideoRecord video) {
    Video state = VideoMessages.toProto(video);
    outbox.append(Topics.VIDEO_READY, key(video), VideoReady.newBuilder().setVideo(state).build());
    state(video, state);
  }

  public void processingFailed(VideoRecord video) {
    Video state = VideoMessages.toProto(video);
    outbox.append(Topics.VIDEO_PROCESSING_FAILED, key(video), VideoProcessingFailed.newBuilder().setVideo(state).build());
    state(video, state);
  }

  public void detailsChanged(VideoRecord video) {
    Video state = VideoMessages.toProto(video);
    outbox.append(Topics.VIDEO_DETAILS_CHANGED, key(video), VideoDetailsChanged.newBuilder().setVideo(state).build());
    state(video, state);
  }

  /** VideoDeleted carries the final state; the state topic gets a tombstone (ADR-0065). */
  public void deleted(VideoRecord video) {
    outbox.append(Topics.VIDEO_DELETED, key(video),
        VideoDeleted.newBuilder().setVideo(VideoMessages.toProto(video)).build());
    outbox.appendTombstone(Topics.VIDEO_STATE, key(video));
  }

  /** Expiry: no consumer reacts to it (spec §4.6), so only the state is written. */
  public void expired(VideoRecord video) {
    state(video, VideoMessages.toProto(video));
  }

  private void state(VideoRecord video, Video state) {
    outbox.append(Topics.VIDEO_STATE, key(video), state);
  }

  private static String key(VideoRecord video) {
    return video.id().toString();
  }
}
```

- [ ] **Step 8: Run the tests**

Run: `cd video && ./mvnw -B -q test -Dtest='TopicsManifestTest,VideoMessagesTest,VideoEventWriterTest'`
Expected: PASS.

- [ ] **Step 9: Commit**

```bash
git add video
git commit -m "feat(video): event writer with state records and tombstones"
```

---

### Task 4: Storage — S3 client, pre-signer and breaker

**Files:**
- Create: `video/src/main/java/com/bograh/streaming/video/storage/StorageProperties.java`
- Create: `video/src/main/java/com/bograh/streaming/video/storage/StorageConfiguration.java`
- Create: `video/src/main/java/com/bograh/streaming/video/storage/PresignedPart.java`
- Create: `video/src/main/java/com/bograh/streaming/video/storage/UploadedPart.java`
- Create: `video/src/main/java/com/bograh/streaming/video/storage/UploadStorage.java`
- Modify: `video/src/main/resources/application.yaml` (add `streaming.storage`)
- Create: `video/src/test/java/com/bograh/streaming/video/testsupport/Uploads.java`
- Test: `video/src/test/java/com/bograh/streaming/video/storage/StorageConfigurationTest.java`
- Test: `video/src/test/java/com/bograh/streaming/video/storage/UploadStorageTest.java`

**Interfaces:**
- Consumes: `MessagingCircuitBreakers.defaultConfig()` from the library.
- Produces:
  * `record StorageProperties(URI endpoint, URI publicEndpoint, String region, String accessKey, String secretKey, String uploadsBucket, Duration timeout)` with prefix `streaming.storage`
  * Beans: `S3Client`, `S3Presigner` (signs for `publicEndpoint`), `CircuitBreaker storageCircuitBreaker` (name `storage`)
  * `record PresignedPart(int partNumber, String url)` and `record UploadedPart(int partNumber, String etag)`
  * `UploadStorage`. Every network call goes through the breaker, and S3 4xx responses are not failures:
    * `String startMultipartUpload(String key, String contentType)`
    * `List<PresignedPart> presignParts(String key, String uploadId, int partCount, Duration ttl)`
    * `void complete(String key, String uploadId, List<UploadedPart> parts)`, which throws `S3Exception` as is
    * `OptionalLong size(String key)`, empty when missing
    * `void abort(String key, String uploadId)`, where a missing upload counts as success
    * `void delete(String key)`, where a missing object counts as success
  * Test helper: `Uploads.put(String url, byte[] body) → String etag`

- [ ] **Step 1: Add the configuration to `application.yaml`**

Append:

```yaml
streaming:
  storage:
    # Server-side calls. Compose sets http://seaweedfs:8333.
    endpoint: http://localhost:8333
    # Pre-signed URLs are signed for the host the client uses (spec §4.3).
    public-endpoint: http://localhost:8333
    access-key: devaccesskey
    secret-key: devsecretkey
```

- [ ] **Step 2: Write `StorageProperties`, `PresignedPart`, `UploadedPart`**

```java
package com.bograh.streaming.video.storage;

import java.net.URI;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * S3-compatible storage. {@code publicEndpoint} is the address clients use, so pre-signed URLs are signed
 * for it; {@code endpoint} is what this service calls.
 */
@ConfigurationProperties("streaming.storage")
public record StorageProperties(
    URI endpoint,
    URI publicEndpoint,
    @DefaultValue("us-east-1") String region,
    String accessKey,
    String secretKey,
    @DefaultValue("uploads") String uploadsBucket,
    @DefaultValue("10s") Duration timeout) {}
```

```java
package com.bograh.streaming.video.storage;

/** A pre-signed URL for one part of a multipart upload. */
public record PresignedPart(int partNumber, String url) {}
```

```java
package com.bograh.streaming.video.storage;

/** A part the client uploaded, with the ETag S3 returned for it. */
public record UploadedPart(int partNumber, String etag) {}
```

- [ ] **Step 3: Write the failing configuration test**

`StorageConfigurationTest.java`, a unit test without Spring:

```java
package com.bograh.streaming.video.storage;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.net.URI;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.model.S3Exception;

class StorageConfigurationTest {

  static final StorageProperties PROPS = new StorageProperties(URI.create("http://seaweedfs:8333"),
      URI.create("http://localhost:8333"), "us-east-1", "a", "s", "uploads", Duration.ofSeconds(10));

  @Test
  void presignedUrlsUseThePublicEndpointAndPathStyle() {
    try (var presigner = new StorageConfiguration().s3Presigner(PROPS)) {
      var url = presigner.presignGetObject(p -> p.signatureDuration(Duration.ofMinutes(1))
          .getObjectRequest(r -> r.bucket("uploads").key("v/source"))).url();

      assertThat(url.getHost()).isEqualTo("localhost");
      assertThat(url.getPort()).isEqualTo(8333);
      assertThat(url.getPath()).isEqualTo("/uploads/v/source");
    }
  }

  @Test
  void breakerIgnoresClientErrorsAndRecordsServerAndNetworkErrors() {
    CircuitBreaker breaker = new StorageConfiguration().storageCircuitBreaker();

    breaker.onError(0, java.util.concurrent.TimeUnit.MILLISECONDS,
        S3Exception.builder().statusCode(404).message("missing").build());
    assertThat(breaker.getMetrics().getNumberOfFailedCalls()).isZero();

    breaker.onError(0, java.util.concurrent.TimeUnit.MILLISECONDS,
        S3Exception.builder().statusCode(503).message("slow down").build());
    breaker.onError(0, java.util.concurrent.TimeUnit.MILLISECONDS, SdkClientException.create("connect timed out"));
    assertThat(breaker.getMetrics().getNumberOfFailedCalls()).isEqualTo(2);
    assertThat(breaker.getName()).isEqualTo("storage");
    assertThat(breaker.getCircuitBreakerConfig().isAutomaticTransitionFromOpenToHalfOpenEnabled()).isTrue();
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=StorageConfigurationTest`
Expected: compilation failure, because `StorageConfiguration` does not exist.

- [ ] **Step 4: Write `StorageConfiguration`**

```java
package com.bograh.streaming.video.storage;

import com.bograh.streaming.messaging.consumer.MessagingCircuitBreakers;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;

/** S3 clients for SeaweedFS (spike findings: path-style, checksums WHEN_REQUIRED) and their breaker. */
@Configuration(proxyBeanMethods = false)
public class StorageConfiguration {

  @Bean
  S3Client s3Client(StorageProperties props) {
    return S3Client.builder()
        .endpointOverride(props.endpoint())
        .region(Region.of(props.region()))
        .credentialsProvider(credentials(props))
        .serviceConfiguration(pathStyle())
        .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
        .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
        .overrideConfiguration(c -> c.apiCallTimeout(props.timeout()))
        .build();
  }

  /** Signs for the public endpoint: a URL signed for the internal host would not verify (spec §4.3). */
  @Bean
  S3Presigner s3Presigner(StorageProperties props) {
    return S3Presigner.builder()
        .endpointOverride(props.publicEndpoint())
        .region(Region.of(props.region()))
        .credentialsProvider(credentials(props))
        .serviceConfiguration(pathStyle())
        .build();
  }

  /** ADR-0086 defaults. A 4xx answer means storage is up, so it never counts as a failure. */
  @Bean
  CircuitBreaker storageCircuitBreaker() {
    CircuitBreakerConfig config = CircuitBreakerConfig.from(MessagingCircuitBreakers.defaultConfig())
        .recordException(StorageConfiguration::isStorageFailure)
        .build();
    return CircuitBreaker.of("storage", config);
  }

  static boolean isStorageFailure(Throwable t) {
    return !(t instanceof S3Exception e) || e.statusCode() >= 500;
  }

  private static StaticCredentialsProvider credentials(StorageProperties props) {
    return StaticCredentialsProvider.create(AwsBasicCredentials.create(props.accessKey(), props.secretKey()));
  }

  private static S3Configuration pathStyle() {
    return S3Configuration.builder().pathStyleAccessEnabled(true).build();
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=StorageConfigurationTest`
Expected: PASS.

- [ ] **Step 5: Write the upload helper and the failing storage test**

`video/src/test/java/com/bograh/streaming/video/testsupport/Uploads.java`:

```java
package com.bograh.streaming.video.testsupport;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

/** Plays the client: PUTs bytes to a pre-signed URL. */
public final class Uploads {

  private static final HttpClient HTTP = HttpClient.newHttpClient();

  private Uploads() {}

  /** Returns the part's ETag, as a browser would read it. */
  public static String put(String url, byte[] body) {
    try {
      HttpResponse<String> response = HTTP.send(
          HttpRequest.newBuilder(URI.create(url)).PUT(HttpRequest.BodyPublishers.ofByteArray(body)).build(),
          HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() != 200) {
        throw new AssertionError("PUT failed: " + response.statusCode() + " " + response.body());
      }
      return response.headers().firstValue("ETag").orElseThrow();
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}
```

`UploadStorageTest.java`:

```java
package com.bograh.streaming.video.storage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.video.testsupport.Containers;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import com.bograh.streaming.video.testsupport.Uploads;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.model.S3Exception;

class UploadStorageTest extends IntegrationTest {

  static final int MIB = 1024 * 1024;

  @Autowired UploadStorage storage;
  @Autowired CircuitBreaker storageCircuitBreaker;

  static String key() {
    return UUID.randomUUID() + "/source";
  }

  @Test
  void multipartUploadThroughPresignedPartsCompletes() {
    String key = key();
    String uploadId = storage.startMultipartUpload(key, "video/mp4");
    List<PresignedPart> urls = storage.presignParts(key, uploadId, 2, Duration.ofMinutes(10));
    byte[] part1 = new byte[5 * MIB];
    Arrays.fill(part1, (byte) 'a');
    byte[] part2 = "tail".getBytes();

    assertThat(urls).extracting(PresignedPart::partNumber).containsExactly(1, 2);
    assertThat(urls.get(0).url()).startsWith(Containers.s3Endpoint() + "/uploads/" + key);
    String etag1 = Uploads.put(urls.get(0).url(), part1);
    String etag2 = Uploads.put(urls.get(1).url(), part2);
    // Parts may arrive in any order; complete() sorts them.
    storage.complete(key, uploadId, List.of(new UploadedPart(2, etag2), new UploadedPart(1, etag1)));

    assertThat(storage.size(key)).hasValue(5L * MIB + 4);
  }

  @Test
  void completingWithAWrongEtagIsAClientError() {
    String key = key();
    String uploadId = storage.startMultipartUpload(key, "video/mp4");
    Uploads.put(storage.presignParts(key, uploadId, 1, Duration.ofMinutes(10)).get(0).url(), "x".getBytes());

    assertThatThrownBy(() -> storage.complete(key, uploadId, List.of(new UploadedPart(1, "\"bogus\""))))
        .isInstanceOfSatisfying(S3Exception.class, e -> assertThat(e.statusCode()).isBetween(400, 499));
  }

  @Test
  void sizeOfAMissingObjectIsEmptyAndIsNotABreakerFailure() {
    long failuresBefore = storageCircuitBreaker.getMetrics().getNumberOfFailedCalls();

    assertThat(storage.size(key())).isEmpty();

    assertThat(storageCircuitBreaker.getMetrics().getNumberOfFailedCalls()).isEqualTo(failuresBefore);
  }

  @Test
  void abortRemovesTheUploadAndAbortingAgainIsFine() {
    String key = key();
    String uploadId = storage.startMultipartUpload(key, "video/mp4");

    storage.abort(key, uploadId);
    storage.abort(key, uploadId);

    var uploads = Containers.s3().listMultipartUploads(r -> r.bucket(Containers.UPLOADS_BUCKET).prefix(key)).uploads();
    assertThat(uploads).noneMatch(u -> u.uploadId().equals(uploadId));
  }

  @Test
  void deleteRemovesTheObjectAndDeletingAMissingObjectIsFine() {
    String key = key();
    Containers.s3().putObject(r -> r.bucket(Containers.UPLOADS_BUCKET).key(key), RequestBody.fromString("x"));

    storage.delete(key);
    storage.delete(key);

    assertThat(storage.size(key)).isEmpty();
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=UploadStorageTest`
Expected: compilation failure, because `UploadStorage` does not exist.

- [ ] **Step 6: Write `UploadStorage`**

```java
package com.bograh.streaming.video.storage;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.OptionalLong;
import java.util.stream.IntStream;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.NoSuchUploadException;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;

/** The uploads bucket. Every network call goes through the storage breaker (spec §4.7). */
@Component
public class UploadStorage {

  private final S3Client s3;
  private final S3Presigner presigner;
  private final CircuitBreaker breaker;
  private final String bucket;

  public UploadStorage(S3Client s3, S3Presigner presigner, CircuitBreaker storageCircuitBreaker,
      StorageProperties props) {
    this.s3 = s3;
    this.presigner = presigner;
    this.breaker = storageCircuitBreaker;
    this.bucket = props.uploadsBucket();
  }

  public String startMultipartUpload(String key, String contentType) {
    return breaker.executeSupplier(() ->
        s3.createMultipartUpload(r -> r.bucket(bucket).key(key).contentType(contentType)).uploadId());
  }

  /** Signing is local: no network call, so no breaker. */
  public List<PresignedPart> presignParts(String key, String uploadId, int partCount, Duration ttl) {
    return IntStream.rangeClosed(1, partCount)
        .mapToObj(n -> new PresignedPart(n, presigner.presignUploadPart(p -> p.signatureDuration(ttl)
                .uploadPartRequest(r -> r.bucket(bucket).key(key).uploadId(uploadId).partNumber(n)))
            .url().toString()))
        .toList();
  }

  /** Throws the S3Exception as is: the caller decides what a 4xx means. */
  public void complete(String key, String uploadId, List<UploadedPart> parts) {
    List<CompletedPart> completed = parts.stream()
        .sorted(Comparator.comparingInt(UploadedPart::partNumber))
        .map(p -> CompletedPart.builder().partNumber(p.partNumber()).eTag(p.etag()).build())
        .toList();
    breaker.executeRunnable(() -> s3.completeMultipartUpload(r -> r.bucket(bucket).key(key).uploadId(uploadId)
        .multipartUpload(m -> m.parts(completed))));
  }

  /** The object's size, or empty if it does not exist. */
  public OptionalLong size(String key) {
    return breaker.executeSupplier(() -> {
      try {
        return OptionalLong.of(s3.headObject(r -> r.bucket(bucket).key(key)).contentLength());
      } catch (NoSuchKeyException e) {
        return OptionalLong.empty();
      } catch (S3Exception e) {
        if (e.statusCode() == 404) return OptionalLong.empty(); // HEAD has no body, so no error code
        throw e;
      }
    });
  }

  /** Aborting an upload that is already gone (completed or aborted) is success. */
  public void abort(String key, String uploadId) {
    breaker.executeRunnable(() -> {
      try {
        s3.abortMultipartUpload(r -> r.bucket(bucket).key(key).uploadId(uploadId));
      } catch (NoSuchUploadException e) {
        // already gone
      } catch (S3Exception e) {
        if (e.statusCode() != 404) throw e;
      }
    });
  }

  /** S3 DELETE succeeds for a missing key. */
  public void delete(String key) {
    breaker.executeRunnable(() -> s3.deleteObject(r -> r.bucket(bucket).key(key)));
  }
}
```

- [ ] **Step 7: Run the tests**

Run: `cd video && ./mvnw -B -q test -Dtest='StorageConfigurationTest,UploadStorageTest'`
Expected: PASS. If SeaweedFS answers a case differently from the code's assumptions, record what it actually returned in the commit message and adjust the handling, not the test's intent. Cases to watch: aborting an unknown upload, and completing with a bad ETag.

- [ ] **Step 8: Commit**

```bash
git add video
git commit -m "feat(video): S3 upload storage with public-endpoint presigning and breaker"
```

---

### Task 5: Identity, problem details, and the upload API (create and complete)

**Files:**
- Create: `video/src/main/java/com/bograh/streaming/video/config/VideoProperties.java`
- Create: `video/src/main/java/com/bograh/streaming/video/identity/CurrentUser.java`
- Create: `video/src/main/java/com/bograh/streaming/video/identity/UnauthenticatedException.java`
- Create: `video/src/main/java/com/bograh/streaming/video/identity/CurrentUserArgumentResolver.java`
- Create: `video/src/main/java/com/bograh/streaming/video/identity/IdentityConfiguration.java`
- Create: `video/src/main/java/com/bograh/streaming/video/service/InvalidRequestException.java`
- Create: `video/src/main/java/com/bograh/streaming/video/service/UploadIncompleteException.java`
- Create: `video/src/main/java/com/bograh/streaming/video/service/CreatedUpload.java`
- Create: `video/src/main/java/com/bograh/streaming/video/service/UploadService.java`
- Create: `video/src/main/java/com/bograh/streaming/video/api/VideoResponse.java`
- Create: `video/src/main/java/com/bograh/streaming/video/api/CreateVideoRequest.java`
- Create: `video/src/main/java/com/bograh/streaming/video/api/CreateVideoResponse.java`
- Create: `video/src/main/java/com/bograh/streaming/video/api/CompleteUploadRequest.java`
- Create: `video/src/main/java/com/bograh/streaming/video/api/VideoController.java`
- Create: `video/src/main/java/com/bograh/streaming/video/api/ApiExceptionHandler.java`
- Create: `video/src/test/java/com/bograh/streaming/video/testsupport/ApiClient.java`
- Test: `video/src/test/java/com/bograh/streaming/video/config/VideoPropertiesTest.java`
- Test: `video/src/test/java/com/bograh/streaming/video/identity/CurrentUserArgumentResolverTest.java`
- Test: `video/src/test/java/com/bograh/streaming/video/service/UploadServiceTest.java`
- Test: `video/src/test/java/com/bograh/streaming/video/api/UploadApiTest.java`

**Interfaces:**
- Consumes:
  * from Task 2: `VideoRepository`, `VideoRecord`, `VideoStatus`, `StorageKeys`, `VideoNotFoundException`, `InvalidStateException`, `InvalidCursorException`;
  * from Task 3: `VideoEventWriter.created/uploaded`;
  * from Task 4: `UploadStorage`, `PresignedPart`, `UploadedPart`.
- Produces:
  * `VideoProperties` (prefix `streaming.video`), with nested records `Upload(maxSize, partSize, maxParts, urlTtl)`, `Orphans(expireAfter, interval, batchSize)` and `Watchdog(threshold, interval, batchSize)`
  * `record CurrentUser(String id, Set<String> roles)`. A controller parameter of type `CurrentUser` means authentication is required (401 if missing); `Optional<CurrentUser>` means it is optional
  * `InvalidRequestException(String)` → 400 and `UploadIncompleteException(String)` → 422
  * `UploadService.create(String ownerId, String title, String description, long sizeBytes, String contentType) → CreatedUpload` and `UploadService.complete(String userId, UUID id, List<UploadedPart>) → VideoRecord`, plus the static `UploadService.partCount(long sizeBytes, long partSizeBytes)`
  * `record CreatedUpload(VideoRecord video, long partSizeBytes, List<PresignedPart> parts, Instant expiresAt)`
  * `VideoResponse.from(VideoRecord)`
  * `ApiExceptionHandler`, which maps:

    | Exception | Status |
    |---|---|
    | `VideoNotFoundException` | 404 |
    | `UnauthenticatedException` | 401 |
    | `InvalidStateException` | 409 |
    | `UploadIncompleteException` | 422 |
    | `InvalidRequestException`, `InvalidCursorException` | 400 |
    | `CallNotPermittedException`, `SdkException` | 503 |

  * Test helper `ApiClient`, with these methods:
    * `create(String userId, Map<String, Object> body) → ResultActions`
    * `createVideo(String userId, long sizeBytes) → JsonNode` (the 201 body)
    * `upload(JsonNode created, byte[] bytes) → List<Map<String, Object>>` (the parts with their ETags)
    * `complete(String userId, String videoId, List<Map<String, Object>> parts) → ResultActions`
    * `uploadedVideo(String userId, byte[] bytes) → UUID` (create, upload and complete)
    * `json(ResultActions) → JsonNode`
    * `send(MockHttpServletRequestBuilder) → ResultActions`

- [ ] **Step 1: Write `VideoProperties` and its test**

```java
package com.bograh.streaming.video.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.util.unit.DataSize;

/** Video settings; the defaults are the ADR values. */
@ConfigurationProperties("streaming.video")
public record VideoProperties(@DefaultValue Upload upload, @DefaultValue Orphans orphans,
    @DefaultValue Watchdog watchdog) {

  /** ADR-0101. DataSize "GB"/"MB" are binary units: 2 GiB and 64 MiB. */
  public record Upload(
      @DefaultValue("2GB") DataSize maxSize,
      @DefaultValue("64MB") DataSize partSize,
      @DefaultValue("32") int maxParts,
      @DefaultValue("1h") Duration urlTtl) {}

  /** ADR-0101 and spec §4.6. */
  public record Orphans(
      @DefaultValue("24h") Duration expireAfter,
      @DefaultValue("15m") Duration interval,
      @DefaultValue("100") int batchSize) {}

  /** ADR-0095 and spec §4.6. */
  public record Watchdog(
      @DefaultValue("2h") Duration threshold,
      @DefaultValue("1m") Duration interval,
      @DefaultValue("100") int batchSize) {}
}
```

`VideoPropertiesTest.java`, which binds an empty environment so it sees the real defaults:

```java
package com.bograh.streaming.video.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.util.unit.DataSize;

class VideoPropertiesTest {

  @Test
  void defaultsAreTheAdrValues() {
    VideoProperties props = new Binder(new MapConfigurationPropertySource())
        .bindOrCreate("streaming.video", VideoProperties.class);

    assertThat(props.upload().maxSize()).isEqualTo(DataSize.ofBytes(2L * 1024 * 1024 * 1024));
    assertThat(props.upload().partSize()).isEqualTo(DataSize.ofBytes(64L * 1024 * 1024));
    assertThat(props.upload().maxParts()).isEqualTo(32);
    assertThat(props.upload().urlTtl()).isEqualTo(Duration.ofHours(1));
    assertThat(props.orphans().expireAfter()).isEqualTo(Duration.ofHours(24));
    assertThat(props.orphans().interval()).isEqualTo(Duration.ofMinutes(15));
    assertThat(props.orphans().batchSize()).isEqualTo(100);
    assertThat(props.watchdog().threshold()).isEqualTo(Duration.ofHours(2));
    assertThat(props.watchdog().interval()).isEqualTo(Duration.ofMinutes(1));
    assertThat(props.watchdog().batchSize()).isEqualTo(100);
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=VideoPropertiesTest`
Expected: PASS.

- [ ] **Step 2: Write identity**

```java
package com.bograh.streaming.video.identity;

import java.util.Set;

/** The caller, as asserted by the gateway (spec §4.2; header names are provisional until phase 2). */
public record CurrentUser(String id, Set<String> roles) {}
```

```java
package com.bograh.streaming.video.identity;

/** No user on an endpoint that needs one (HTTP 401). */
public class UnauthenticatedException extends RuntimeException {
  public UnauthenticatedException() { super("Authentication required"); }
}
```

```java
package com.bograh.streaming.video.identity;

import java.util.Arrays;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;
import org.springframework.core.MethodParameter;
import org.springframework.web.bind.support.WebDataBinderFactory;
import org.springframework.web.context.request.NativeWebRequest;
import org.springframework.web.method.support.HandlerMethodArgumentResolver;
import org.springframework.web.method.support.ModelAndViewContainer;

/**
 * Resolves {@code CurrentUser} (required: 401 when missing) and {@code Optional<CurrentUser>} from the
 * gateway's identity headers. Video trusts them (ADR-0017); the gateway strips client-sent copies.
 */
public class CurrentUserArgumentResolver implements HandlerMethodArgumentResolver {

  public static final String USER_ID_HEADER = "X-User-Id";
  public static final String USER_ROLES_HEADER = "X-User-Roles";

  @Override
  public boolean supportsParameter(MethodParameter parameter) {
    return parameter.nestedIfOptional().getNestedParameterType() == CurrentUser.class;
  }

  @Override
  public Object resolveArgument(MethodParameter parameter, @Nullable ModelAndViewContainer mavContainer,
      NativeWebRequest request, @Nullable WebDataBinderFactory binderFactory) {
    Optional<CurrentUser> user = Optional.ofNullable(request.getHeader(USER_ID_HEADER))
        .map(String::strip)
        .filter(id -> !id.isEmpty())
        .map(id -> new CurrentUser(id, roles(request.getHeader(USER_ROLES_HEADER))));
    if (parameter.getParameterType() == Optional.class) return user;
    return user.orElseThrow(UnauthenticatedException::new);
  }

  static Set<String> roles(@Nullable String header) {
    if (header == null) return Set.of();
    return Arrays.stream(header.split(","))
        .map(String::strip)
        .filter(role -> !role.isEmpty())
        .collect(Collectors.toUnmodifiableSet());
  }
}
```

```java
package com.bograh.streaming.video.identity;

import java.util.List;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.method.support.HandlerMethodArgumentResolver;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration(proxyBeanMethods = false)
class IdentityConfiguration implements WebMvcConfigurer {

  @Override
  public void addArgumentResolvers(List<HandlerMethodArgumentResolver> resolvers) {
    resolvers.add(new CurrentUserArgumentResolver());
  }
}
```

`CurrentUserArgumentResolverTest.java`:

```java
package com.bograh.streaming.video.identity;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class CurrentUserArgumentResolverTest {

  @Test
  void parsesCommaSeparatedRoles() {
    assertThat(CurrentUserArgumentResolver.roles(" user, admin ,,")).containsExactlyInAnyOrder("user", "admin");
    assertThat(CurrentUserArgumentResolver.roles(null)).isEmpty();
    assertThat(CurrentUserArgumentResolver.roles("")).isEmpty();
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=CurrentUserArgumentResolverTest`
Expected: PASS.

- [ ] **Step 3: Write the part-count unit test (failing)**

`UploadServiceTest.java`:

```java
package com.bograh.streaming.video.service;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class UploadServiceTest {

  static final long MIB = 1024 * 1024;

  @Test
  void partCountIsTheCeilingOfSizeOverPartSize() {
    assertThat(UploadService.partCount(1, 64 * MIB)).isEqualTo(1);
    assertThat(UploadService.partCount(64 * MIB, 64 * MIB)).isEqualTo(1);
    assertThat(UploadService.partCount(64 * MIB + 1, 64 * MIB)).isEqualTo(2);
    assertThat(UploadService.partCount(2048 * MIB, 64 * MIB)).isEqualTo(32);
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=UploadServiceTest`
Expected: compilation failure, because `UploadService` does not exist.

- [ ] **Step 4: Write the service exceptions, `CreatedUpload` and `UploadService`**

```java
package com.bograh.streaming.video.service;

/** A request that is well-formed but not acceptable (HTTP 400). */
public class InvalidRequestException extends RuntimeException {
  public InvalidRequestException(String message) { super(message); }
}
```

```java
package com.bograh.streaming.video.service;

/** The uploaded object is missing, incomplete or the wrong size (HTTP 422). */
public class UploadIncompleteException extends RuntimeException {
  public UploadIncompleteException(String message) { super(message); }
}
```

```java
package com.bograh.streaming.video.service;

import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.storage.PresignedPart;
import java.time.Instant;
import java.util.List;

public record CreatedUpload(VideoRecord video, long partSizeBytes, List<PresignedPart> parts, Instant expiresAt) {}
```

`UploadService.java`:

```java
package com.bograh.streaming.video.service;

import com.bograh.streaming.video.config.VideoProperties;
import com.bograh.streaming.video.domain.InvalidStateException;
import com.bograh.streaming.video.domain.StorageKeys;
import com.bograh.streaming.video.domain.VideoNotFoundException;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.VideoEventWriter;
import com.bograh.streaming.video.storage.PresignedPart;
import com.bograh.streaming.video.storage.UploadStorage;
import com.bograh.streaming.video.storage.UploadedPart;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import software.amazon.awssdk.services.s3.model.S3Exception;

/** Creating a video and completing its upload (spec §4.3, ADR-0101). */
@Service
public class UploadService {

  private final VideoRepository repository;
  private final UploadStorage storage;
  private final VideoEventWriter events;
  private final VideoProperties.Upload limits;
  private final TransactionTemplate tx;
  private final Clock clock;

  public UploadService(VideoRepository repository, UploadStorage storage, VideoEventWriter events,
      VideoProperties props, TransactionTemplate tx, Clock clock) {
    this.repository = repository;
    this.storage = storage;
    this.events = events;
    this.limits = props.upload();
    this.tx = tx;
    this.clock = clock;
  }

  static int partCount(long sizeBytes, long partSizeBytes) {
    return (int) ((sizeBytes + partSizeBytes - 1) / partSizeBytes);
  }

  /**
   * Starts the multipart upload, then records the AWAITING_UPLOAD video and its state. If the insert
   * fails, the started upload is left behind and is never listed by the orphan sweeper; S3 lifecycle
   * rules can clear such uploads in AWS.
   */
  public CreatedUpload create(String ownerId, String title, String description, long sizeBytes, String contentType) {
    long maxSize = limits.maxSize().toBytes();
    if (sizeBytes > maxSize) {
      throw new InvalidRequestException("sizeBytes must be at most " + maxSize);
    }
    long partSize = limits.partSize().toBytes();
    int parts = partCount(sizeBytes, partSize);
    if (parts > limits.maxParts()) {
      throw new InvalidRequestException("The upload needs " + parts + " parts; at most " + limits.maxParts() + " are allowed");
    }
    UUID id = UUID.randomUUID();
    String key = StorageKeys.source(id);
    String uploadId = storage.startMultipartUpload(key, contentType);
    List<PresignedPart> urls = storage.presignParts(key, uploadId, parts, limits.urlTtl());
    Instant now = clock.instant();
    VideoRecord video = VideoRecord.newUpload(id, ownerId, title, description, sizeBytes, contentType, uploadId, now);
    tx.executeWithoutResult(status -> {
      repository.insert(video);
      events.created(video);
    });
    return new CreatedUpload(video, partSize, urls, now.plus(limits.urlTtl()));
  }

  /**
   * Completes the upload and moves the video to PROCESSING. The row stays locked while S3 is called, so a
   * concurrent completion or the orphan sweeper waits. Retrying in PROCESSING changes nothing.
   */
  public VideoRecord complete(String userId, UUID id, List<UploadedPart> parts) {
    return tx.execute(status -> {
      VideoRecord video = repository.lock(id)
          .filter(v -> v.ownerId().equals(userId))
          .orElseThrow(VideoNotFoundException::new);
      if (video.status() == VideoStatus.PROCESSING) return video;
      if (video.status() != VideoStatus.AWAITING_UPLOAD) {
        throw new InvalidStateException("The upload cannot be completed while the video is " + video.status());
      }
      String key = StorageKeys.source(id);
      try {
        storage.complete(key, video.multipartUploadId(), parts);
      } catch (S3Exception e) {
        // 404 NoSuchUpload: an earlier attempt completed it and then failed before committing. The
        // size check below decides.
        if (e.statusCode() != 404) {
          if (e.statusCode() >= 400 && e.statusCode() < 500) {
            throw new UploadIncompleteException("The upload could not be completed: " + errorCode(e));
          }
          throw e;
        }
      }
      long size = storage.size(key)
          .orElseThrow(() -> new UploadIncompleteException("The uploaded object is missing"));
      if (size != video.sourceSizeBytes()) {
        throw new UploadIncompleteException(
            "Uploaded " + size + " bytes but the video was created with sizeBytes " + video.sourceSizeBytes());
      }
      VideoRecord processing = video.startProcessing(clock.instant());
      repository.update(processing);
      events.uploaded(processing);
      return processing;
    });
  }

  private static String errorCode(S3Exception e) {
    return e.awsErrorDetails() != null && e.awsErrorDetails().errorCode() != null
        ? e.awsErrorDetails().errorCode()
        : String.valueOf(e.statusCode());
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=UploadServiceTest`
Expected: PASS.

- [ ] **Step 5: Write the API types**

`VideoResponse.java`:

```java
package com.bograh.streaming.video.api;

import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRendition;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

public record VideoResponse(
    UUID id,
    String ownerId,
    String title,
    String description,
    String status,
    long version,
    Instant createdAt,
    Instant updatedAt,
    @Nullable String thumbnailKey,
    List<VideoRendition> renditions,
    @Nullable Double durationSeconds,
    @Nullable String failureReason,
    @Nullable String failureDetail) {

  public static VideoResponse from(VideoRecord v) {
    return new VideoResponse(v.id(), v.ownerId(), v.title(), v.description(), v.status().name(), v.version(),
        v.createdAt(), v.updatedAt(), v.thumbnailKey(), v.renditions(), v.durationSeconds(),
        v.failureReason() == null ? null : v.failureReason().name(), v.failureDetail());
  }
}
```

`CreateVideoRequest.java`:

```java
package com.bograh.streaming.video.api;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import org.jspecify.annotations.Nullable;

/** The upper size limit is configurable, so UploadService checks it. */
public record CreateVideoRequest(
    @NotBlank @Size(max = 200) String title,
    @Size(max = 5000) @Nullable String description,
    @NotNull @Positive Long sizeBytes,
    @NotNull @Pattern(regexp = "video/.+", message = "must be a video/* media type") String contentType) {}
```

`CreateVideoResponse.java`:

```java
package com.bograh.streaming.video.api;

import com.bograh.streaming.video.service.CreatedUpload;
import com.bograh.streaming.video.storage.PresignedPart;
import java.time.Instant;
import java.util.List;

public record CreateVideoResponse(VideoResponse video, Upload upload) {

  public record Upload(long partSizeBytes, List<PresignedPart> parts, Instant expiresAt) {}

  public static CreateVideoResponse from(CreatedUpload created) {
    return new CreateVideoResponse(VideoResponse.from(created.video()),
        new Upload(created.partSizeBytes(), created.parts(), created.expiresAt()));
  }
}
```

`CompleteUploadRequest.java`:

```java
package com.bograh.streaming.video.api;

import com.bograh.streaming.video.storage.UploadedPart;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Positive;
import java.util.List;

public record CompleteUploadRequest(@NotEmpty List<@Valid Part> parts) {

  public record Part(@Positive int partNumber, @NotBlank String etag) {}

  public List<UploadedPart> toUploadedParts() {
    return parts.stream().map(p -> new UploadedPart(p.partNumber(), p.etag())).toList();
  }
}
```

- [ ] **Step 6: Write the controller and the exception handler**

`VideoController.java`:

```java
package com.bograh.streaming.video.api;

import com.bograh.streaming.video.identity.CurrentUser;
import com.bograh.streaming.video.service.CreatedUpload;
import com.bograh.streaming.video.service.UploadService;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/** The Video API (spec §4.3). */
@RestController
public class VideoController {

  private final UploadService uploads;

  public VideoController(UploadService uploads) {
    this.uploads = uploads;
  }

  @PostMapping("/videos")
  ResponseEntity<CreateVideoResponse> create(CurrentUser user, @Valid @RequestBody CreateVideoRequest body) {
    CreatedUpload created = uploads.create(user.id(), body.title(),
        body.description() == null ? "" : body.description(), body.sizeBytes(), body.contentType());
    return ResponseEntity.created(URI.create("/videos/" + created.video().id()))
        .body(CreateVideoResponse.from(created));
  }

  @PostMapping("/videos/{id}/complete-upload")
  ResponseEntity<VideoResponse> completeUpload(CurrentUser user, @PathVariable UUID id,
      @Valid @RequestBody CompleteUploadRequest body) {
    return ResponseEntity.status(HttpStatus.ACCEPTED)
        .body(VideoResponse.from(uploads.complete(user.id(), id, body.toUploadedParts())));
  }
}
```

`ApiExceptionHandler.java`:

```java
package com.bograh.streaming.video.api;

import com.bograh.streaming.video.domain.InvalidCursorException;
import com.bograh.streaming.video.domain.InvalidStateException;
import com.bograh.streaming.video.domain.VideoNotFoundException;
import com.bograh.streaming.video.identity.UnauthenticatedException;
import com.bograh.streaming.video.service.InvalidRequestException;
import com.bograh.streaming.video.service.UploadIncompleteException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;
import software.amazon.awssdk.core.exception.SdkException;

/** RFC 9457 problem details for every error (spec §4.3). */
@RestControllerAdvice
class ApiExceptionHandler extends ResponseEntityExceptionHandler {

  private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

  @ExceptionHandler(VideoNotFoundException.class)
  ProblemDetail notFound(VideoNotFoundException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
  }

  @ExceptionHandler(UnauthenticatedException.class)
  ProblemDetail unauthenticated(UnauthenticatedException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.UNAUTHORIZED, e.getMessage());
  }

  @ExceptionHandler(InvalidStateException.class)
  ProblemDetail conflict(InvalidStateException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
  }

  @ExceptionHandler(UploadIncompleteException.class)
  ProblemDetail uploadIncomplete(UploadIncompleteException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.UNPROCESSABLE_CONTENT, e.getMessage());
  }

  @ExceptionHandler({InvalidRequestException.class, InvalidCursorException.class})
  ProblemDetail badRequest(RuntimeException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
  }

  @ExceptionHandler({CallNotPermittedException.class, SdkException.class})
  ProblemDetail storageUnavailable(RuntimeException e) {
    log.warn("Storage call failed", e);
    return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "Storage is unavailable; retry later");
  }
}
```

`HttpStatus.UNPROCESSABLE_CONTENT` is the Spring 7 name for 422. If it does not compile, use `HttpStatus.valueOf(422)`.

- [ ] **Step 7: Write the API test helper**

`video/src/test/java/com/bograh/streaming/video/testsupport/ApiClient.java`:

```java
package com.bograh.streaming.video.testsupport;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Drives the API like a client: create, upload the parts to S3, complete. */
public final class ApiClient {

  private final MockMvc mvc;
  private final JsonMapper json;

  public ApiClient(MockMvc mvc, JsonMapper json) {
    this.mvc = mvc;
    this.json = json;
  }

  public ResultActions send(MockHttpServletRequestBuilder request) {
    try {
      return mvc.perform(request);
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  public JsonNode json(ResultActions result) {
    try {
      return json.readTree(result.andReturn().getResponse().getContentAsString());
    } catch (java.io.UnsupportedEncodingException e) {
      throw new IllegalStateException(e);
    }
  }

  public ResultActions create(String userId, Map<String, Object> body) {
    return send(post("/videos").header("X-User-Id", userId)
        .contentType(MediaType.APPLICATION_JSON).content(json.writeValueAsString(body)));
  }

  public JsonNode createVideo(String userId, long sizeBytes) {
    ResultActions result = create(userId, Map.of("title", "My video", "sizeBytes", sizeBytes, "contentType", "video/mp4"));
    expect(result, 201);
    return json(result);
  }

  /** Splits the bytes by the returned part size and PUTs each part to its URL. */
  public List<Map<String, Object>> upload(JsonNode created, byte[] bytes) {
    int partSize = (int) Math.min(Integer.MAX_VALUE, created.get("upload").get("partSizeBytes").asLong());
    List<Map<String, Object>> parts = new ArrayList<>();
    for (JsonNode part : created.get("upload").get("parts")) {
      int n = part.get("partNumber").asInt();
      int from = (n - 1) * partSize;
      byte[] chunk = Arrays.copyOfRange(bytes, Math.min(from, bytes.length), Math.min(from + partSize, bytes.length));
      parts.add(Map.of("partNumber", n, "etag", Uploads.put(part.get("url").asString(), chunk)));
    }
    return parts;
  }

  public ResultActions complete(String userId, String videoId, List<Map<String, Object>> parts) {
    return send(post("/videos/{id}/complete-upload", videoId).header("X-User-Id", userId)
        .contentType(MediaType.APPLICATION_JSON).content(json.writeValueAsString(Map.of("parts", parts))));
  }

  /** A video in PROCESSING whose source holds {@code bytes}. */
  public UUID uploadedVideo(String userId, byte[] bytes) {
    JsonNode created = createVideo(userId, bytes.length);
    String id = created.get("video").get("id").asString();
    expect(complete(userId, id, upload(created, bytes)), 202);
    return UUID.fromString(id);
  }

  private static void expect(ResultActions result, int code) {
    try {
      result.andExpect(status().is(code));
    } catch (Exception e) {
      throw new IllegalStateException(e);
    } catch (AssertionError e) {
      throw new AssertionError(e.getMessage() + ": " + bodyOf(result), e);
    }
  }

  private static String bodyOf(ResultActions result) {
    try {
      return result.andReturn().getResponse().getContentAsString();
    } catch (java.io.UnsupportedEncodingException e) {
      return "<unreadable>";
    }
  }
}
```

- [ ] **Step 8: Write the failing API test**

`UploadApiTest.java`:

```java
package com.bograh.streaming.video.api;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static com.bograh.streaming.video.testsupport.KafkaTestSupport.recordsNow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.bograh.streaming.contracts.video.v1.Video;
import com.bograh.streaming.contracts.video.v1.VideoUploaded;
import com.bograh.streaming.video.domain.StorageKeys;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.testsupport.ApiClient;
import com.bograh.streaming.video.testsupport.Containers;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import com.bograh.streaming.video.testsupport.Uploads;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class UploadApiTest extends IntegrationTest {

  static final byte[] SOURCE = "pretend this is an mp4".getBytes();

  @Autowired MockMvc mvc;
  @Autowired JsonMapper json;
  @Autowired VideoRepository repository;
  ApiClient api;
  String user;

  @BeforeEach
  void setUp() {
    api = new ApiClient(mvc, json);
    user = "user-" + UUID.randomUUID();
  }

  VideoRecord stored(String id) {
    return repository.find(UUID.fromString(id)).orElseThrow();
  }

  @Test
  void createReturnsTheVideoAndPresignedPartsAndWritesTheState() throws Exception {
    var result = api.create(user, Map.of("title", "Holiday", "description", "Beach", "sizeBytes", 10,
        "contentType", "video/mp4"));

    result.andExpect(status().isCreated())
        .andExpect(header().string("Location", org.hamcrest.Matchers.startsWith("/videos/")))
        .andExpect(jsonPath("$.video.status").value("AWAITING_UPLOAD"))
        .andExpect(jsonPath("$.video.version").value(1))
        .andExpect(jsonPath("$.video.ownerId").value(user))
        .andExpect(jsonPath("$.video.title").value("Holiday"))
        .andExpect(jsonPath("$.upload.partSizeBytes").value(64 * 1024 * 1024))
        .andExpect(jsonPath("$.upload.parts.length()").value(1))
        .andExpect(jsonPath("$.upload.parts[0].partNumber").value(1));
    JsonNode body = api.json(result);
    String id = body.get("video").get("id").asString();
    assertThat(body.get("upload").get("parts").get(0).get("url").asString())
        .startsWith(Containers.s3Endpoint() + "/uploads/" + id + "/source");
    assertThat(Duration.between(Instant.now(), Instant.parse(body.get("upload").get("expiresAt").asString())))
        .isBetween(Duration.ofMinutes(59), Duration.ofMinutes(61));
    assertThat(stored(id).multipartUploadId()).isNotBlank();
    Video state = Video.parseFrom(awaitRecords(Topics.VIDEO_STATE, id, 1).get(0).value());
    assertThat(state.getStatus().name()).isEqualTo("VIDEO_STATUS_AWAITING_UPLOAD");
  }

  @Test
  void createWithoutAUserIs401ProblemDetail() throws Exception {
    api.send(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post("/videos")
            .contentType(MediaType.APPLICATION_JSON)
            .content("{\"title\":\"t\",\"sizeBytes\":1,\"contentType\":\"video/mp4\"}"))
        .andExpect(status().isUnauthorized())
        .andExpect(header().string("Content-Type", MediaType.APPLICATION_PROBLEM_JSON_VALUE))
        .andExpect(jsonPath("$.status").value(401));
  }

  @Test
  void createValidatesTheRequest() throws Exception {
    api.create(user, Map.of("title", " ", "sizeBytes", 1, "contentType", "video/mp4")).andExpect(status().isBadRequest());
    api.create(user, Map.of("title", "x".repeat(201), "sizeBytes", 1, "contentType", "video/mp4")).andExpect(status().isBadRequest());
    api.create(user, Map.of("title", "t", "description", "d".repeat(5001), "sizeBytes", 1, "contentType", "video/mp4"))
        .andExpect(status().isBadRequest());
    api.create(user, Map.of("title", "t", "sizeBytes", 0, "contentType", "video/mp4")).andExpect(status().isBadRequest());
    api.create(user, Map.of("title", "t", "sizeBytes", 1, "contentType", "image/png")).andExpect(status().isBadRequest());
    api.create(user, Map.of("title", "t", "sizeBytes", 2L * 1024 * 1024 * 1024 + 1, "contentType", "video/mp4"))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("at most")));
  }

  @Test
  void completingMovesToProcessingAndPublishesVideoUploaded() throws Exception {
    JsonNode created = api.createVideo(user, SOURCE.length);
    String id = created.get("video").get("id").asString();

    api.complete(user, id, api.upload(created, SOURCE))
        .andExpect(status().isAccepted())
        .andExpect(jsonPath("$.status").value("PROCESSING"))
        .andExpect(jsonPath("$.version").value(2));

    VideoRecord stored = stored(id);
    assertThat(stored.status()).isEqualTo(VideoStatus.PROCESSING);
    assertThat(stored.processingStartedAt()).isNotNull();
    VideoUploaded event = VideoUploaded.parseFrom(awaitRecords(Topics.VIDEO_UPLOADED, id, 1).get(0).value());
    assertThat(event.getSourceKey()).isEqualTo(id + "/source");
    assertThat(event.getVideo().getVersion()).isEqualTo(2);
    assertThat(Video.parseFrom(awaitRecords(Topics.VIDEO_STATE, id, 2).get(1).value()).getVersion()).isEqualTo(2);
  }

  @Test
  void completingAgainInProcessingIs202WithoutAChange() throws Exception {
    JsonNode created = api.createVideo(user, SOURCE.length);
    String id = created.get("video").get("id").asString();
    List<Map<String, Object>> parts = api.upload(created, SOURCE);
    api.complete(user, id, parts).andExpect(status().isAccepted());
    awaitRecords(Topics.VIDEO_UPLOADED, id, 1);

    api.complete(user, id, parts).andExpect(status().isAccepted()).andExpect(jsonPath("$.version").value(2));

    assertThat(recordsNow(Topics.VIDEO_UPLOADED, id)).hasSize(1);
  }

  @Test
  void completingWithTheWrongSizeIs422AndKeepsAwaitingUpload() throws Exception {
    JsonNode created = api.createVideo(user, SOURCE.length + 5);
    String id = created.get("video").get("id").asString();

    api.complete(user, id, api.upload(created, SOURCE))
        .andExpect(status().isUnprocessableContent())
        .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("bytes")));

    assertThat(stored(id).status()).isEqualTo(VideoStatus.AWAITING_UPLOAD);
  }

  @Test
  void completingWithABadEtagIs422() throws Exception {
    JsonNode created = api.createVideo(user, SOURCE.length);
    String id = created.get("video").get("id").asString();
    api.upload(created, SOURCE);

    api.complete(user, id, List.of(Map.of("partNumber", 1, "etag", "\"bogus\"")))
        .andExpect(status().isUnprocessableContent());
  }

  @Test
  void completingAnUploadThatS3AlreadyCompletedRecovers() throws Exception {
    // Simulates a crash after S3 completed the upload but before the transaction committed.
    JsonNode created = api.createVideo(user, SOURCE.length);
    String id = created.get("video").get("id").asString();
    List<Map<String, Object>> parts = api.upload(created, SOURCE);
    String uploadId = stored(id).multipartUploadId();
    Containers.s3().completeMultipartUpload(r -> r.bucket(Containers.UPLOADS_BUCKET)
        .key(StorageKeys.source(UUID.fromString(id))).uploadId(uploadId)
        .multipartUpload(m -> m.parts(p -> p.partNumber(1).eTag((String) parts.get(0).get("etag")))));

    api.complete(user, id, parts).andExpect(status().isAccepted()).andExpect(jsonPath("$.status").value("PROCESSING"));
  }

  @Test
  void anotherUserCannotCompleteTheUpload() throws Exception {
    JsonNode created = api.createVideo(user, SOURCE.length);
    String id = created.get("video").get("id").asString();

    api.complete("someone-else", id, api.upload(created, SOURCE)).andExpect(status().isNotFound());
    api.complete(user, UUID.randomUUID().toString(), List.of(Map.of("partNumber", 1, "etag", "x")))
        .andExpect(status().isNotFound());
  }

  @Test
  void completeValidatesTheParts() throws Exception {
    api.complete(user, UUID.randomUUID().toString(), List.of()).andExpect(status().isBadRequest());
  }
}
```

If `isUnprocessableContent()` does not exist on the status matcher, use `status().is(422)`. `Uploads` is used indirectly through `ApiClient`, so remove the import if the compiler warns that it is unused.

Run: `cd video && ./mvnw -B -q test -Dtest=UploadApiTest`
Expected: PASS. All the production code is already written, so this run checks the wiring. If a case fails, fix the code, not the assertion, unless the assertion contradicts spec §4.3.

- [ ] **Step 9: Run every test so far**

Run: `cd video && ./mvnw -B -q test`
Expected: PASS.

- [ ] **Step 10: Commit**

```bash
git add video
git commit -m "feat(video): identity headers, problem details, create and complete upload"
```

---

### Task 6: Read API — video, catalogue, my videos, playback

**Files:**
- Create: `video/src/main/java/com/bograh/streaming/video/service/VideoPage.java`
- Create: `video/src/main/java/com/bograh/streaming/video/service/VideoQueryService.java`
- Create: `video/src/main/java/com/bograh/streaming/video/api/PageResponse.java`
- Create: `video/src/main/java/com/bograh/streaming/video/api/PlaybackResponse.java`
- Modify: `video/src/main/java/com/bograh/streaming/video/api/VideoController.java`
- Test: `video/src/test/java/com/bograh/streaming/video/api/ReadApiTest.java`

**Interfaces:**
- Consumes:
  * from Task 2: `VideoRepository.find/listReady/listByOwner`, `PageCursor`;
  * from Task 5: `CurrentUser`, `VideoResponse`, `ApiClient`, `VideoFixtures`.
- Produces:
  * `record VideoPage(List<VideoRecord> items, @Nullable String nextCursor)`
  * `VideoQueryService` with these methods:
    * `get(Optional<CurrentUser>, UUID) → VideoRecord`
    * `catalogue(@Nullable String cursor, int limit) → VideoPage`
    * `mine(CurrentUser, @Nullable String cursor, int limit) → VideoPage`
    * `playbackUrl(UUID) → String`
  * Endpoints `GET /videos/{id}`, `GET /videos`, `GET /me/videos` and `GET /videos/{id}/playback`

- [ ] **Step 1: Write the failing test**

`ReadApiTest.java`. Catalogue rows use timestamps in the year 2299, so they sort ahead of every other test's READY rows (VideoRepositoryTest uses 2199).

```java
package com.bograh.streaming.video.api;

import static com.bograh.streaming.video.testsupport.VideoFixtures.now;
import static com.bograh.streaming.video.testsupport.VideoFixtures.video;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.testsupport.ApiClient;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.json.JsonMapper;

class ReadApiTest extends IntegrationTest {

  @Autowired MockMvc mvc;
  @Autowired JsonMapper json;
  @Autowired VideoRepository repository;
  ApiClient api;
  String owner;

  @BeforeEach
  void setUp() {
    api = new ApiClient(mvc, json);
    owner = "owner-" + UUID.randomUUID();
  }

  VideoRecord insert(VideoStatus status, Instant createdAt) {
    VideoRecord v = video(owner, status, createdAt);
    repository.insert(v);
    return v;
  }

  @Test
  void aReadyVideoIsPublic() throws Exception {
    VideoRecord v = insert(VideoStatus.READY, now());

    api.send(get("/videos/{id}", v.id()))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.id").value(v.id().toString()))
        .andExpect(jsonPath("$.status").value("READY"))
        .andExpect(jsonPath("$.renditions[0].name").value("360p"));
  }

  @Test
  void aVideoThatIsNotReadyIsVisibleOnlyToItsOwner() throws Exception {
    VideoRecord v = insert(VideoStatus.PROCESSING, now());

    api.send(get("/videos/{id}", v.id())).andExpect(status().isNotFound());
    api.send(get("/videos/{id}", v.id()).header("X-User-Id", "someone-else")).andExpect(status().isNotFound());
    api.send(get("/videos/{id}", v.id()).header("X-User-Id", owner))
        .andExpect(status().isOk()).andExpect(jsonPath("$.status").value("PROCESSING"));
  }

  @Test
  void aDeletedVideoIsNotFoundEvenForItsOwner() throws Exception {
    VideoRecord v = insert(VideoStatus.DELETED, now());

    api.send(get("/videos/{id}", v.id()).header("X-User-Id", owner)).andExpect(status().isNotFound());
  }

  @Test
  void theCatalogueListsReadyVideosNewestFirstWithACursor() throws Exception {
    Instant base = Instant.parse("2299-01-01T00:00:00Z").plusSeconds(UUID.randomUUID().hashCode() & 0xffff);
    VideoRecord oldest = insert(VideoStatus.READY, base);
    VideoRecord middle = insert(VideoStatus.READY, base.plusSeconds(1));
    VideoRecord newest = insert(VideoStatus.READY, base.plusSeconds(2));
    insert(VideoStatus.PROCESSING, base.plusSeconds(3));

    var first = api.send(get("/videos").param("limit", "2"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.items.length()").value(2))
        .andExpect(jsonPath("$.items[0].id").value(newest.id().toString()))
        .andExpect(jsonPath("$.items[1].id").value(middle.id().toString()));
    String cursor = api.json(first).get("nextCursor").asString();

    api.send(get("/videos").param("limit", "1").param("cursor", cursor))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.items[0].id").value(oldest.id().toString()));
  }

  @Test
  void theCatalogueValidatesLimitAndCursor() throws Exception {
    api.send(get("/videos").param("limit", "51")).andExpect(status().isBadRequest());
    api.send(get("/videos").param("limit", "0")).andExpect(status().isBadRequest());
    api.send(get("/videos").param("cursor", "garbage!")).andExpect(status().isBadRequest());
    api.send(get("/videos")).andExpect(status().isOk());
  }

  @Test
  void myVideosListsEveryStateExceptDeletedAndEndsWithoutACursor() throws Exception {
    Instant t = now();
    VideoRecord awaiting = insert(VideoStatus.AWAITING_UPLOAD, t);
    VideoRecord failed = insert(VideoStatus.FAILED, t.plusMillis(1));
    insert(VideoStatus.DELETED, t.plusMillis(2));

    api.send(get("/me/videos").header("X-User-Id", owner))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.items.length()").value(2))
        .andExpect(jsonPath("$.items[0].id").value(failed.id().toString()))
        .andExpect(jsonPath("$.items[1].id").value(awaiting.id().toString()))
        .andExpect(jsonPath("$.nextCursor").doesNotExist());
  }

  @Test
  void myVideosNeedsAUser() throws Exception {
    api.send(get("/me/videos")).andExpect(status().isUnauthorized());
  }

  @Test
  void playbackIsTheMediaRouteForReadyVideosOnly() throws Exception {
    VideoRecord ready = insert(VideoStatus.READY, now());
    VideoRecord processing = insert(VideoStatus.PROCESSING, now());

    api.send(get("/videos/{id}/playback", ready.id()))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.url").value("/media/" + ready.id() + "/hls/master.m3u8"));
    api.send(get("/videos/{id}/playback", processing.id())).andExpect(status().isNotFound());
    api.send(get("/videos/{id}/playback", UUID.randomUUID())).andExpect(status().isNotFound());
  }
}
```

The `nextCursor` assertion uses `doesNotExist()`. With Jackson's default inclusion a null field is still serialised, so the assertion only passes if `PageResponse` omits it. Annotate `nextCursor` with `@JsonInclude(JsonInclude.Include.NON_NULL)`, as Step 2 does.

Run: `cd video && ./mvnw -B -q test -Dtest=ReadApiTest`
Expected: FAIL. The endpoints are not mapped yet, so every request gets a 404 or 405 where the test expects 200.

- [ ] **Step 2: Write the service and response types**

```java
package com.bograh.streaming.video.service;

import com.bograh.streaming.video.domain.VideoRecord;
import java.util.List;
import org.jspecify.annotations.Nullable;

/** One page, newest first; {@code nextCursor} is null on the last page. */
public record VideoPage(List<VideoRecord> items, @Nullable String nextCursor) {}
```

```java
package com.bograh.streaming.video.service;

import com.bograh.streaming.video.domain.PageCursor;
import com.bograh.streaming.video.domain.VideoNotFoundException;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.identity.CurrentUser;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Service;

/** Reads (spec §4.3). Non-owners never learn that a non-public video exists (spec §4.2). */
@Service
public class VideoQueryService {

  private final VideoRepository repository;

  public VideoQueryService(VideoRepository repository) {
    this.repository = repository;
  }

  /** READY videos are public; the owner sees every state except DELETED. */
  public VideoRecord get(Optional<CurrentUser> user, UUID id) {
    VideoRecord video = repository.find(id).orElseThrow(VideoNotFoundException::new);
    boolean owner = user.map(u -> u.id().equals(video.ownerId())).orElse(false);
    if (video.status() == VideoStatus.READY || (owner && video.status() != VideoStatus.DELETED)) {
      return video;
    }
    throw new VideoNotFoundException();
  }

  public VideoPage catalogue(@Nullable String cursor, int limit) {
    return page(repository.listReady(decode(cursor), limit + 1), limit);
  }

  public VideoPage mine(CurrentUser user, @Nullable String cursor, int limit) {
    return page(repository.listByOwner(user.id(), decode(cursor), limit + 1), limit);
  }

  /** The gateway's read-only media route for the master playlist (spec §4.3, §6.2). */
  public String playbackUrl(UUID id) {
    return repository.find(id)
        .filter(v -> v.status() == VideoStatus.READY && v.masterPlaylistKey() != null)
        .map(v -> "/media/" + v.masterPlaylistKey())
        .orElseThrow(VideoNotFoundException::new);
  }

  private static @Nullable PageCursor decode(@Nullable String cursor) {
    return cursor == null || cursor.isBlank() ? null : PageCursor.decode(cursor);
  }

  /** Rows were fetched with limit + 1; an extra row means there is a next page. */
  private static VideoPage page(List<VideoRecord> rows, int limit) {
    if (rows.size() <= limit) return new VideoPage(rows, null);
    List<VideoRecord> items = List.copyOf(rows.subList(0, limit));
    return new VideoPage(items, PageCursor.of(items.getLast()).encode());
  }
}
```

```java
package com.bograh.streaming.video.api;

import com.bograh.streaming.video.service.VideoPage;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;
import org.jspecify.annotations.Nullable;

public record PageResponse(
    List<VideoResponse> items,
    @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable String nextCursor) {

  public static PageResponse from(VideoPage page) {
    return new PageResponse(page.items().stream().map(VideoResponse::from).toList(), page.nextCursor());
  }
}
```

```java
package com.bograh.streaming.video.api;

public record PlaybackResponse(String url) {}
```

- [ ] **Step 3: Add the endpoints to `VideoController`**

Replace the class with this version. It adds `VideoQueryService`, the four GET endpoints, and `@Validated` for the `limit` constraints.

```java
package com.bograh.streaming.video.api;

import com.bograh.streaming.video.identity.CurrentUser;
import com.bograh.streaming.video.service.CreatedUpload;
import com.bograh.streaming.video.service.UploadService;
import com.bograh.streaming.video.service.VideoQueryService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import java.net.URI;
import java.util.Optional;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** The Video API (spec §4.3). */
@RestController
public class VideoController {

  static final String DEFAULT_LIMIT = "20";

  private final UploadService uploads;
  private final VideoQueryService queries;

  public VideoController(UploadService uploads, VideoQueryService queries) {
    this.uploads = uploads;
    this.queries = queries;
  }

  @PostMapping("/videos")
  ResponseEntity<CreateVideoResponse> create(CurrentUser user, @Valid @RequestBody CreateVideoRequest body) {
    CreatedUpload created = uploads.create(user.id(), body.title(),
        body.description() == null ? "" : body.description(), body.sizeBytes(), body.contentType());
    return ResponseEntity.created(URI.create("/videos/" + created.video().id()))
        .body(CreateVideoResponse.from(created));
  }

  @PostMapping("/videos/{id}/complete-upload")
  ResponseEntity<VideoResponse> completeUpload(CurrentUser user, @PathVariable UUID id,
      @Valid @RequestBody CompleteUploadRequest body) {
    return ResponseEntity.status(HttpStatus.ACCEPTED)
        .body(VideoResponse.from(uploads.complete(user.id(), id, body.toUploadedParts())));
  }

  @GetMapping("/videos/{id}")
  VideoResponse get(Optional<CurrentUser> user, @PathVariable UUID id) {
    return VideoResponse.from(queries.get(user, id));
  }

  @GetMapping("/videos")
  PageResponse catalogue(@RequestParam(required = false) @Nullable String cursor,
      @RequestParam(defaultValue = DEFAULT_LIMIT) @Min(1) @Max(50) int limit) {
    return PageResponse.from(queries.catalogue(cursor, limit));
  }

  @GetMapping("/me/videos")
  PageResponse mine(CurrentUser user, @RequestParam(required = false) @Nullable String cursor,
      @RequestParam(defaultValue = DEFAULT_LIMIT) @Min(1) @Max(50) int limit) {
    return PageResponse.from(queries.mine(user, cursor, limit));
  }

  @GetMapping("/videos/{id}/playback")
  PlaybackResponse playback(@PathVariable UUID id) {
    return new PlaybackResponse(queries.playbackUrl(id));
  }
}
```

Spring MVC validates the `@Min`/`@Max` parameter constraints itself and returns a 400 problem detail (`HandlerMethodValidationException`). If the `limit` tests return 200 instead, add `@org.springframework.validation.annotation.Validated` to the class. In that case the failure arrives as `ConstraintViolationException`, so also map it to 400 in `ApiExceptionHandler`.

- [ ] **Step 4: Run the tests**

Run: `cd video && ./mvnw -B -q test -Dtest='ReadApiTest,UploadApiTest'`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add video
git commit -m "feat(video): read API with keyset catalogue, my videos and playback"
```

---

### Task 7: Update and delete

**Files:**
- Create: `video/src/main/java/com/bograh/streaming/video/service/VideoCommandService.java`
- Create: `video/src/main/java/com/bograh/streaming/video/api/UpdateVideoRequest.java`
- Modify: `video/src/main/java/com/bograh/streaming/video/api/VideoController.java`
- Test: `video/src/test/java/com/bograh/streaming/video/api/UpdateDeleteApiTest.java`

**Interfaces:**
- Consumes:
  * from Task 2: `VideoRepository.lock/update`;
  * from Task 3: `VideoEventWriter.detailsChanged/deleted`;
  * from Tasks 5 and 6: `ApiClient` and `VideoFixtures`.
- Produces:
  * `VideoCommandService.update(String userId, UUID id, @Nullable String title, @Nullable String description) → VideoRecord`
  * `VideoCommandService.delete(String userId, UUID id)`
  * endpoints `PATCH /videos/{id}` (200 with the video) and `DELETE /videos/{id}` (204)

- [ ] **Step 1: Write the failing test**

`UpdateDeleteApiTest.java`:

```java
package com.bograh.streaming.video.api;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static com.bograh.streaming.video.testsupport.KafkaTestSupport.recordsNow;
import static com.bograh.streaming.video.testsupport.VideoFixtures.now;
import static com.bograh.streaming.video.testsupport.VideoFixtures.video;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.bograh.streaming.contracts.video.v1.Video;
import com.bograh.streaming.contracts.video.v1.VideoDeleted;
import com.bograh.streaming.contracts.video.v1.VideoDetailsChanged;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.testsupport.ApiClient;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import tools.jackson.databind.json.JsonMapper;

class UpdateDeleteApiTest extends IntegrationTest {

  @Autowired MockMvc mvc;
  @Autowired JsonMapper json;
  @Autowired VideoRepository repository;
  ApiClient api;
  String owner;

  @BeforeEach
  void setUp() {
    api = new ApiClient(mvc, json);
    owner = "owner-" + UUID.randomUUID();
  }

  VideoRecord insert(VideoStatus status) {
    VideoRecord v = video(owner, status, now());
    repository.insert(v);
    return v;
  }

  ResultActions patchAs(String user, UUID id, Map<String, Object> body) {
    return api.send(patch("/videos/{id}", id).header("X-User-Id", user)
        .contentType(MediaType.APPLICATION_JSON).content(json.writeValueAsString(body)));
  }

  @Test
  void patchChangesDetailsBumpsTheVersionAndPublishes() throws Exception {
    VideoRecord v = insert(VideoStatus.READY);

    patchAs(owner, v.id(), Map.of("title", "New title"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.title").value("New title"))
        .andExpect(jsonPath("$.description").value(""))
        .andExpect(jsonPath("$.version").value(2));

    String key = v.id().toString();
    VideoDetailsChanged event = VideoDetailsChanged.parseFrom(awaitRecords(Topics.VIDEO_DETAILS_CHANGED, key, 1).get(0).value());
    assertThat(event.getVideo().getTitle()).isEqualTo("New title");
    assertThat(Video.parseFrom(awaitRecords(Topics.VIDEO_STATE, key, 1).get(0).value()).getVersion()).isEqualTo(2);
  }

  @Test
  void patchWithNoChangeKeepsTheVersionAndPublishesNothing() throws Exception {
    VideoRecord v = insert(VideoStatus.READY);

    patchAs(owner, v.id(), Map.of("title", v.title())).andExpect(status().isOk()).andExpect(jsonPath("$.version").value(1));

    assertThat(recordsNow(Topics.VIDEO_DETAILS_CHANGED, v.id().toString())).isEmpty();
  }

  @Test
  void patchIsRejectedForExpiredAndDeletedVideos() throws Exception {
    patchAs(owner, insert(VideoStatus.EXPIRED).id(), Map.of("title", "x")).andExpect(status().isConflict());
    patchAs(owner, insert(VideoStatus.DELETED).id(), Map.of("title", "x")).andExpect(status().isConflict());
  }

  @Test
  void patchValidatesAndChecksOwnership() throws Exception {
    VideoRecord v = insert(VideoStatus.READY);

    patchAs(owner, v.id(), Map.of("title", " ")).andExpect(status().isBadRequest());
    patchAs(owner, v.id(), Map.of("description", "d".repeat(5001))).andExpect(status().isBadRequest());
    patchAs("someone-else", v.id(), Map.of("title", "x")).andExpect(status().isNotFound());
    api.send(patch("/videos/{id}", v.id()).contentType(MediaType.APPLICATION_JSON).content("{}"))
        .andExpect(status().isUnauthorized());
  }

  @Test
  void deleteTombstonesTheVideoAndIsIdempotent() throws Exception {
    VideoRecord v = insert(VideoStatus.READY);
    String key = v.id().toString();

    api.send(delete("/videos/{id}", v.id()).header("X-User-Id", owner)).andExpect(status().isNoContent());
    api.send(delete("/videos/{id}", v.id()).header("X-User-Id", owner)).andExpect(status().isNoContent());

    VideoRecord stored = repository.find(v.id()).orElseThrow();
    assertThat(stored.status()).isEqualTo(VideoStatus.DELETED);
    assertThat(stored.version()).isEqualTo(2);
    VideoDeleted event = VideoDeleted.parseFrom(awaitRecords(Topics.VIDEO_DELETED, key, 1).get(0).value());
    assertThat(event.getVideo().getVersion()).isEqualTo(2);
    assertThat(awaitRecords(Topics.VIDEO_STATE, key, 1).get(0).value()).isNull();
    assertThat(recordsNow(Topics.VIDEO_DELETED, key)).hasSize(1);
    api.send(get("/videos/{id}", v.id())).andExpect(status().isNotFound());
  }

  @Test
  void deleteChecksOwnershipAndNeedsAUser() throws Exception {
    VideoRecord v = insert(VideoStatus.READY);

    api.send(delete("/videos/{id}", v.id()).header("X-User-Id", "someone-else")).andExpect(status().isNotFound());
    api.send(delete("/videos/{id}", v.id())).andExpect(status().isUnauthorized());
    assertThat(repository.find(v.id()).orElseThrow().status()).isEqualTo(VideoStatus.READY);
  }

  @Test
  void completingTheUploadOfADeletedVideoIsAConflict() throws Exception {
    var created = api.createVideo(owner, 4);
    String id = created.get("video").get("id").asString();
    var parts = api.upload(created, "abcd".getBytes());
    api.send(delete("/videos/{id}", id).header("X-User-Id", owner)).andExpect(status().isNoContent());

    api.complete(owner, id, parts).andExpect(status().isConflict());
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=UpdateDeleteApiTest`
Expected: FAIL. PATCH and DELETE are not mapped yet, so the requests get 405 where the test expects 200 or 204.

- [ ] **Step 2: Write `UpdateVideoRequest` and `VideoCommandService`**

```java
package com.bograh.streaming.video.api;

import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import org.jspecify.annotations.Nullable;

/** Absent fields stay as they are. */
public record UpdateVideoRequest(
    @Size(max = 200) @Pattern(regexp = "(?s).*\\S.*", message = "must not be blank") @Nullable String title,
    @Size(max = 5000) @Nullable String description) {}
```

```java
package com.bograh.streaming.video.service;

import com.bograh.streaming.video.domain.InvalidStateException;
import com.bograh.streaming.video.domain.VideoNotFoundException;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.VideoEventWriter;
import java.time.Clock;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Owner changes (spec §4.3). Each locks the row, bumps the version and writes its event and state. */
@Service
public class VideoCommandService {

  private final VideoRepository repository;
  private final VideoEventWriter events;
  private final Clock clock;

  public VideoCommandService(VideoRepository repository, VideoEventWriter events, Clock clock) {
    this.repository = repository;
    this.events = events;
    this.clock = clock;
  }

  /** Not allowed when EXPIRED or DELETED (409). A request that changes nothing changes nothing. */
  @Transactional
  public VideoRecord update(String userId, UUID id, @Nullable String title, @Nullable String description) {
    VideoRecord video = lockOwned(userId, id);
    if (video.status() == VideoStatus.EXPIRED || video.status() == VideoStatus.DELETED) {
      throw new InvalidStateException("A " + video.status() + " video cannot be changed");
    }
    String newTitle = title == null ? video.title() : title;
    String newDescription = description == null ? video.description() : description;
    if (newTitle.equals(video.title()) && newDescription.equals(video.description())) {
      return video;
    }
    VideoRecord changed = video.withDetails(newTitle, newDescription, clock.instant());
    repository.update(changed);
    events.detailsChanged(changed);
    return changed;
  }

  /** DELETED is a tombstone (ADR-0097); deleting again is a no-op. Storage is cleaned up by consumers. */
  @Transactional
  public void delete(String userId, UUID id) {
    VideoRecord video = lockOwned(userId, id);
    if (video.status() == VideoStatus.DELETED) return;
    VideoRecord deleted = video.deleted(clock.instant());
    repository.update(deleted);
    events.deleted(deleted);
  }

  private VideoRecord lockOwned(String userId, UUID id) {
    return repository.lock(id).filter(v -> v.ownerId().equals(userId)).orElseThrow(VideoNotFoundException::new);
  }
}
```

- [ ] **Step 3: Add the endpoints to `VideoController`**

Add a `VideoCommandService commands` field and constructor parameter. The constructor becomes `VideoController(UploadService uploads, VideoQueryService queries, VideoCommandService commands)`. Then add these methods. The new imports are `PatchMapping`, `DeleteMapping` and `VideoCommandService`.

```java
  @PatchMapping("/videos/{id}")
  VideoResponse update(CurrentUser user, @PathVariable UUID id, @Valid @RequestBody UpdateVideoRequest body) {
    return VideoResponse.from(commands.update(user.id(), id, body.title(), body.description()));
  }

  @DeleteMapping("/videos/{id}")
  ResponseEntity<Void> delete(CurrentUser user, @PathVariable UUID id) {
    commands.delete(user.id(), id);
    return ResponseEntity.noContent().build();
  }
```

- [ ] **Step 4: Run the tests**

Run: `cd video && ./mvnw -B -q test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add video
git commit -m "feat(video): update details and delete with state tombstone"
```

---

### Task 8: Result consumer (group `video`)

**Files:**
- Create: `video/src/main/java/com/bograh/streaming/video/consumer/ResultOutcome.java`
- Create: `video/src/main/java/com/bograh/streaming/video/consumer/ResultHandler.java`
- Create: `video/src/main/java/com/bograh/streaming/video/consumer/ResultsListener.java`
- Test: `video/src/test/java/com/bograh/streaming/video/consumer/ResultHandlerTest.java`
- Test: `video/src/test/java/com/bograh/streaming/video/consumer/ResultsListenerTest.java`

**Interfaces:**
- Consumes:
  * from the library: `Inbox.firstDelivery(group, eventId)`, `EventMetadata.from(record)`, `DeadLetterTopics.originalTopic/dlt`, `PermanentEventException`, `DeadLetterHeaders`;
  * from Tasks 2 and 3: `VideoRepository.lock/update`, `VideoEventWriter.ready/processingFailed/detailsChanged`, `VideoMessages.reason/renditions`;
  * the test helpers `KafkaTestSupport.publish/publishRaw/awaitRecords`.
- Produces:
  * `enum ResultOutcome { APPLIED, DUPLICATE, REJECTED, IGNORED }`
  * `ResultHandler.transcodingCompleted / transcodingFailed / thumbnailGenerated (UUID eventId, <message>) → ResultOutcome` and `ResultHandler.thumbnailFailed(ThumbnailFailed) → ResultOutcome`
  * Micrometer counter `video.results.rejected`, tagged `event` (the message name) and `status` (the video's status, or `UNKNOWN` when the video does not exist)
  * Listener id `video-results` on group `video`

Preconditions (spec §4.5, ADR-0032, ADR-0042, ADR-0044, ADR-0050):

| Event | Accepted in | Effect | Otherwise |
|---|---|---|---|
| TranscodingCompleted | PROCESSING, FAILED | READY with key, renditions and duration; `VideoReady` | REJECTED (logged, counted) |
| TranscodingFailed | PROCESSING | FAILED with reason and detail; `VideoProcessingFailed` | REJECTED (logged, counted) |
| ThumbnailGenerated | PROCESSING, READY, FAILED | sets `thumbnail_key`; `VideoDetailsChanged` | IGNORED (logged) |
| ThumbnailFailed | — | logged only | — |

The first three run in one transaction: the inbox check, then `SELECT … FOR UPDATE`, then the change and the outbox writes. A duplicate event ID returns DUPLICATE and changes nothing.

- [ ] **Step 1: Write the failing handler test**

`ResultHandlerTest.java`:

```java
package com.bograh.streaming.video.consumer;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static com.bograh.streaming.video.testsupport.VideoFixtures.now;
import static com.bograh.streaming.video.testsupport.VideoFixtures.video;
import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.contracts.common.v1.FailureReason;
import com.bograh.streaming.contracts.common.v1.Rendition;
import com.bograh.streaming.contracts.mediaprocessing.v1.ThumbnailFailed;
import com.bograh.streaming.contracts.mediaprocessing.v1.ThumbnailGenerated;
import com.bograh.streaming.contracts.mediaprocessing.v1.TranscodingCompleted;
import com.bograh.streaming.contracts.mediaprocessing.v1.TranscodingFailed;
import com.bograh.streaming.contracts.video.v1.VideoDetailsChanged;
import com.bograh.streaming.contracts.video.v1.VideoProcessingFailed;
import com.bograh.streaming.contracts.video.v1.VideoReady;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRendition;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class ResultHandlerTest extends IntegrationTest {

  @Autowired ResultHandler handler;
  @Autowired VideoRepository repository;
  @Autowired MeterRegistry meters;

  VideoRecord insert(VideoStatus status) {
    VideoRecord v = video("owner-" + UUID.randomUUID(), status, now());
    repository.insert(v);
    return v;
  }

  VideoRecord reload(VideoRecord v) {
    return repository.find(v.id()).orElseThrow();
  }

  double rejected(String event, String status) {
    return meters.counter("video.results.rejected", "event", event, "status", status).count();
  }

  static TranscodingCompleted completed(VideoRecord v) {
    return TranscodingCompleted.newBuilder()
        .setVideoId(v.id().toString()).setVideoVersion(v.version())
        .setMasterPlaylistKey(v.id() + "/hls/master.m3u8")
        .addRenditions(Rendition.newBuilder().setName("720p").setWidth(1280).setHeight(720).setBandwidthBps(2_800_000))
        .setDurationSeconds(10.5)
        .build();
  }

  static TranscodingFailed failed(VideoRecord v) {
    return TranscodingFailed.newBuilder().setVideoId(v.id().toString()).setVideoVersion(v.version())
        .setReason(FailureReason.FAILURE_REASON_INVALID_INPUT).setDetail("not a video").setAttempts(1).build();
  }

  static ThumbnailGenerated thumbnail(VideoRecord v) {
    return ThumbnailGenerated.newBuilder().setVideoId(v.id().toString()).setVideoVersion(v.version())
        .setThumbnailKey(v.id() + "/thumbnails/poster.jpg").setWidth(1280).setHeight(720).build();
  }

  @Test
  void transcodingCompletedMakesAProcessingVideoReady() throws Exception {
    VideoRecord v = insert(VideoStatus.PROCESSING);

    assertThat(handler.transcodingCompleted(UUID.randomUUID(), completed(v))).isEqualTo(ResultOutcome.APPLIED);

    VideoRecord ready = reload(v);
    assertThat(ready.status()).isEqualTo(VideoStatus.READY);
    assertThat(ready.version()).isEqualTo(2);
    assertThat(ready.masterPlaylistKey()).isEqualTo(v.id() + "/hls/master.m3u8");
    assertThat(ready.renditions()).containsExactly(new VideoRendition("720p", 1280, 720, 2_800_000));
    assertThat(ready.durationSeconds()).isEqualTo(10.5);
    assertThat(VideoReady.parseFrom(awaitRecords(Topics.VIDEO_READY, v.id().toString(), 1).get(0).value())
        .getVideo().getVersion()).isEqualTo(2);
  }

  @Test
  void aLateTranscodingCompletedRescuesAFailedVideo() {
    VideoRecord v = video("o", VideoStatus.PROCESSING, now())
        .failed(com.bograh.streaming.video.domain.FailureReason.TIMED_OUT, "watchdog", now());
    repository.insert(v);

    assertThat(handler.transcodingCompleted(UUID.randomUUID(), completed(v))).isEqualTo(ResultOutcome.APPLIED);

    VideoRecord ready = reload(v);
    assertThat(ready.status()).isEqualTo(VideoStatus.READY);
    assertThat(ready.failureReason()).isNull();
    assertThat(ready.failureDetail()).isNull();
  }

  @Test
  void transcodingCompletedIsRejectedForDeletedExpiredReadyAndUnknownVideos() {
    for (VideoStatus status : new VideoStatus[] {VideoStatus.DELETED, VideoStatus.EXPIRED, VideoStatus.READY,
        VideoStatus.AWAITING_UPLOAD}) {
      VideoRecord v = insert(status);
      double before = rejected("TranscodingCompleted", status.name());

      assertThat(handler.transcodingCompleted(UUID.randomUUID(), completed(v))).isEqualTo(ResultOutcome.REJECTED);

      assertThat(reload(v)).isEqualTo(v);
      assertThat(rejected("TranscodingCompleted", status.name())).isEqualTo(before + 1);
    }
    VideoRecord missing = video("o", VideoStatus.PROCESSING, now());
    assertThat(handler.transcodingCompleted(UUID.randomUUID(), completed(missing))).isEqualTo(ResultOutcome.REJECTED);
  }

  @Test
  void aDuplicateEventIdChangesNothing() {
    VideoRecord v = insert(VideoStatus.PROCESSING);
    UUID eventId = UUID.randomUUID();
    handler.thumbnailGenerated(eventId, thumbnail(v));

    assertThat(handler.thumbnailGenerated(eventId, thumbnail(v))).isEqualTo(ResultOutcome.DUPLICATE);

    assertThat(reload(v).version()).isEqualTo(2);
  }

  @Test
  void transcodingFailedFailsAProcessingVideo() throws Exception {
    VideoRecord v = insert(VideoStatus.PROCESSING);

    assertThat(handler.transcodingFailed(UUID.randomUUID(), failed(v))).isEqualTo(ResultOutcome.APPLIED);

    VideoRecord failedVideo = reload(v);
    assertThat(failedVideo.status()).isEqualTo(VideoStatus.FAILED);
    assertThat(failedVideo.failureReason()).isEqualTo(com.bograh.streaming.video.domain.FailureReason.INVALID_INPUT);
    assertThat(failedVideo.failureDetail()).isEqualTo("not a video");
    assertThat(VideoProcessingFailed.parseFrom(
        awaitRecords(Topics.VIDEO_PROCESSING_FAILED, v.id().toString(), 1).get(0).value()).getVideo().getFailureReason())
        .isEqualTo(FailureReason.FAILURE_REASON_INVALID_INPUT);
  }

  @Test
  void transcodingFailedIsRejectedOutsideProcessing() {
    VideoRecord v = insert(VideoStatus.READY);

    assertThat(handler.transcodingFailed(UUID.randomUUID(), failed(v))).isEqualTo(ResultOutcome.REJECTED);

    assertThat(reload(v)).isEqualTo(v);
  }

  @Test
  void thumbnailGeneratedIsRecordedWithoutChangingTheStatus() throws Exception {
    for (VideoStatus status : new VideoStatus[] {VideoStatus.PROCESSING, VideoStatus.READY, VideoStatus.FAILED}) {
      VideoRecord v = insert(status);

      assertThat(handler.thumbnailGenerated(UUID.randomUUID(), thumbnail(v))).isEqualTo(ResultOutcome.APPLIED);

      VideoRecord withThumbnail = reload(v);
      assertThat(withThumbnail.status()).isEqualTo(status);
      assertThat(withThumbnail.thumbnailKey()).isEqualTo(v.id() + "/thumbnails/poster.jpg");
      assertThat(VideoDetailsChanged.parseFrom(
          awaitRecords(Topics.VIDEO_DETAILS_CHANGED, v.id().toString(), 1).get(0).value()).getVideo().getThumbnailKey())
          .isEqualTo(v.id() + "/thumbnails/poster.jpg");
    }
  }

  @Test
  void thumbnailGeneratedIsIgnoredForDeletedVideos() {
    VideoRecord v = insert(VideoStatus.DELETED);

    assertThat(handler.thumbnailGenerated(UUID.randomUUID(), thumbnail(v))).isEqualTo(ResultOutcome.IGNORED);

    assertThat(reload(v)).isEqualTo(v);
  }

  @Test
  void thumbnailFailedIsOnlyLogged() {
    VideoRecord v = insert(VideoStatus.PROCESSING);

    var outcome = handler.thumbnailFailed(ThumbnailFailed.newBuilder().setVideoId(v.id().toString())
        .setReason(FailureReason.FAILURE_REASON_PROCESSING_ERROR).setDetail("ffmpeg exit 1").build());

    assertThat(outcome).isEqualTo(ResultOutcome.IGNORED);
    assertThat(reload(v)).isEqualTo(v);
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=ResultHandlerTest`
Expected: compilation failure, because `ResultHandler` does not exist.

- [ ] **Step 2: Write `ResultOutcome` and `ResultHandler`**

```java
package com.bograh.streaming.video.consumer;

/** What a result did; returned for tests and logs. */
public enum ResultOutcome {
  /** The video changed and its event was written. */
  APPLIED,
  /** The inbox has already seen this event ID (ADR-0035). */
  DUPLICATE,
  /** The precondition failed (ADR-0042): logged and counted in video.results.rejected. */
  REJECTED,
  /** Nothing to do by design (thumbnail outcomes never change the lifecycle, ADR-0050). */
  IGNORED
}
```

```java
package com.bograh.streaming.video.consumer;

import com.bograh.streaming.contracts.mediaprocessing.v1.ThumbnailFailed;
import com.bograh.streaming.contracts.mediaprocessing.v1.ThumbnailGenerated;
import com.bograh.streaming.contracts.mediaprocessing.v1.TranscodingCompleted;
import com.bograh.streaming.contracts.mediaprocessing.v1.TranscodingFailed;
import com.bograh.streaming.messaging.consumer.PermanentEventException;
import com.bograh.streaming.messaging.inbox.Inbox;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.events.VideoEventWriter;
import com.bograh.streaming.video.events.VideoMessages;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Fans Media Processing's results back into the lifecycle (spec §4.5). */
@Service
public class ResultHandler {

  private static final Logger log = LoggerFactory.getLogger(ResultHandler.class);

  private final Inbox inbox;
  private final VideoRepository repository;
  private final VideoEventWriter events;
  private final MeterRegistry meters;
  private final Clock clock;

  public ResultHandler(Inbox inbox, VideoRepository repository, VideoEventWriter events, MeterRegistry meters,
      Clock clock) {
    this.inbox = inbox;
    this.repository = repository;
    this.events = events;
    this.meters = meters;
    this.clock = clock;
  }

  /** Accepted in PROCESSING or FAILED: a late success replaces a failure (ADR-0044). */
  @Transactional
  public ResultOutcome transcodingCompleted(UUID eventId, TranscodingCompleted event) {
    if (!inbox.firstDelivery(Topics.RESULTS_GROUP, eventId)) return ResultOutcome.DUPLICATE;
    Optional<VideoRecord> found = repository.lock(videoId(event.getVideoId()));
    String name = "TranscodingCompleted";
    if (found.isEmpty()) return reject(name, event.getVideoId(), null, event.getVideoVersion());
    VideoRecord video = found.get();
    if (video.status() != VideoStatus.PROCESSING && video.status() != VideoStatus.FAILED) {
      return reject(name, event.getVideoId(), video.status(), event.getVideoVersion());
    }
    VideoRecord ready = video.ready(event.getMasterPlaylistKey(), VideoMessages.renditions(event.getRenditionsList()),
        event.getDurationSeconds(), clock.instant());
    repository.update(ready);
    events.ready(ready);
    return ResultOutcome.APPLIED;
  }

  /** Accepted in PROCESSING only. */
  @Transactional
  public ResultOutcome transcodingFailed(UUID eventId, TranscodingFailed event) {
    if (!inbox.firstDelivery(Topics.RESULTS_GROUP, eventId)) return ResultOutcome.DUPLICATE;
    Optional<VideoRecord> found = repository.lock(videoId(event.getVideoId()));
    String name = "TranscodingFailed";
    if (found.isEmpty()) return reject(name, event.getVideoId(), null, event.getVideoVersion());
    VideoRecord video = found.get();
    if (video.status() != VideoStatus.PROCESSING) {
      return reject(name, event.getVideoId(), video.status(), event.getVideoVersion());
    }
    VideoRecord failed = video.failed(VideoMessages.reason(event.getReason()), event.getDetail(), clock.instant());
    repository.update(failed);
    events.processingFailed(failed);
    return ResultOutcome.APPLIED;
  }

  /** Recorded in PROCESSING, READY or FAILED; otherwise ignored (ADR-0050). */
  @Transactional
  public ResultOutcome thumbnailGenerated(UUID eventId, ThumbnailGenerated event) {
    if (!inbox.firstDelivery(Topics.RESULTS_GROUP, eventId)) return ResultOutcome.DUPLICATE;
    Optional<VideoRecord> found = repository.lock(videoId(event.getVideoId()));
    if (found.isEmpty()
        || !(found.get().status() == VideoStatus.PROCESSING || found.get().status() == VideoStatus.READY
            || found.get().status() == VideoStatus.FAILED)) {
      log.info("Ignoring ThumbnailGenerated for video {} (version {}) in state {}", event.getVideoId(),
          event.getVideoVersion(), found.map(v -> v.status().name()).orElse("UNKNOWN"));
      return ResultOutcome.IGNORED;
    }
    VideoRecord withThumbnail = found.get().withThumbnail(event.getThumbnailKey(), clock.instant());
    repository.update(withThumbnail);
    events.detailsChanged(withThumbnail);
    return ResultOutcome.APPLIED;
  }

  /** A missing thumbnail never changes the lifecycle (ADR-0050). */
  public ResultOutcome thumbnailFailed(ThumbnailFailed event) {
    log.warn("Thumbnail failed for video {} (version {}): {} {}", event.getVideoId(), event.getVideoVersion(),
        event.getReason(), event.getDetail());
    return ResultOutcome.IGNORED;
  }

  private ResultOutcome reject(String event, String videoId, VideoStatus status, long videoVersion) {
    String state = status == null ? "UNKNOWN" : status.name();
    log.warn("Rejected {} for video {} (version {}) in state {}", event, videoId, videoVersion, state);
    meters.counter("video.results.rejected", "event", event, "status", state).increment();
    return ResultOutcome.REJECTED;
  }

  private static UUID videoId(String raw) {
    try {
      return UUID.fromString(raw);
    } catch (IllegalArgumentException e) {
      throw new PermanentEventException("Invalid video_id '" + raw + "'", e);
    }
  }
}
```

Mark the `status` parameter of `reject` with `@org.jspecify.annotations.Nullable`.

Run: `cd video && ./mvnw -B -q test -Dtest=ResultHandlerTest`
Expected: PASS.

- [ ] **Step 3: Write the failing listener test**

`ResultsListenerTest.java`:

```java
package com.bograh.streaming.video.consumer;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static com.bograh.streaming.video.testsupport.KafkaTestSupport.publish;
import static com.bograh.streaming.video.testsupport.KafkaTestSupport.publishRaw;
import static com.bograh.streaming.video.testsupport.VideoFixtures.now;
import static com.bograh.streaming.video.testsupport.VideoFixtures.video;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.bograh.streaming.contracts.mediaprocessing.v1.ThumbnailGenerated;
import com.bograh.streaming.contracts.mediaprocessing.v1.TranscodingCompleted;
import com.bograh.streaming.messaging.consumer.DeadLetterHeaders;
import com.bograh.streaming.messaging.consumer.DeadLetterTopics;
import com.bograh.streaming.messaging.consumer.PermanentEventException;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;

class ResultsListenerTest extends IntegrationTest {

  @Autowired VideoRepository repository;
  @Autowired KafkaTemplate<String, byte[]> messagingKafkaTemplate;

  VideoRecord insertProcessing() {
    VideoRecord v = video("owner-" + UUID.randomUUID(), VideoStatus.PROCESSING, now());
    repository.insert(v);
    return v;
  }

  @Test
  void aTranscodingCompletedEventMakesTheVideoReady() {
    VideoRecord v = insertProcessing();

    publish(messagingKafkaTemplate, Topics.TRANSCODING_COMPLETED, v.id().toString(),
        TranscodingCompleted.newBuilder().setVideoId(v.id().toString()).setVideoVersion(1)
            .setMasterPlaylistKey(v.id() + "/hls/master.m3u8").setDurationSeconds(3).build());

    await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
        assertThat(repository.find(v.id()).orElseThrow().status()).isEqualTo(VideoStatus.READY));
  }

  @Test
  void aRedrivenThumbnailGeneratedIsProcessed() {
    VideoRecord v = insertProcessing();

    publish(messagingKafkaTemplate, DeadLetterTopics.redrive(Topics.THUMBNAIL_GENERATED, Topics.RESULTS_GROUP),
        v.id().toString(), ThumbnailGenerated.newBuilder().setVideoId(v.id().toString()).setVideoVersion(1)
            .setThumbnailKey(v.id() + "/thumbnails/poster.jpg").build());

    await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
        assertThat(repository.find(v.id()).orElseThrow().thumbnailKey()).isEqualTo(v.id() + "/thumbnails/poster.jpg"));
  }

  @Test
  void anUnparseablePayloadGoesStraightToTheGroupDlt() {
    String key = UUID.randomUUID().toString();

    publishRaw(messagingKafkaTemplate, Topics.TRANSCODING_COMPLETED, key, new byte[] {(byte) 0xff, 0x01},
        "streaming.mediaprocessing.v1.TranscodingCompleted");

    var dlt = awaitRecords(DeadLetterTopics.dlt(Topics.TRANSCODING_COMPLETED, Topics.RESULTS_GROUP), key, 1).get(0);
    assertThat(new String(dlt.headers().lastHeader(DeadLetterHeaders.ERROR_CLASS).value(), UTF_8))
        .isEqualTo(PermanentEventException.class.getName());
    assertThat(new String(dlt.headers().lastHeader(DeadLetterHeaders.ATTEMPTS).value(), UTF_8)).isEqualTo("1");
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=ResultsListenerTest`
Expected: FAIL. No listener exists yet, so the READY and DLT waits time out.

- [ ] **Step 4: Write `ResultsListener`**

```java
package com.bograh.streaming.video.consumer;

import com.bograh.streaming.contracts.mediaprocessing.v1.ThumbnailFailed;
import com.bograh.streaming.contracts.mediaprocessing.v1.ThumbnailGenerated;
import com.bograh.streaming.contracts.mediaprocessing.v1.TranscodingCompleted;
import com.bograh.streaming.contracts.mediaprocessing.v1.TranscodingFailed;
import com.bograh.streaming.messaging.consumer.DeadLetterTopics;
import com.bograh.streaming.messaging.consumer.PermanentEventException;
import com.bograh.streaming.messaging.headers.EventMetadata;
import com.bograh.streaming.video.events.Topics;
import com.google.protobuf.InvalidProtocolBufferException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Group {@code video}: the four result topics and their redrive topics (ADR-0056). Failures are retried
 * and then dead-lettered by the library's error handler; parse failures are permanent.
 */
@Component
class ResultsListener {

  private static final String REDRIVE = "." + Topics.RESULTS_GROUP + ".redrive";

  private final ResultHandler handler;

  ResultsListener(ResultHandler handler) {
    this.handler = handler;
  }

  @KafkaListener(id = "video-results", groupId = Topics.RESULTS_GROUP, topics = {
      Topics.TRANSCODING_COMPLETED, Topics.TRANSCODING_FAILED, Topics.THUMBNAIL_GENERATED, Topics.THUMBNAIL_FAILED,
      Topics.TRANSCODING_COMPLETED + REDRIVE, Topics.TRANSCODING_FAILED + REDRIVE,
      Topics.THUMBNAIL_GENERATED + REDRIVE, Topics.THUMBNAIL_FAILED + REDRIVE})
  void onResult(ConsumerRecord<String, byte[]> record) {
    EventMetadata metadata = EventMetadata.from(record);
    String topic = DeadLetterTopics.originalTopic(record.topic(), Topics.RESULTS_GROUP);
    if (record.value() == null) {
      throw new PermanentEventException("Unexpected null value on " + record.topic());
    }
    try {
      switch (topic) {
        case Topics.TRANSCODING_COMPLETED ->
            handler.transcodingCompleted(metadata.eventId(), TranscodingCompleted.parseFrom(record.value()));
        case Topics.TRANSCODING_FAILED ->
            handler.transcodingFailed(metadata.eventId(), TranscodingFailed.parseFrom(record.value()));
        case Topics.THUMBNAIL_GENERATED ->
            handler.thumbnailGenerated(metadata.eventId(), ThumbnailGenerated.parseFrom(record.value()));
        case Topics.THUMBNAIL_FAILED -> handler.thumbnailFailed(ThumbnailFailed.parseFrom(record.value()));
        default -> throw new PermanentEventException("Unexpected topic " + record.topic());
      }
    } catch (InvalidProtocolBufferException e) {
      throw new PermanentEventException("Unparseable payload on " + record.topic(), e);
    }
  }
}
```

- [ ] **Step 5: Run the tests**

Run: `cd video && ./mvnw -B -q test -Dtest='ResultHandlerTest,ResultsListenerTest'`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add video
git commit -m "feat(video): result consumer with inbox, preconditions and late success"
```

---

### Task 9: Upload cleanup consumer (group `video-upload-cleanup`)

**Files:**
- Create: `video/src/main/java/com/bograh/streaming/video/storage/UploadCleaner.java`
- Create: `video/src/main/java/com/bograh/streaming/video/consumer/UploadCleanupListener.java`
- Create: `video/src/main/java/com/bograh/streaming/video/consumer/ConsumerConfiguration.java`
- Test: `video/src/test/java/com/bograh/streaming/video/consumer/UploadCleanupTest.java`

**Interfaces:**
- Consumes:
  * from Task 4: `UploadStorage.abort/delete`, the `storageCircuitBreaker` bean;
  * from Task 2: `VideoRepository.find`;
  * from the library: `CircuitBreakerPartitionPauser.bind`;
  * the `ApiClient` test helper.
- Produces:
  * `UploadCleaner.clean(UUID videoId, @Nullable String multipartUploadId)`. It aborts the multipart upload if one is given, then deletes `{id}/source`. Missing objects and uploads count as success. Task 10 reuses it.
  * Listener id `video-upload-cleanup` on group `video-upload-cleanup`, paused while the storage breaker is open.

- [ ] **Step 1: Write the failing test**

`UploadCleanupTest.java`:

```java
package com.bograh.streaming.video.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.bograh.streaming.video.domain.StorageKeys;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.storage.UploadStorage;
import com.bograh.streaming.video.testsupport.ApiClient;
import com.bograh.streaming.video.testsupport.Containers;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.json.JsonMapper;

class UploadCleanupTest extends IntegrationTest {

  @Autowired MockMvc mvc;
  @Autowired JsonMapper json;
  @Autowired VideoRepository repository;
  @Autowired UploadStorage storage;
  @Autowired CircuitBreaker storageCircuitBreaker;
  @Autowired KafkaListenerEndpointRegistry registry;
  ApiClient api;
  String owner;

  @BeforeEach
  void setUp() {
    api = new ApiClient(mvc, json);
    owner = "owner-" + UUID.randomUUID();
  }

  boolean uploadListed(String key, String uploadId) {
    return Containers.s3().listMultipartUploads(r -> r.bucket(Containers.UPLOADS_BUCKET).prefix(key)).uploads()
        .stream().anyMatch(u -> u.uploadId().equals(uploadId));
  }

  @Test
  void deletingAnUnfinishedUploadAbortsIt() throws Exception {
    var created = api.createVideo(owner, 4);
    UUID id = UUID.fromString(created.get("video").get("id").asString());
    api.upload(created, "abcd".getBytes());
    String key = StorageKeys.source(id);
    String uploadId = repository.find(id).orElseThrow().multipartUploadId();
    assertThat(uploadListed(key, uploadId)).isTrue();

    api.send(delete("/videos/{id}", id).header("X-User-Id", owner)).andExpect(status().isNoContent());

    await().atMost(Duration.ofSeconds(30)).until(() -> !uploadListed(key, uploadId));
  }

  @Test
  void deletingAnUploadedVideoDeletesTheSource() throws Exception {
    UUID id = api.uploadedVideo(owner, "some bytes".getBytes());
    assertThat(storage.size(StorageKeys.source(id))).isPresent();

    api.send(delete("/videos/{id}", id).header("X-User-Id", owner)).andExpect(status().isNoContent());

    await().atMost(Duration.ofSeconds(30)).until(() -> storage.size(StorageKeys.source(id)).isEmpty());
  }

  @Test
  void theListenerPausesWhileTheStorageBreakerIsOpen() {
    var container = registry.getListenerContainer("video-upload-cleanup");
    assertThat(container).isNotNull();
    try {
      storageCircuitBreaker.transitionToForcedOpenState();
      await().atMost(Duration.ofSeconds(10)).until(container::isPauseRequested);
    } finally {
      storageCircuitBreaker.transitionToClosedState();
    }
    await().atMost(Duration.ofSeconds(10)).until(() -> !container.isPauseRequested());
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=UploadCleanupTest`
Expected: FAIL. With no listener, the first two waits time out, and `getListenerContainer` returns null.

- [ ] **Step 2: Write `UploadCleaner`**

```java
package com.bograh.streaming.video.storage;

import com.bograh.streaming.video.domain.StorageKeys;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Component;

/** Removes a video's raw upload: any unfinished multipart upload, then the source object (ADR-0102). */
@Component
public class UploadCleaner {

  private final UploadStorage storage;

  public UploadCleaner(UploadStorage storage) {
    this.storage = storage;
  }

  /** Idempotent: missing uploads and objects count as success. */
  public void clean(UUID videoId, @Nullable String multipartUploadId) {
    String key = StorageKeys.source(videoId);
    if (multipartUploadId != null) {
      storage.abort(key, multipartUploadId);
    }
    storage.delete(key);
  }
}
```

- [ ] **Step 3: Write the listener and the pauser binding**

```java
package com.bograh.streaming.video.consumer;

import com.bograh.streaming.contracts.video.v1.VideoDeleted;
import com.bograh.streaming.messaging.consumer.PermanentEventException;
import com.bograh.streaming.messaging.headers.EventMetadata;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.storage.UploadCleaner;
import com.google.protobuf.InvalidProtocolBufferException;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Video removes its own raw upload by consuming its own VideoDeleted (ADR-0102). */
@Component
class UploadCleanupListener {

  static final String LISTENER_ID = "video-upload-cleanup";

  private final VideoRepository repository;
  private final UploadCleaner cleaner;

  UploadCleanupListener(VideoRepository repository, UploadCleaner cleaner) {
    this.repository = repository;
    this.cleaner = cleaner;
  }

  @KafkaListener(id = LISTENER_ID, groupId = Topics.UPLOAD_CLEANUP_GROUP, topics = {
      Topics.VIDEO_DELETED, Topics.VIDEO_DELETED + "." + Topics.UPLOAD_CLEANUP_GROUP + ".redrive"})
  void onVideoDeleted(ConsumerRecord<String, byte[]> record) {
    EventMetadata.from(record); // malformed headers are permanent
    if (record.value() == null) {
      throw new PermanentEventException("Unexpected null value on " + record.topic());
    }
    UUID id;
    try {
      id = UUID.fromString(VideoDeleted.parseFrom(record.value()).getVideo().getVideoId());
    } catch (InvalidProtocolBufferException | IllegalArgumentException e) {
      throw new PermanentEventException("Unparseable VideoDeleted on " + record.topic(), e);
    }
    // The row is kept as a tombstone, so the multipart upload id is still known.
    cleaner.clean(id, repository.find(id).map(VideoRecord::multipartUploadId).orElse(null));
  }
}
```

```java
package com.bograh.streaming.video.consumer;

import com.bograh.streaming.messaging.consumer.CircuitBreakerPartitionPauser;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

@Configuration(proxyBeanMethods = false)
class ConsumerConfiguration {

  /** The cleanup listener calls S3: pause it while storage is down instead of burning retries (ADR-0036). */
  @Bean
  SmartInitializingSingleton pauseUploadCleanupWhileStorageIsDown(CircuitBreaker storageCircuitBreaker,
      KafkaListenerEndpointRegistry registry) {
    return () -> CircuitBreakerPartitionPauser.bind(storageCircuitBreaker, registry, UploadCleanupListener.LISTENER_ID);
  }
}
```

- [ ] **Step 4: Run the tests**

Run: `cd video && ./mvnw -B -q test -Dtest=UploadCleanupTest`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add video
git commit -m "feat(video): upload cleanup consumer paused on storage outage"
```

---

### Task 10: Orphan sweeper and processing watchdog

**Files:**
- Create: `video/src/main/java/com/bograh/streaming/video/sweeper/OrphanSweeper.java`
- Create: `video/src/main/java/com/bograh/streaming/video/sweeper/Watchdog.java`
- Create: `video/src/main/java/com/bograh/streaming/video/sweeper/SweeperConfiguration.java`
- Test: `video/src/test/java/com/bograh/streaming/video/sweeper/OrphanSweeperTest.java`
- Test: `video/src/test/java/com/bograh/streaming/video/sweeper/WatchdogTest.java`

**Interfaces:**
- Consumes:
  * from Task 2: `VideoRepository.claimOrphans/claimStuck/update`;
  * from Task 3: `VideoEventWriter.expired/processingFailed`;
  * from Task 9: `UploadCleaner.clean`;
  * from Task 5: `VideoProperties`;
  * from the library: `PeriodicTask`.
- Produces:
  * `OrphanSweeper.sweep() → int` (the number expired) and `Watchdog.sweep() → int` (the number failed)
  * `PeriodicTask` beans `video-orphan-sweeper` and `video-watchdog`

Each sweeper processes batches of `batchSize` rows, one transaction per batch, until a batch comes back short. The orphan sweeper cleans storage for each claimed row inside the batch's transaction. If cleaning a row fails, that row stays AWAITING_UPLOAD, its lock is released at commit, and the next run retries it. In that case the current run also stops early, so it does not spin.

- [ ] **Step 1: Write the failing tests**

`OrphanSweeperTest.java`:

```java
package com.bograh.streaming.video.sweeper;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.contracts.video.v1.Video;
import com.bograh.streaming.video.domain.StorageKeys;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.testsupport.ApiClient;
import com.bograh.streaming.video.testsupport.Containers;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.json.JsonMapper;

class OrphanSweeperTest extends IntegrationTest {

  @Autowired OrphanSweeper sweeper;
  @Autowired VideoRepository repository;
  @Autowired JdbcClient jdbc;
  @Autowired MockMvc mvc;
  @Autowired JsonMapper json;
  @Autowired CircuitBreaker storageCircuitBreaker;
  ApiClient api;
  String owner;

  @BeforeEach
  void setUp() {
    api = new ApiClient(mvc, json);
    owner = "owner-" + UUID.randomUUID();
  }

  /** A real AWAITING_UPLOAD video with a started multipart upload, backdated by {@code age}. */
  UUID awaitingUpload(Duration age) {
    UUID id = UUID.fromString(api.createVideo(owner, 4).get("video").get("id").asString());
    jdbc.sql("update videos set created_at = :t where id = :id")
        .param("t", Instant.now().minus(age).atOffset(ZoneOffset.UTC)).param("id", id).update();
    return id;
  }

  boolean uploadListed(UUID id, String uploadId) {
    return Containers.s3().listMultipartUploads(r -> r.bucket(Containers.UPLOADS_BUCKET).prefix(StorageKeys.source(id)))
        .uploads().stream().anyMatch(u -> u.uploadId().equals(uploadId));
  }

  @Test
  void expiresOldAwaitingUploadsAbortsTheirUploadAndWritesTheState() throws Exception {
    UUID old = awaitingUpload(Duration.ofHours(25));
    UUID fresh = awaitingUpload(Duration.ofHours(1));
    String uploadId = repository.find(old).orElseThrow().multipartUploadId();

    assertThat(sweeper.sweep()).isGreaterThanOrEqualTo(1);

    VideoRecord expired = repository.find(old).orElseThrow();
    assertThat(expired.status()).isEqualTo(VideoStatus.EXPIRED);
    assertThat(expired.version()).isEqualTo(2);
    assertThat(uploadListed(old, uploadId)).isFalse();
    assertThat(Video.parseFrom(awaitRecords(Topics.VIDEO_STATE, old.toString(), 2).get(1).value()).getStatus().name())
        .isEqualTo("VIDEO_STATUS_EXPIRED");
    assertThat(repository.find(fresh).orElseThrow().status()).isEqualTo(VideoStatus.AWAITING_UPLOAD);
  }

  @Test
  void aVideoWhoseCleanupFailsStaysForTheNextRun() {
    UUID old = awaitingUpload(Duration.ofHours(30));
    try {
      storageCircuitBreaker.transitionToForcedOpenState();

      sweeper.sweep();

      assertThat(repository.find(old).orElseThrow().status()).isEqualTo(VideoStatus.AWAITING_UPLOAD);
    } finally {
      storageCircuitBreaker.transitionToClosedState();
    }

    sweeper.sweep();

    assertThat(repository.find(old).orElseThrow().status()).isEqualTo(VideoStatus.EXPIRED);
  }
}
```

`WatchdogTest.java`:

```java
package com.bograh.streaming.video.sweeper;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static com.bograh.streaming.video.testsupport.VideoFixtures.now;
import static com.bograh.streaming.video.testsupport.VideoFixtures.video;
import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.contracts.video.v1.VideoProcessingFailed;
import com.bograh.streaming.video.domain.FailureReason;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class WatchdogTest extends IntegrationTest {

  @Autowired Watchdog watchdog;
  @Autowired VideoRepository repository;

  VideoRecord processingFor(Duration age) {
    VideoRecord v = video("owner-" + UUID.randomUUID(), VideoStatus.PROCESSING, now().minus(age));
    repository.insert(v);
    return v;
  }

  @Test
  void failsVideosProcessingForMoreThanTwoHoursWithTimedOut() throws Exception {
    VideoRecord stuck = processingFor(Duration.ofHours(3));
    VideoRecord recent = processingFor(Duration.ofMinutes(30));

    assertThat(watchdog.sweep()).isGreaterThanOrEqualTo(1);

    VideoRecord failed = repository.find(stuck.id()).orElseThrow();
    assertThat(failed.status()).isEqualTo(VideoStatus.FAILED);
    assertThat(failed.failureReason()).isEqualTo(FailureReason.TIMED_OUT);
    assertThat(failed.version()).isEqualTo(2);
    assertThat(VideoProcessingFailed.parseFrom(
        awaitRecords(Topics.VIDEO_PROCESSING_FAILED, stuck.id().toString(), 1).get(0).value()).getVideo()
        .getFailureReason().name()).isEqualTo("FAILURE_REASON_TIMED_OUT");
    assertThat(repository.find(recent.id()).orElseThrow().status()).isEqualTo(VideoStatus.PROCESSING);
  }

  @Test
  void drainsMoreThanOneBatch() {
    List<VideoRecord> stuck = new ArrayList<>();
    for (int i = 0; i < 101; i++) stuck.add(processingFor(Duration.ofHours(5)));

    assertThat(watchdog.sweep()).isGreaterThanOrEqualTo(101);

    assertThat(stuck).allSatisfy(v ->
        assertThat(repository.find(v.id()).orElseThrow().status()).isEqualTo(VideoStatus.FAILED));
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest='OrphanSweeperTest,WatchdogTest'`
Expected: compilation failure, because `OrphanSweeper` and `Watchdog` do not exist.

- [ ] **Step 2: Write `OrphanSweeper`**

```java
package com.bograh.streaming.video.sweeper;

import com.bograh.streaming.video.config.VideoProperties;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.events.VideoEventWriter;
import com.bograh.streaming.video.storage.UploadCleaner;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Expires uploads that never completed (ADR-0007, ADR-0101): AWAITING_UPLOAD older than 24 h becomes
 * EXPIRED, after its multipart upload is aborted and any object deleted. Only the state is written.
 */
@Component
public class OrphanSweeper {

  private static final Logger log = LoggerFactory.getLogger(OrphanSweeper.class);

  private final VideoRepository repository;
  private final UploadCleaner cleaner;
  private final VideoEventWriter events;
  private final VideoProperties.Orphans settings;
  private final TransactionTemplate tx;
  private final Clock clock;

  public OrphanSweeper(VideoRepository repository, UploadCleaner cleaner, VideoEventWriter events,
      VideoProperties props, TransactionTemplate tx, Clock clock) {
    this.repository = repository;
    this.cleaner = cleaner;
    this.events = events;
    this.settings = props.orphans();
    this.tx = tx;
    this.clock = clock;
  }

  /** Returns how many videos were expired. */
  public int sweep() {
    int total = 0;
    while (true) {
      Batch batch = tx.execute(status -> expireBatch());
      total += batch.expired();
      if (batch.claimed() < settings.batchSize() || batch.expired() < batch.claimed()) {
        return total;
      }
    }
  }

  private Batch expireBatch() {
    Instant now = clock.instant();
    List<VideoRecord> claimed = repository.claimOrphans(now.minus(settings.expireAfter()), settings.batchSize());
    int expired = 0;
    for (VideoRecord video : claimed) {
      try {
        cleaner.clean(video.id(), video.multipartUploadId());
      } catch (RuntimeException e) {
        log.warn("Could not clean up the upload of video {}; will retry on the next run", video.id(), e);
        continue;
      }
      VideoRecord expiredVideo = video.expired(now);
      repository.update(expiredVideo);
      events.expired(expiredVideo);
      expired++;
    }
    return new Batch(claimed.size(), expired);
  }

  private record Batch(int claimed, int expired) {}
}
```

- [ ] **Step 3: Write `Watchdog`**

```java
package com.bograh.streaming.video.sweeper;

import com.bograh.streaming.video.config.VideoProperties;
import com.bograh.streaming.video.domain.FailureReason;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.events.VideoEventWriter;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Fails videos stuck in PROCESSING (ADR-0044, ADR-0095). A transcoding result arriving later still makes
 * the video READY.
 */
@Component
public class Watchdog {

  private final VideoRepository repository;
  private final VideoEventWriter events;
  private final VideoProperties.Watchdog settings;
  private final TransactionTemplate tx;
  private final Clock clock;

  public Watchdog(VideoRepository repository, VideoEventWriter events, VideoProperties props,
      TransactionTemplate tx, Clock clock) {
    this.repository = repository;
    this.events = events;
    this.settings = props.watchdog();
    this.tx = tx;
    this.clock = clock;
  }

  /** Returns how many videos were failed. */
  public int sweep() {
    int total = 0;
    while (true) {
      int failed = tx.execute(status -> failBatch());
      total += failed;
      if (failed < settings.batchSize()) return total;
    }
  }

  private int failBatch() {
    Instant now = clock.instant();
    List<VideoRecord> stuck = repository.claimStuck(now.minus(settings.threshold()), settings.batchSize());
    for (VideoRecord video : stuck) {
      VideoRecord failed = video.failed(FailureReason.TIMED_OUT,
          "No transcoding result within " + settings.threshold(), now);
      repository.update(failed);
      events.processingFailed(failed);
    }
    return stuck.size();
  }
}
```

- [ ] **Step 4: Schedule them**

```java
package com.bograh.streaming.video.sweeper;

import com.bograh.streaming.messaging.support.PeriodicTask;
import com.bograh.streaming.video.config.VideoProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Both sweepers run on every instance; SKIP LOCKED keeps them from claiming the same rows (spec §4.6). */
@Configuration(proxyBeanMethods = false)
class SweeperConfiguration {

  @Bean
  PeriodicTask orphanSweeperTask(OrphanSweeper sweeper, VideoProperties props) {
    return new PeriodicTask("video-orphan-sweeper", props.orphans().interval(), sweeper::sweep);
  }

  @Bean
  PeriodicTask watchdogTask(Watchdog watchdog, VideoProperties props) {
    return new PeriodicTask("video-watchdog", props.watchdog().interval(), watchdog::sweep);
  }
}
```

- [ ] **Step 5: Run the tests**

Run: `cd video && ./mvnw -B -q test -Dtest='OrphanSweeperTest,WatchdogTest'`
Expected: PASS.

- [ ] **Step 6: Run everything**

Run: `cd video && ./mvnw -B -q test`
Expected: PASS. The sweepers act on every matching row in the shared database, and tests assert only on their own rows, so this is safe.

- [ ] **Step 7: Commit**

```bash
git add video
git commit -m "feat(video): orphan sweeper and processing watchdog"
```

---

### Task 11: Telemetry, trace propagation, Docker image and README

**Files:**
- Modify: `video/pom.xml` (add `spring-boot-starter-opentelemetry`)
- Modify: `video/src/main/resources/application.yaml` (management OTLP settings)
- Test: `video/src/test/java/com/bograh/streaming/video/TracePropagationTest.java`
- Modify: `libs/java/messaging/src/main/java/com/bograh/streaming/messaging/tracing/TraceContextCodec.java`
- Modify: `libs/java/messaging/src/main/java/com/bograh/streaming/messaging/autoconfigure/MessagingAutoConfiguration.java`
- Test: `libs/java/messaging/src/test/java/com/bograh/streaming/messaging/autoconfigure/TraceContextCodecWiringTest.java`
- Create: `video/Dockerfile`, `.dockerignore`
- Create: `video/README.md`
- Modify: `.github/workflows/video.yml` (add the image build job)

**Interfaces:**
- Consumes: everything above.
- Produces:
  * the library's `TraceContextCodec` uses the application's `OpenTelemetry` bean when there is one, and falls back to `GlobalOpenTelemetry`
  * the image `video` (port 8080, health at `/actuator/health`), which 1d's compose builds with `docker build -f video/Dockerfile .` from the repository root

**Why the library changes:** `TraceContextCodec` reads `GlobalOpenTelemetry`. Spring Boot's OpenTelemetry starter creates an `OpenTelemetry` bean, but it does not register that bean as the global instance. Without the change, outbox rows would get no `traceparent` and traces would break at Kafka (ADR-0068). Step 2 proves this before Step 4 fixes it.

- [ ] **Step 1: Add the starter and the settings**

In `video/pom.xml`, add the following after `spring-boot-starter-actuator`:

```xml
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-opentelemetry</artifactId>
    </dependency>
```

In `application.yaml`, replace the `management` block with this one. These property names are the ones in the Boot 4.1.2 configuration metadata.

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info
  tracing:
    sampling:
      probability: 1.0
  opentelemetry:
    tracing:
      export:
        otlp:
          endpoint: http://localhost:4318/v1/traces # compose: http://lgtm:4318/v1/traces
  otlp:
    metrics:
      export:
        url: http://localhost:4318/v1/metrics # compose: http://lgtm:4318/v1/metrics
```

- [ ] **Step 2: Write the failing trace test**

`video/src/test/java/com/bograh/streaming/video/TracePropagationTest.java`:

```java
package com.bograh.streaming.video;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.bograh.streaming.messaging.headers.EventHeaders;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.testsupport.ApiClient;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.json.JsonMapper;

/** ADR-0068: the trace of an HTTP request continues through the outbox into Kafka. */
class TracePropagationTest extends IntegrationTest {

  static final String TRACE_ID = "0af7651916cd43dd8448eb211c80319c";

  @Autowired MockMvc mvc;
  @Autowired JsonMapper json;

  @Test
  void anIncomingTraceparentReachesTheOutboxRecord() throws Exception {
    ApiClient api = new ApiClient(mvc, json);
    var result = api.send(post("/videos").header("X-User-Id", "tracer")
            .header("traceparent", "00-" + TRACE_ID + "-b7ad6b7169203331-01")
            .contentType(MediaType.APPLICATION_JSON)
            .content("{\"title\":\"t\",\"sizeBytes\":1,\"contentType\":\"video/mp4\"}"))
        .andExpect(status().isCreated());
    String id = api.json(result).get("video").get("id").asString();

    var record = awaitRecords(Topics.VIDEO_STATE, id, 1).get(0);
    var traceparent = record.headers().lastHeader(EventHeaders.TRACEPARENT);
    assertThat(traceparent).as("traceparent header").isNotNull();
    assertThat(new String(traceparent.value(), UTF_8)).contains(TRACE_ID);
  }
}
```

Run: `cd video && ./mvnw -B -q test -Dtest=TracePropagationTest`
Expected: FAIL with `traceparent header` null. If it passes, Boot registered the global instance after all. In that case skip Steps 3–5, say so in your report, and continue at Step 6.

- [ ] **Step 3: Write the failing library test**

`libs/java/messaging/src/test/java/com/bograh/streaming/messaging/autoconfigure/TraceContextCodecWiringTest.java`:

```java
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
```

Run: `cd libs/java/messaging && ./mvnw -B -q test -Dtest=TraceContextCodecWiringTest`
Expected: compilation failure, because `traceContextCodec` takes no arguments.

- [ ] **Step 4: Make the codec and the auto-configuration use the bean**

In `TraceContextCodec.java`, add a factory that resolves a propagator lazily. Keep the existing constructors.

```java
  /** Resolves the propagator on every call from {@code propagator}, e.g. an application bean. */
  public static TraceContextCodec from(Supplier<TextMapPropagator> propagator) {
    return new TraceContextCodec(propagator, true);
  }

  private TraceContextCodec(Supplier<TextMapPropagator> propagator, boolean lazy) {
    this.propagator = propagator;
  }
```

In `MessagingAutoConfiguration.java`, replace the `traceContextCodec()` bean method with the version below. The new imports are `io.opentelemetry.api.GlobalOpenTelemetry`, `io.opentelemetry.api.OpenTelemetry` and `org.springframework.beans.factory.ObjectProvider`.

```java
  /**
   * Prefers the application's OpenTelemetry bean: Spring Boot's OpenTelemetry starter does not register
   * it as GlobalOpenTelemetry, so reading the global would capture no trace context (ADR-0068).
   */
  @Bean
  public TraceContextCodec traceContextCodec(ObjectProvider<OpenTelemetry> openTelemetry) {
    return TraceContextCodec.from(() ->
        openTelemetry.getIfAvailable(GlobalOpenTelemetry::get).getPropagators().getTextMapPropagator());
  }
```

Update the library README's "What you get" table row about record headers. Append: "`traceparent` comes from the application's `OpenTelemetry` bean when there is one (Boot's OpenTelemetry starter), otherwise from `GlobalOpenTelemetry`."

Run: `cd libs/java/messaging && ./mvnw -B -q verify`
Expected: PASS for every library test.

- [ ] **Step 5: Reinstall the library and rerun the trace test**

Run: `(cd libs/java/messaging && ./mvnw -B -q install -DskipTests) && (cd video && ./mvnw -B -q test -Dtest=TracePropagationTest)`
Expected: PASS.

- [ ] **Step 6: Write the Docker image**

`video/Dockerfile`:

```dockerfile
# syntax=docker/dockerfile:1
# Build from the repository root: docker build -f video/Dockerfile .
# The contracts jar and the messaging library are built first (ADR-0041).
FROM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY contracts/proto contracts/proto
COPY contracts/java contracts/java
COPY libs/java/messaging libs/java/messaging
COPY video video
RUN --mount=type=cache,target=/root/.m2 \
    (cd contracts/java && ./mvnw -B -q install -DskipTests) \
 && (cd libs/java/messaging && ./mvnw -B -q install -DskipTests) \
 && (cd video && ./mvnw -B -q package -DskipTests)

FROM eclipse-temurin:25-jre
RUN useradd --system --no-create-home video
COPY --from=build /src/video/target/video.jar /app/video.jar
USER video
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/video.jar"]
```

`.dockerignore` at the repository root:

```
**/target
**/node_modules
.git
.superpowers
```

Run: `docker build -f video/Dockerfile -t video:dev .`
Expected: the build succeeds. Then check the image starts and fails only because it cannot reach its dependencies:

Run: `timeout 40 docker run --rm video:dev 2>&1 | grep -m1 -E "Connection refused|Started VideoApplication|APPLICATION FAILED" || true`
Expected: a connection error to `localhost:5432` (no database inside the container). That shows the jar and the JVM work. The full stack runs in 1d.

- [ ] **Step 7: Build the image in CI**

Append this job to `.github/workflows/video.yml`:

```yaml
  image:
    runs-on: ubuntu-latest
    timeout-minutes: 20
    steps:
      - uses: actions/checkout@v5
      - run: docker build -f video/Dockerfile -t video:ci .
```

- [ ] **Step 8: Write `video/README.md`**

```markdown
# video

The Video service (spec `docs/superpowers/specs/2026-10-23-phase-1-video-pipeline-design.md` §4): uploads,
the video lifecycle, the catalogue, and the consumers and sweepers that drive it.

## Run the tests

Docker must be running (Testcontainers starts Postgres, Kafka and SeaweedFS).

    (cd contracts/java && ./mvnw -B -q install -DskipTests)
    (cd libs/java/messaging && ./mvnw -B -q install -DskipTests)
    cd video && ./mvnw -B verify

## Run locally

Start the stack (`deploy/compose/up.sh`), then `./mvnw spring-boot:run`. The defaults point at the
compose host ports. The image: `docker build -f video/Dockerfile .` from the repository root.

## API

Identity comes from the gateway's `X-User-Id` and `X-User-Roles` headers (provisional, spec §4.2).
Errors are RFC 9457 problem details.

| Method and path | Who | Result |
|---|---|---|
| `POST /videos` | user | 201: the video and pre-signed part URLs |
| `POST /videos/{id}/complete-upload` | owner | 202: PROCESSING |
| `GET /videos/{id}` | public if READY, else owner | the video |
| `GET /videos?cursor=&limit=` | public | READY videos, newest first (`limit` ≤ 50, default 20) |
| `GET /me/videos?cursor=&limit=` | user | the caller's videos except DELETED |
| `PATCH /videos/{id}` | owner | changed details |
| `DELETE /videos/{id}` | owner | 204 |
| `GET /videos/{id}/playback` | public | `{url: "/media/{id}/hls/master.m3u8"}` when READY |

## Events

Every change writes its event and the full state (`video.video-state.v1`, compacted) through the
outbox. A deletion writes a tombstone. It consumes the media-processing results (group `video`) and its
own `VideoDeleted` (group `video-upload-cleanup`, ADR-0102).

## Settings

| Property | Default | ADR |
|---|---|---|
| `streaming.storage.endpoint` | `http://localhost:8333` | |
| `streaming.storage.public-endpoint` | `http://localhost:8333` (pre-signed URLs) | |
| `streaming.video.upload.max-size` / `part-size` / `max-parts` / `url-ttl` | 2GB / 64MB / 32 / 1h | 0101 |
| `streaming.video.orphans.expire-after` / `interval` / `batch-size` | 24h / 15m / 100 | 0101 |
| `streaming.video.watchdog.threshold` / `interval` / `batch-size` | 2h / 1m / 100 | 0095 |
```

- [ ] **Step 9: Run everything**

Run: `cd video && ./mvnw -B verify`
Expected: BUILD SUCCESS.

- [ ] **Step 10: Commit**

```bash
git add video .dockerignore .github/workflows/video.yml libs/java/messaging
git commit -m "feat(video): OpenTelemetry export, trace propagation through the outbox, image and README"
```
