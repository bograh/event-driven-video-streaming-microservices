# Phase 1d — Gateway, compose wiring and the pipeline end-to-end test: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the gateway (spec `docs/superpowers/specs/2026-10-23-phase-1-video-pipeline-design.md` §6), then wire Video, Media Processing and the gateway into the compose stack, and prove the whole pipeline with an end-to-end script and CI (§7).

**Architecture:**
* `gateway/` is a Spring Cloud Gateway (WebFlux) application on Spring Boot 4.0.9 and Spring Cloud 2025.1.4 (ADR-0106). Package `com.bograh.streaming.gateway`:
  * `resilience`: the ADR-0086/ADR-0110 breaker defaults for every breaker, and the 503 fallback route;
  * `identity`: the always-on filter that strips client `X-User-*` headers;
  * `dev`: the dev-profile-only stub identity and HLS test player;
  * `media`: the `/media/{videoId}/**` handler that streams from the `media` bucket with `S3AsyncClient`;
  * `web`: RFC 9457 problem responses.
* The Video route (`/videos/**`, `/me/videos/**`) is declared in `application.yaml` with a `CircuitBreaker` filter. `/media`, `/dev/player` and `/fallback/video` are WebFlux router functions.
* Compose gains `video`, `transcoder`, `thumbnailer` and `gateway` under an opt-in `apps` profile (ADR-0108). `tests/e2e/pipeline.sh` drives the real stack through the gateway.

**Tech Stack:** Java 25, Spring Boot 4.0.9, Spring Cloud 2025.1.4 (Gateway 5.0.4, CircuitBreaker 5.0.3 with Resilience4j), AWS SDK v2 2.57.3 (`S3AsyncClient` on Netty), Testcontainers (SeaweedFS 4.48), reactor-netty test doubles, Bash + curl + jq + ffmpeg for the end-to-end test, GitHub Actions.

## Global Constraints

* Gateway: Spring Boot **4.0.9**, Spring Cloud **2025.1.4**, `spring-cloud-starter-gateway-server-webflux`. This amends ADR-0039 for the gateway only, so no other service changes version (ADR-0106).
* The gateway shares no code with other services. It does not use `libs/java/messaging` or the contracts.
* Maven coordinates `com.bograh.streaming:gateway:0.1.0-SNAPSHOT`, `<finalName>gateway</finalName>`. Java package `com.bograh.streaming.gateway`.
* The gateway listens on **8081** (8080 on the host is Kafbat). Compose publishes `127.0.0.1:8081:8081`. No other application service publishes a host port (ADR-0017, ADR-0108).
* Gateway properties use the `spring.cloud.gateway.server.webflux.*` prefix. The old `spring.cloud.gateway.*` route prefix is not used.
* Routes (spec §6.2):
  * `/videos/**` and `/me/videos/**` go to Video at `${streaming.gateway.video-uri}`: `http://localhost:8080` by default, `http://video:8080` in compose.
  * `/media/{videoId}/**`: GET and HEAD only, otherwise 405 with `Allow: GET, HEAD`.
  * `/dev/player`: dev profile only.
* Route resilience (ADR-0110):
  * One Resilience4j breaker per route with the ADR-0086 values: COUNT_BASED window 20, minimum 10 calls, 50 % failure rate, slow calls over 5 s at a 50 % slow-call rate, 30 s open, 3 half-open calls, automatic transition to half-open.
  * A **10 s** time limit (`streaming.gateway.resilience.timeout`).
  * Responses with status 500, 502, 503 or 504 count as failures, and so do connection errors and timeouts. 4xx responses do not.
  * **No retries.**
  * The fallback is `503` `application/problem+json` with `Retry-After: 30`.
* Identity (spec §6.3):
  * **Always:** every request header whose name starts with `X-User-` (case-insensitive) is removed before routing.
  * **Dev profile only:** the stub adds `X-User-Id` and `X-User-Roles` (comma-separated) for the configured user. The default is `dev-user-1` with `user`.
  * The `X-Dev-User` request header picks another configured user (`dev-user-2` with `user`, `dev-admin` with `user,admin`). `X-Dev-User: none` sends no identity. An unknown user gets 400.
  * `X-Dev-User` is never forwarded when the dev profile is on.
* Every bean in package `com.bograh.streaming.gateway.dev` is registered only by a `@Profile("dev")` configuration. A test scans the package and fails the build otherwise (spec §6.3, architecture spec §4.4).
* `/media` (ADR-0049, ADR-0077, ADR-0111):
  * The key is the raw path after `/media/`. Its first segment must be a canonical lower-case UUID. At least one more segment must follow, and every later segment must match `[A-Za-z0-9][A-Za-z0-9._-]*`, so there is no `.`, `..`, empty segment, `%`-escape or backslash. Anything else gets 400.
  * Objects are read only from the `media` bucket.
  * `Range` is passed through (206 with `Content-Range`). `If-None-Match` and `If-Modified-Since` are passed through (304). A missing object gets 404, an unsatisfiable range 416, and 412 is passed through.
  * The response carries `Content-Type` from the object (default `application/octet-stream`), `Content-Length`, `ETag`, `Last-Modified` and `Accept-Ranges: bytes`.
  * `Cache-Control` is `no-cache` for keys ending in `.m3u8`, otherwise `public, max-age=3600`.
  * Storage calls run in the `media` breaker (same defaults and time limit). Storage 304/404/412/416 answers are not failures. Any other storage error, a timeout or an open breaker gets 503 problem with `Retry-After: 30`.
* S3 client: path-style addressing, checksum calculation and validation `WHEN_REQUIRED`, Netty connect timeout 2 s. Credentials `devaccesskey`/`devsecretkey`, region `us-east-1`.
* Dev player (ADR-0100, ADR-0109): `src/main/resources/dev/player.html` (never under `static/`). It loads `https://cdn.jsdelivr.net/npm/hls.js@1.7.3/dist/hls.min.js` with `integrity="sha384-cciJ0zi8d1uMKC2zJd7jvPY4HQt7W4ByUI/FlMkltvBi31aW61rcpVBhpmW8/NwX"` and `crossorigin="anonymous"`.
* Telemetry: `spring-boot-starter-opentelemetry`, sampling 1.0, OTLP traces to `http://localhost:4318/v1/traces` and metrics to `http://localhost:4318/v1/metrics` (compose: `http://lgtm:4318/...`). Tests disable export with `management.tracing.export.otlp.enabled=false` and `management.otlp.metrics.export.enabled=false`.
* Compose (ADR-0108): the four services have `profiles: [apps]`. `deploy/compose/up.sh --apps` builds and starts them after infra provisioning. Tear-down with apps is `docker compose -f deploy/compose/compose.yaml --profile apps down -v`.
* End-to-end (spec §7): `tests/e2e/pipeline.sh` uses a 10 s `ffmpeg testsrc` video at 1280×720 with a sine audio track. The ladder for that source is `360p` and `720p` (ADR-0098: capped at source height).
* Commit messages follow the repo's style: `feat(gateway): …`, `feat(compose): …`, `test(e2e): …`, `ci: …`, `docs: …`.

---

## File Structure

```
gateway/
├─ .mvn/wrapper/maven-wrapper.properties      # copied from video/
├─ mvnw, mvnw.cmd                             # copied from video/
├─ pom.xml
├─ Dockerfile
├─ README.md
└─ src/
   ├─ main/java/com/bograh/streaming/gateway/
   │  ├─ GatewayApplication.java
   │  ├─ web/Problems.java                    # RFC 9457 responses for handlers and filters
   │  ├─ resilience/ResilienceProperties.java # streaming.gateway.resilience.timeout
   │  ├─ resilience/ResilienceConfiguration.java  # breaker defaults (ADR-0086/0110)
   │  ├─ resilience/FallbackConfiguration.java    # /fallback/video → 503
   │  ├─ identity/IdentityHeaders.java
   │  ├─ identity/StripIdentityHeadersFilter.java
   │  ├─ dev/DevIdentityProperties.java
   │  ├─ dev/DevIdentityFilter.java
   │  ├─ dev/DevIdentityConfiguration.java    # @Profile("dev")
   │  ├─ dev/DevPlayerConfiguration.java      # @Profile("dev")
   │  ├─ media/MediaKey.java                  # path → key, cache policy
   │  ├─ media/MediaProperties.java
   │  ├─ media/MediaHandler.java
   │  └─ media/MediaConfiguration.java        # S3AsyncClient + routes
   ├─ main/resources/application.yaml
   ├─ main/resources/application-dev.yaml
   ├─ main/resources/dev/player.html
   └─ test/java/com/bograh/streaming/gateway/
      ├─ testsupport/FakeServer.java          # reactor-netty stand-in for Video / failing storage
      ├─ testsupport/Storage.java             # SeaweedFS container + S3 client
      ├─ testsupport/GatewayTest.java         # shared default-profile context
      ├─ testsupport/DevGatewayTest.java      # shared dev-profile context
      ├─ GatewayStartsTest.java
      ├─ TracePropagationTest.java
      ├─ resilience/VideoRouteTest.java
      ├─ resilience/RouteResilienceTest.java
      ├─ identity/IdentityHeadersTest.java
      ├─ dev/DevIdentityTest.java
      ├─ dev/DevIdentityFilterTest.java
      ├─ dev/DevPlayerTest.java
      ├─ dev/DevProfileGuardTest.java
      ├─ media/MediaKeyTest.java
      ├─ media/MediaRouteTest.java
      └─ media/MediaOutageTest.java
deploy/compose/compose.yaml                    # + video, transcoder, thumbnailer, gateway
deploy/compose/up.sh                           # + --apps
deploy/compose/README.md
tests/e2e/pipeline.sh
.github/workflows/gateway.yml
.github/workflows/pipeline-e2e.yml
README.md
```

---

### Task 1: Gateway module, the Video route and its resilience

**Files:**
- Create: `gateway/pom.xml`, `gateway/mvnw`, `gateway/mvnw.cmd`, `gateway/.mvn/wrapper/maven-wrapper.properties`
- Create: `gateway/src/main/java/com/bograh/streaming/gateway/GatewayApplication.java`
- Create: `gateway/src/main/java/com/bograh/streaming/gateway/web/Problems.java`
- Create: `gateway/src/main/java/com/bograh/streaming/gateway/resilience/{ResilienceProperties,ResilienceConfiguration,FallbackConfiguration}.java`
- Create: `gateway/src/main/resources/application.yaml`
- Test: `gateway/src/test/java/com/bograh/streaming/gateway/testsupport/{FakeServer,GatewayTest}.java`
- Test: `gateway/src/test/java/com/bograh/streaming/gateway/GatewayStartsTest.java`
- Test: `gateway/src/test/java/com/bograh/streaming/gateway/resilience/{VideoRouteTest,RouteResilienceTest}.java`

**Interfaces:**
- Produces:
  * `Problems.response(HttpStatus, String detail): Mono<ServerResponse>`
  * `Problems.serviceUnavailable(String detail): Mono<ServerResponse>`, which adds `Retry-After: 30`
  * `Problems.write(ServerWebExchange, HttpStatus, String constantDetail): Mono<Void>`, for filters
  * `ResilienceProperties(Duration timeout)` bound to `streaming.gateway.resilience`
  * `ResilienceConfiguration.breakerConfig(): CircuitBreakerConfig`
  * `FakeServer`: `start()`, `uri()`, `respond(int status, String body)`, `delay(Duration)`, `reset()`, `requests(): List<Request>`, `lastRequest(): Request`, where `record Request(String method, String uri, Map<String,String> headers, String body)` has lower-cased header names and the first value of each
  * `GatewayTest`, with fields `client` (`WebTestClient`), `port` (int) and `VIDEO` (`FakeServer`)

- [ ] **Step 1: Create the module skeleton**

Copy the Maven wrapper from Video:

```bash
mkdir -p gateway/.mvn/wrapper
cp video/mvnw video/mvnw.cmd gateway/
cp video/.mvn/wrapper/maven-wrapper.properties gateway/.mvn/wrapper/
```

`gateway/pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>

  <!-- Boot 4.0 until a Spring Cloud train for Boot 4.1 is GA (ADR-0106). -->
  <parent>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-parent</artifactId>
    <version>4.0.9</version>
    <relativePath/>
  </parent>

  <groupId>com.bograh.streaming</groupId>
  <artifactId>gateway</artifactId>
  <version>0.1.0-SNAPSHOT</version>
  <name>gateway</name>
  <description>Edge gateway: routing, identity headers, /media and the dev player (spec 2026-10-23-phase-1, §6)</description>

  <properties>
    <java.version>25</java.version>
    <spring-cloud.version>2025.1.4</spring-cloud.version>
    <aws-sdk.version>2.57.3</aws-sdk.version>
  </properties>

  <dependencyManagement>
    <dependencies>
      <dependency>
        <groupId>org.springframework.cloud</groupId>
        <artifactId>spring-cloud-dependencies</artifactId>
        <version>${spring-cloud.version}</version>
        <type>pom</type>
        <scope>import</scope>
      </dependency>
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
      <groupId>org.springframework.cloud</groupId>
      <artifactId>spring-cloud-starter-gateway-server-webflux</artifactId>
    </dependency>
    <dependency>
      <groupId>org.springframework.cloud</groupId>
      <artifactId>spring-cloud-starter-circuitbreaker-reactor-resilience4j</artifactId>
    </dependency>
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-actuator</artifactId>
    </dependency>
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-opentelemetry</artifactId>
    </dependency>
    <dependency>
      <groupId>software.amazon.awssdk</groupId>
      <artifactId>s3</artifactId>
    </dependency>
    <dependency>
      <groupId>software.amazon.awssdk</groupId>
      <artifactId>netty-nio-client</artifactId>
    </dependency>

    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-test</artifactId>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.springframework.boot</groupId>
      <artifactId>spring-boot-starter-webflux-test</artifactId>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.testcontainers</groupId>
      <artifactId>testcontainers-junit-jupiter</artifactId>
      <scope>test</scope>
    </dependency>
  </dependencies>

  <build>
    <finalName>gateway</finalName>
    <plugins>
      <plugin>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-maven-plugin</artifactId>
      </plugin>
    </plugins>
  </build>
</project>
```

`gateway/src/main/java/com/bograh/streaming/gateway/GatewayApplication.java`:

```java
package com.bograh.streaming.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * The edge gateway (spec 2026-10-23 §6). Configuration properties are enabled by the configuration
 * that owns them, never by scanning, so dev-only properties stay behind the dev profile.
 */
@SpringBootApplication
public class GatewayApplication {

  public static void main(String[] args) {
    SpringApplication.run(GatewayApplication.class, args);
  }
}
```

`gateway/src/main/resources/application.yaml`:

```yaml
spring:
  application:
    name: gateway
  cloud:
    gateway:
      server:
        webflux:
          httpclient:
            connect-timeout: 2000
          routes:
            - id: video
              uri: ${streaming.gateway.video-uri}
              predicates:
                - Path=/videos/**,/me/videos/**
              filters:
                # ADR-0110: 5xx, connection errors and timeouts count; the fallback answers 503.
                - name: CircuitBreaker
                  args:
                    name: video
                    fallbackUri: forward:/fallback/video
                    statusCodes: [500, 502, 503, 504]

server:
  port: 8081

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

streaming:
  gateway:
    # Compose sets http://video:8080.
    video-uri: http://localhost:8080
```

- [ ] **Step 2: Write the test support**

`gateway/src/test/java/com/bograh/streaming/gateway/testsupport/FakeServer.java`:

```java
package com.bograh.streaming.gateway.testsupport;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;
import reactor.netty.http.server.HttpServerRequest;

/** A stand-in HTTP server (Video, or failing storage): records each request and answers as told. */
public final class FakeServer {

  /** Header names are lower-cased, with the first value of each. */
  public record Request(String method, String uri, Map<String, String> headers, String body) {}

  private final List<Request> requests = new CopyOnWriteArrayList<>();
  private volatile int status = 200;
  private volatile String body = "{}";
  private volatile Duration delay = Duration.ZERO;
  private final DisposableServer server;

  private FakeServer() {
    server = HttpServer.create().host("127.0.0.1").port(0)
        .handle((req, res) -> req.receive().aggregate().asString(StandardCharsets.UTF_8).defaultIfEmpty("")
            .doOnNext(received -> requests.add(new Request(req.method().name(), req.uri(), headers(req), received)))
            .then(Mono.defer(() -> Mono.delay(delay)))
            .then(Mono.defer(() -> res.status(status).header("Content-Type", "application/json")
                .sendString(Mono.just(body)).then())))
        .bindNow();
  }

  public static FakeServer start() {
    return new FakeServer();
  }

  public String uri() {
    return "http://127.0.0.1:" + server.port();
  }

  public FakeServer respond(int status, String body) {
    this.status = status;
    this.body = body;
    return this;
  }

  public FakeServer delay(Duration delay) {
    this.delay = delay;
    return this;
  }

  public void reset() {
    requests.clear();
    status = 200;
    body = "{}";
    delay = Duration.ZERO;
  }

  public List<Request> requests() {
    return List.copyOf(requests);
  }

  public Request lastRequest() {
    if (requests.isEmpty()) throw new AssertionError("the fake server received no request");
    return requests.getLast();
  }

  private static Map<String, String> headers(HttpServerRequest req) {
    Map<String, String> headers = new LinkedHashMap<>();
    req.requestHeaders().forEach(e -> headers.putIfAbsent(e.getKey().toLowerCase(Locale.ROOT), e.getValue()));
    return headers;
  }
}
```

`gateway/src/test/java/com/bograh/streaming/gateway/testsupport/GatewayTest.java`:

```java
package com.bograh.streaming.gateway.testsupport;

import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

/**
 * Base class for gateway integration tests. Keep the configuration identical in every subclass (no extra
 * properties or mock beans) so that they share one cached application context. Tests that need other
 * settings, or that open a breaker, declare their own context and dirty it.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
    // No telemetry backend in tests. Spans are still created, so propagation is tested.
    "management.tracing.export.otlp.enabled=false",
    "management.otlp.metrics.export.enabled=false"})
@AutoConfigureWebTestClient
public abstract class GatewayTest {

  /** Stands in for Video. Shared by every subclass, like the context. */
  protected static final FakeServer VIDEO = FakeServer.start();

  @Autowired protected WebTestClient client;
  @LocalServerPort protected int port;

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry registry) {
    registry.add("streaming.gateway.video-uri", VIDEO::uri);
  }

  @BeforeEach
  void resetVideo() {
    VIDEO.reset();
  }
}
```

- [ ] **Step 3: Write the failing tests**

`gateway/src/test/java/com/bograh/streaming/gateway/GatewayStartsTest.java`:

```java
package com.bograh.streaming.gateway;

import com.bograh.streaming.gateway.testsupport.GatewayTest;
import org.junit.jupiter.api.Test;

class GatewayStartsTest extends GatewayTest {

  @Test
  void healthIsUp() {
    client.get().uri("/actuator/health").exchange()
        .expectStatus().isOk()
        .expectBody().jsonPath("$.status").isEqualTo("UP");
  }
}
```

`gateway/src/test/java/com/bograh/streaming/gateway/resilience/VideoRouteTest.java`:

```java
package com.bograh.streaming.gateway.resilience;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import com.bograh.streaming.gateway.testsupport.FakeServer;
import com.bograh.streaming.gateway.testsupport.GatewayTest;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;

class VideoRouteTest extends GatewayTest {

  @Test
  void routesVideoPathsWithTheirMethodQueryAndBody() {
    client.get().uri("/videos?limit=5").exchange().expectStatus().isOk();
    client.post().uri("/videos").contentType(MediaType.APPLICATION_JSON).bodyValue("{\"title\":\"t\"}")
        .exchange().expectStatus().isOk();
    client.patch().uri("/videos/abc").contentType(MediaType.APPLICATION_JSON).bodyValue("{}")
        .exchange().expectStatus().isOk();
    client.delete().uri("/videos/abc").exchange().expectStatus().isOk();
    client.get().uri("/me/videos").exchange().expectStatus().isOk();

    assertThat(VIDEO.requests())
        .extracting(FakeServer.Request::method, FakeServer.Request::uri)
        .containsExactly(
            tuple("GET", "/videos?limit=5"),
            tuple("POST", "/videos"),
            tuple("PATCH", "/videos/abc"),
            tuple("DELETE", "/videos/abc"),
            tuple("GET", "/me/videos"));
    assertThat(VIDEO.requests().get(1).body()).isEqualTo("{\"title\":\"t\"}");
  }

  @Test
  void otherPathsAreNotRouted() {
    client.get().uri("/other").exchange().expectStatus().isNotFound();
    client.get().uri("/videosx").exchange().expectStatus().isNotFound();

    assertThat(VIDEO.requests()).isEmpty();
  }

  @Test
  void clientErrorsPassThroughUnchanged() {
    VIDEO.respond(409, "{\"status\":409,\"detail\":\"wrong state\"}");

    client.post().uri("/videos/abc/complete-upload").exchange()
        .expectStatus().isEqualTo(409)
        .expectBody().jsonPath("$.detail").isEqualTo("wrong state");
  }

  @Test
  void serverErrorsBecomeA503Problem() {
    VIDEO.respond(500, "{}");

    client.get().uri("/videos").exchange()
        .expectStatus().isEqualTo(503)
        .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
        .expectHeader().valueEquals("Retry-After", "30")
        .expectBody().jsonPath("$.status").isEqualTo(503);
  }
}
```

`gateway/src/test/java/com/bograh/streaming/gateway/resilience/RouteResilienceTest.java`:

```java
package com.bograh.streaming.gateway.resilience;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.FakeServer;
import java.time.Duration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

/** Opens breakers, so each test gets a fresh context. A short time limit keeps the timeout test quick. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
    "streaming.gateway.resilience.timeout=300ms",
    "management.tracing.export.otlp.enabled=false",
    "management.otlp.metrics.export.enabled=false"})
@AutoConfigureWebTestClient
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class RouteResilienceTest {

  static final FakeServer VIDEO = FakeServer.start();

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry registry) {
    registry.add("streaming.gateway.video-uri", VIDEO::uri);
  }

  @Autowired WebTestClient client;

  @BeforeEach
  void reset() {
    VIDEO.reset();
  }

  @Test
  void aSlowAnswerTimesOutWith503() {
    VIDEO.delay(Duration.ofSeconds(2));
    long start = System.nanoTime();

    client.get().uri("/videos").exchange()
        .expectStatus().isEqualTo(503)
        .expectHeader().valueEquals("Retry-After", "30");

    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(2));
  }

  @Test
  void theBreakerOpensAfterRepeatedServerErrors() {
    VIDEO.respond(500, "{}");
    for (int i = 0; i < 10; i++) {
      client.get().uri("/videos").exchange().expectStatus().isEqualTo(503);
    }
    assertThat(VIDEO.requests()).hasSize(10);

    VIDEO.reset();
    client.get().uri("/videos").exchange().expectStatus().isEqualTo(503);

    assertThat(VIDEO.requests()).as("an open breaker does not call Video").isEmpty();
  }

  @Test
  void clientErrorsDoNotOpenTheBreaker() {
    VIDEO.respond(404, "{}");
    for (int i = 0; i < 12; i++) {
      client.get().uri("/videos/x").exchange().expectStatus().isNotFound();
    }

    VIDEO.respond(200, "[]");
    client.get().uri("/videos").exchange().expectStatus().isOk();
  }
}
```

- [ ] **Step 4: Run the tests to verify they fail**

Run: `cd gateway && ./mvnw -B -q test`
Expected: compilation passes, but `aSlowAnswerTimesOutWith503` fails because Spring Cloud CircuitBreaker's default time limit is 1 s, not the configured 300 ms (the property isn't bound yet). The 503-problem assertions in `VideoRouteTest.serverErrorsBecomeA503Problem` also fail, because `/fallback/video` doesn't exist yet: the forward returns 404.

- [ ] **Step 5: Implement problems, resilience and the fallback**

`gateway/src/main/java/com/bograh/streaming/gateway/web/Problems.java`:

```java
package com.bograh.streaming.gateway.web;

import java.nio.charset.StandardCharsets;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.reactive.function.server.ServerResponse;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/** RFC 9457 problem responses. */
public final class Problems {

  /** ADR-0110: how long a client should wait before retrying an unavailable dependency. */
  public static final String RETRY_AFTER_SECONDS = "30";

  private Problems() {}

  public static Mono<ServerResponse> response(HttpStatus status, String detail) {
    return ServerResponse.status(status)
        .contentType(MediaType.APPLICATION_PROBLEM_JSON)
        .bodyValue(ProblemDetail.forStatusAndDetail(status, detail));
  }

  /** 503 with {@code Retry-After} (ADR-0110). */
  public static Mono<ServerResponse> serviceUnavailable(String detail) {
    HttpStatus status = HttpStatus.SERVICE_UNAVAILABLE;
    return ServerResponse.status(status)
        .header(HttpHeaders.RETRY_AFTER, RETRY_AFTER_SECONDS)
        .contentType(MediaType.APPLICATION_PROBLEM_JSON)
        .bodyValue(ProblemDetail.forStatusAndDetail(status, detail));
  }

  /**
   * For gateway filters, which write the response themselves. {@code constantDetail} is written into the
   * JSON unescaped, so it must be a constant or configuration-controlled text, never request input.
   */
  public static Mono<Void> write(ServerWebExchange exchange, HttpStatus status, String constantDetail) {
    ServerHttpResponse response = exchange.getResponse();
    response.setStatusCode(status);
    response.getHeaders().setContentType(MediaType.APPLICATION_PROBLEM_JSON);
    String json = "{\"type\":\"about:blank\",\"title\":\"%s\",\"status\":%d,\"detail\":\"%s\"}"
        .formatted(status.getReasonPhrase(), status.value(), constantDetail);
    return response.writeWith(Mono.just(response.bufferFactory().wrap(json.getBytes(StandardCharsets.UTF_8))));
  }
}
```

`gateway/src/main/java/com/bograh/streaming/gateway/resilience/ResilienceProperties.java`:

```java
package com.bograh.streaming.gateway.resilience;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** The time limit for each call through a breaker: a route request, or a /media storage call (ADR-0110). */
@ConfigurationProperties("streaming.gateway.resilience")
public record ResilienceProperties(@DefaultValue("10s") Duration timeout) {}
```

`gateway/src/main/java/com/bograh/streaming/gateway/resilience/ResilienceConfiguration.java`:

```java
package com.bograh.streaming.gateway.resilience;

import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.timelimiter.TimeLimiterConfig;
import java.time.Duration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.cloud.circuitbreaker.resilience4j.ReactiveResilience4JCircuitBreakerFactory;
import org.springframework.cloud.circuitbreaker.resilience4j.Resilience4JConfigBuilder;
import org.springframework.cloud.client.circuitbreaker.Customizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Every breaker (one per route, plus /media) gets the ADR-0086 defaults and the ADR-0110 time limit. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(ResilienceProperties.class)
public class ResilienceConfiguration {

  @Bean
  Customizer<ReactiveResilience4JCircuitBreakerFactory> breakerDefaults(ResilienceProperties props) {
    return factory -> factory.configureDefault(id -> new Resilience4JConfigBuilder(id)
        .circuitBreakerConfig(breakerConfig())
        .timeLimiterConfig(TimeLimiterConfig.custom().timeoutDuration(props.timeout()).build())
        .build());
  }

  /** ADR-0086. The gateway doesn't use libs/java/messaging, so the values are repeated here. */
  static CircuitBreakerConfig breakerConfig() {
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

`gateway/src/main/java/com/bograh/streaming/gateway/resilience/FallbackConfiguration.java`:

```java
package com.bograh.streaming.gateway.resilience;

import com.bograh.streaming.gateway.web.Problems;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.function.server.RequestPredicates;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;

/** The CircuitBreaker filter forwards here when the Video route fails or its breaker is open (ADR-0110). */
@Configuration(proxyBeanMethods = false)
public class FallbackConfiguration {

  @Bean
  RouterFunction<ServerResponse> fallbackRoutes() {
    return RouterFunctions.route(RequestPredicates.path("/fallback/video"),
        request -> Problems.serviceUnavailable("The video service is unavailable"));
  }
}
```

- [ ] **Step 6: Run the tests to verify they pass**

Run: `cd gateway && ./mvnw -B -q verify`
Expected: BUILD SUCCESS. `GatewayStartsTest`, `VideoRouteTest` (4 tests) and `RouteResilienceTest` (3 tests) pass.

- [ ] **Step 7: Commit**

```bash
git add gateway
git commit -m "feat(gateway): module, Video route with breaker, time limit and 503 fallback"
```

---

### Task 2: Identity headers: always strip, and the dev-only stub

**Files:**
- Create: `gateway/src/main/java/com/bograh/streaming/gateway/identity/{IdentityHeaders,StripIdentityHeadersFilter}.java`
- Create: `gateway/src/main/java/com/bograh/streaming/gateway/dev/{DevIdentityProperties,DevIdentityFilter,DevIdentityConfiguration}.java`
- Create: `gateway/src/main/resources/application-dev.yaml`
- Test: `gateway/src/test/java/com/bograh/streaming/gateway/testsupport/DevGatewayTest.java`
- Test: `gateway/src/test/java/com/bograh/streaming/gateway/identity/IdentityHeadersTest.java`
- Test: `gateway/src/test/java/com/bograh/streaming/gateway/dev/{DevIdentityTest,DevIdentityFilterTest,DevProfileGuardTest}.java`

**Interfaces:**
- Consumes: `GatewayTest`, `FakeServer` and `Problems.write` from Task 1.
- Produces:
  * `IdentityHeaders.USER_ID = "X-User-Id"`, `IdentityHeaders.USER_ROLES = "X-User-Roles"`, `IdentityHeaders.PREFIX = "x-user-"`
  * `StripIdentityHeadersFilter` (a `GlobalFilter`, `ORDER = Ordered.HIGHEST_PRECEDENCE`)
  * `DevIdentityProperties(String defaultUser, Map<String, List<String>> users)` bound to `streaming.gateway.dev-identity`
  * `DevIdentityFilter(DevIdentityProperties)`, with `DEV_USER_HEADER = "X-Dev-User"` and `ANONYMOUS = "none"`
  * `DevIdentityConfiguration` (`@Profile("dev")`)
  * `DevGatewayTest`, a dev-profile base class

- [ ] **Step 1: Write the failing tests**

`gateway/src/test/java/com/bograh/streaming/gateway/testsupport/DevGatewayTest.java`:

```java
package com.bograh.streaming.gateway.testsupport;

import org.springframework.test.context.ActiveProfiles;

/** Like {@link GatewayTest}, with the dev profile: the stub identity and the player are on. */
@ActiveProfiles("dev")
public abstract class DevGatewayTest extends GatewayTest {}
```

`gateway/src/test/java/com/bograh/streaming/gateway/identity/IdentityHeadersTest.java`:

```java
package com.bograh.streaming.gateway.identity;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.GatewayTest;
import org.junit.jupiter.api.Test;

/** Default profile: no stub, so only stripping applies (ADR-0017). */
class IdentityHeadersTest extends GatewayTest {

  @Test
  void clientSuppliedIdentityHeadersAreStripped() {
    client.get().uri("/videos")
        .header("X-User-Id", "attacker")
        .header("X-User-Roles", "admin")
        .header("x-user-email", "a@example.com")
        .exchange().expectStatus().isOk();

    assertThat(VIDEO.lastRequest().headers()).doesNotContainKeys("x-user-id", "x-user-roles", "x-user-email");
  }

  @Test
  void noIdentityIsAddedOutsideTheDevProfile() {
    client.get().uri("/videos").exchange().expectStatus().isOk();

    assertThat(VIDEO.lastRequest().headers()).doesNotContainKeys("x-user-id", "x-user-roles");
  }
}
```

`gateway/src/test/java/com/bograh/streaming/gateway/dev/DevIdentityTest.java`:

```java
package com.bograh.streaming.gateway.dev;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.DevGatewayTest;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;

class DevIdentityTest extends DevGatewayTest {

  @Test
  void addsTheDefaultUser() {
    client.get().uri("/me/videos").exchange().expectStatus().isOk();

    assertThat(VIDEO.lastRequest().headers())
        .containsEntry("x-user-id", "dev-user-1")
        .containsEntry("x-user-roles", "user");
  }

  @Test
  void theDevUserHeaderPicksAConfiguredUserAndIsNotForwarded() {
    client.get().uri("/me/videos").header("X-Dev-User", "dev-admin").exchange().expectStatus().isOk();

    assertThat(VIDEO.lastRequest().headers())
        .containsEntry("x-user-id", "dev-admin")
        .containsEntry("x-user-roles", "user,admin")
        .doesNotContainKey("x-dev-user");
  }

  @Test
  void spoofedIdentityIsReplaced() {
    client.get().uri("/me/videos")
        .header("X-User-Id", "attacker")
        .header("X-User-Roles", "admin")
        .header("X-Dev-User", "dev-user-2")
        .exchange().expectStatus().isOk();

    assertThat(VIDEO.lastRequest().headers())
        .containsEntry("x-user-id", "dev-user-2")
        .containsEntry("x-user-roles", "user");
  }

  @Test
  void noneSendsNoIdentity() {
    client.get().uri("/videos").header("X-Dev-User", "none").exchange().expectStatus().isOk();

    assertThat(VIDEO.lastRequest().headers()).doesNotContainKeys("x-user-id", "x-user-roles", "x-dev-user");
  }

  @Test
  void anUnknownDevUserIsRejected() {
    client.get().uri("/videos").header("X-Dev-User", "nobody").exchange()
        .expectStatus().isBadRequest()
        .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
        .expectBody().jsonPath("$.status").isEqualTo(400);

    assertThat(VIDEO.requests()).isEmpty();
  }
}
```

`gateway/src/test/java/com/bograh/streaming/gateway/dev/DevIdentityFilterTest.java`:

```java
package com.bograh.streaming.gateway.dev;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.gateway.identity.StripIdentityHeadersFilter;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class DevIdentityFilterTest {

  @Test
  void theDefaultUserMustBeConfigured() {
    var props = new DevIdentityProperties("ghost", Map.of("dev-user-1", List.of("user")));

    assertThatThrownBy(() -> new DevIdentityFilter(props))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("ghost");
  }

  @Test
  void runsAfterTheStripFilter() {
    var filter = new DevIdentityFilter(new DevIdentityProperties("dev-user-1", Map.of("dev-user-1", List.of("user"))));

    assertThat(filter.getOrder()).isGreaterThan(new StripIdentityHeadersFilter().getOrder());
  }
}
```

`gateway/src/test/java/com/bograh/streaming/gateway/dev/DevProfileGuardTest.java`:

```java
package com.bograh.streaming.gateway.dev;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.GatewayTest;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.ClassPathScanningCandidateComponentProvider;
import org.springframework.context.annotation.Profile;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.core.type.filter.AnnotationTypeFilter;
import org.springframework.stereotype.Component;
import org.springframework.util.ClassUtils;

/**
 * Fails the build if a dev-only bean can load outside the dev profile (spec §6.3, architecture spec §4.4).
 * Runs in the default profile.
 */
class DevProfileGuardTest extends GatewayTest {

  private static final String DEV_PACKAGE = "com.bograh.streaming.gateway.dev";

  @Autowired ApplicationContext context;

  @Test
  void devBeansDoNotLoadOutsideTheDevProfile() {
    assertThat(context.getBeansOfType(DevIdentityFilter.class)).isEmpty();
    assertThat(context.getBeansOfType(DevIdentityProperties.class)).isEmpty();
    assertThat(context.getBeanNamesForType(DevIdentityConfiguration.class)).isEmpty();
  }

  /** Any component in the dev package must carry exactly @Profile("dev"), so a new one can't slip through. */
  @Test
  void everyDevComponentIsGuardedByTheDevProfile() {
    var scanner = new ClassPathScanningCandidateComponentProvider(false);
    scanner.addIncludeFilter(new AnnotationTypeFilter(Component.class));

    List<Class<?>> components = scanner.findCandidateComponents(DEV_PACKAGE).stream()
        .map(BeanDefinition::getBeanClassName)
        .<Class<?>>map(name -> ClassUtils.resolveClassName(name, getClass().getClassLoader()))
        .toList();

    assertThat(components).contains(DevIdentityConfiguration.class);
    for (Class<?> type : components) {
      Profile profile = AnnotationUtils.findAnnotation(type, Profile.class);
      assertThat(profile).as("%s has @Profile", type.getName()).isNotNull();
      assertThat(profile.value()).as("%s profile", type.getName()).containsExactly("dev");
    }
  }
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cd gateway && ./mvnw -B -q test`
Expected: compilation fails because `DevIdentityFilter`, `DevIdentityProperties`, `DevIdentityConfiguration` and `StripIdentityHeadersFilter` don't exist yet.

- [ ] **Step 3: Implement the filters and the dev configuration**

`gateway/src/main/java/com/bograh/streaming/gateway/identity/IdentityHeaders.java`:

```java
package com.bograh.streaming.gateway.identity;

/** The identity headers forwarded to services. The names are provisional until phase 2 (spec §4.2). */
public final class IdentityHeaders {

  public static final String USER_ID = "X-User-Id";
  public static final String USER_ROLES = "X-User-Roles";
  /** Lower-cased: every request header starting with it is stripped (ADR-0017). */
  public static final String PREFIX = "x-user-";

  private IdentityHeaders() {}
}
```

`gateway/src/main/java/com/bograh/streaming/gateway/identity/StripIdentityHeadersFilter.java`:

```java
package com.bograh.streaming.gateway.identity;

import java.util.List;
import java.util.Locale;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/** Removes every client-sent {@code X-User-*} header before routing, in every profile (ADR-0017). */
@Component
public class StripIdentityHeadersFilter implements GlobalFilter, Ordered {

  public static final int ORDER = Ordered.HIGHEST_PRECEDENCE;

  @Override
  public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
    ServerHttpRequest request = exchange.getRequest().mutate()
        .headers(headers -> List.copyOf(headers.headerNames()).stream()
            .filter(name -> name.toLowerCase(Locale.ROOT).startsWith(IdentityHeaders.PREFIX))
            .forEach(headers::remove))
        .build();
    return chain.filter(exchange.mutate().request(request).build());
  }

  @Override
  public int getOrder() {
    return ORDER;
  }
}
```

`gateway/src/main/java/com/bograh/streaming/gateway/dev/DevIdentityProperties.java`:

```java
package com.bograh.streaming.gateway.dev;

import java.util.List;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** The stub's users: user ID to roles. Enabled only by {@link DevIdentityConfiguration}. */
@ConfigurationProperties("streaming.gateway.dev-identity")
public record DevIdentityProperties(
    @DefaultValue("dev-user-1") String defaultUser,
    @DefaultValue Map<String, List<String>> users) {}
```

`gateway/src/main/java/com/bograh/streaming/gateway/dev/DevIdentityFilter.java`:

```java
package com.bograh.streaming.gateway.dev;

import com.bograh.streaming.gateway.identity.IdentityHeaders;
import com.bograh.streaming.gateway.identity.StripIdentityHeadersFilter;
import com.bograh.streaming.gateway.web.Problems;
import java.util.List;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * Dev-only stub identity (architecture spec §4.4). It runs after {@link StripIdentityHeadersFilter}, so
 * whatever the client sent, Video sees only the configured user. {@code X-Dev-User} picks the user, and
 * {@code none} sends no identity.
 */
public class DevIdentityFilter implements GlobalFilter, Ordered {

  public static final String DEV_USER_HEADER = "X-Dev-User";
  public static final String ANONYMOUS = "none";

  private final DevIdentityProperties props;
  private final String unknownUserDetail;

  public DevIdentityFilter(DevIdentityProperties props) {
    if (!props.users().containsKey(props.defaultUser())) {
      throw new IllegalStateException("streaming.gateway.dev-identity.default-user '" + props.defaultUser()
          + "' is not in streaming.gateway.dev-identity.users " + props.users().keySet());
    }
    this.props = props;
    this.unknownUserDetail = "Unknown " + DEV_USER_HEADER + "; configured users: "
        + String.join(", ", props.users().keySet().stream().sorted().toList()) + ", " + ANONYMOUS;
  }

  @Override
  public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
    String requested = exchange.getRequest().getHeaders().getFirst(DEV_USER_HEADER);
    String userId = requested == null || requested.isBlank() ? props.defaultUser() : requested.strip();
    ServerHttpRequest.Builder request = exchange.getRequest().mutate()
        .headers(headers -> headers.remove(DEV_USER_HEADER));
    if (!ANONYMOUS.equals(userId)) {
      List<String> roles = props.users().get(userId);
      if (roles == null) return Problems.write(exchange, HttpStatus.BAD_REQUEST, unknownUserDetail);
      request.header(IdentityHeaders.USER_ID, userId).header(IdentityHeaders.USER_ROLES, String.join(",", roles));
    }
    return chain.filter(exchange.mutate().request(request.build()).build());
  }

  @Override
  public int getOrder() {
    return StripIdentityHeadersFilter.ORDER + 1;
  }
}
```

`gateway/src/main/java/com/bograh/streaming/gateway/dev/DevIdentityConfiguration.java`:

```java
package com.bograh.streaming.gateway.dev;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/** The stub identity, dev profile only. Phase 2 removes it (ADR-0072). */
@Configuration(proxyBeanMethods = false)
@Profile("dev")
@EnableConfigurationProperties(DevIdentityProperties.class)
public class DevIdentityConfiguration {

  @Bean
  DevIdentityFilter devIdentityFilter(DevIdentityProperties props) {
    return new DevIdentityFilter(props);
  }
}
```

`gateway/src/main/resources/application-dev.yaml`:

```yaml
# Dev profile: stub identity (spec §6.3) and the HLS test player (ADR-0100).
streaming:
  gateway:
    dev-identity:
      default-user: dev-user-1
      users:
        "[dev-user-1]": [user]
        "[dev-user-2]": [user]
        "[dev-admin]": [user, admin]
```

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cd gateway && ./mvnw -B -q verify`
Expected: BUILD SUCCESS. The Task 1 tests still pass.

- [ ] **Step 5: Commit**

```bash
git add gateway
git commit -m "feat(gateway): strip client identity headers; dev-only stub identity with a profile guard test"
```

---

### Task 3: `/media` streams from the media bucket

**Files:**
- Create: `gateway/src/main/java/com/bograh/streaming/gateway/media/{MediaKey,MediaProperties,MediaHandler,MediaConfiguration}.java`
- Modify: `gateway/src/main/resources/application.yaml` (add `streaming.gateway.media`)
- Modify: `gateway/src/test/java/com/bograh/streaming/gateway/testsupport/GatewayTest.java` (register the storage properties)
- Test: `gateway/src/test/java/com/bograh/streaming/gateway/testsupport/Storage.java`
- Test: `gateway/src/test/java/com/bograh/streaming/gateway/media/{MediaKeyTest,MediaRouteTest,MediaOutageTest}.java`

**Interfaces:**
- Consumes: `Problems.response` and `Problems.serviceUnavailable` (Task 1), the breaker defaults from `ResilienceConfiguration` (Task 1), `GatewayTest` and `FakeServer` (Task 1).
- Produces:
  * `MediaKey.fromPath(String rawPath): Optional<String>`
  * `MediaKey.cacheControl(String key): String`
  * `MediaProperties(URI endpoint, String region, String accessKey, String secretKey, String bucket)` bound to `streaming.gateway.media`
  * `MediaHandler.get(ServerRequest)` and `MediaHandler.head(ServerRequest)`
  * the `mediaRoutes` bean
  * `Storage`: `endpoint()`, `put(String bucket, String key, String contentType, String body)`, `registerProperties(DynamicPropertyRegistry)`, `MEDIA_BUCKET`, `UPLOADS_BUCKET`

- [ ] **Step 1: Write the failing unit test for keys**

`gateway/src/test/java/com/bograh/streaming/gateway/media/MediaKeyTest.java`:

```java
package com.bograh.streaming.gateway.media;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class MediaKeyTest {

  static final String ID = "0b8f5c3e-7a1d-4c2b-9e6f-1a2b3c4d5e6f";

  @Test
  void mapsThePathOntoTheVideosPrefixInTheMediaBucket() {
    assertThat(MediaKey.fromPath("/media/" + ID + "/hls/master.m3u8")).contains(ID + "/hls/master.m3u8");
    assertThat(MediaKey.fromPath("/media/" + ID + "/hls/720p/seg_00001.m4s")).contains(ID + "/hls/720p/seg_00001.m4s");
    assertThat(MediaKey.fromPath("/media/" + ID + "/thumbnails/poster.jpg")).contains(ID + "/thumbnails/poster.jpg");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "/media",
      "/media/",
      "/media/" + ID,
      "/media/" + ID + "/",
      "/videos/" + ID + "/hls/master.m3u8",
      "/media/not-a-uuid/hls/master.m3u8",
      "/media/0B8F5C3E-7A1D-4C2B-9E6F-1A2B3C4D5E6F/hls/master.m3u8",
      "/media/" + ID + "/../uploads",
      "/media/" + ID + "/hls/../../x",
      "/media/" + ID + "/./hls",
      "/media/" + ID + "/%2e%2e/x",
      "/media/" + ID + "/hls%2Fmaster.m3u8",
      "/media/" + ID + "//master.m3u8",
      "/media/" + ID + "/hls/master.m3u8/",
      "/media/" + ID + "/.hidden",
      "/media/" + ID + "/a\\b"})
  void rejectsAnythingOutsideAVideosPrefix(String path) {
    assertThat(MediaKey.fromPath(path)).isEmpty();
  }

  @Test
  void playlistsAreRevalidatedAndEverythingElseIsCachedForAnHour() {
    assertThat(MediaKey.cacheControl(ID + "/hls/master.m3u8")).isEqualTo("no-cache");
    assertThat(MediaKey.cacheControl(ID + "/hls/360p/index.m3u8")).isEqualTo("no-cache");
    assertThat(MediaKey.cacheControl(ID + "/hls/360p/init.mp4")).isEqualTo("public, max-age=3600");
    assertThat(MediaKey.cacheControl(ID + "/hls/360p/seg_00001.m4s")).isEqualTo("public, max-age=3600");
    assertThat(MediaKey.cacheControl(ID + "/thumbnails/poster.jpg")).isEqualTo("public, max-age=3600");
  }
}
```

- [ ] **Step 2: Run it to verify it fails**

Run: `cd gateway && ./mvnw -B -q test -Dtest=MediaKeyTest`
Expected: compilation fails because `MediaKey` doesn't exist.

- [ ] **Step 3: Implement `MediaKey`**

`gateway/src/main/java/com/bograh/streaming/gateway/media/MediaKey.java`:

```java
package com.bograh.streaming.gateway.media;

import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Maps a raw request path {@code /media/{videoId}/...} onto a key in the media bucket (ADR-0049, ADR-0077).
 * It works on the raw (still-encoded) path and allows only plain segments, so neither {@code ..} nor an
 * encoded separator can leave the video's prefix.
 */
public final class MediaKey {

  private static final String PREFIX = "/media/";
  private static final Pattern SEGMENT = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]*");

  private MediaKey() {}

  public static Optional<String> fromPath(String rawPath) {
    if (!rawPath.startsWith(PREFIX)) return Optional.empty();
    String key = rawPath.substring(PREFIX.length());
    String[] segments = key.split("/", -1);
    if (segments.length < 2 || !isCanonicalUuid(segments[0])) return Optional.empty();
    for (int i = 1; i < segments.length; i++) {
      if (!SEGMENT.matcher(segments[i]).matches()) return Optional.empty();
    }
    return Optional.of(key);
  }

  /** ADR-0111. */
  public static String cacheControl(String key) {
    return key.endsWith(".m3u8") ? "no-cache" : "public, max-age=3600";
  }

  /** Video IDs are lower-case UUIDs; the round trip rejects other spellings that UUID.fromString accepts. */
  private static boolean isCanonicalUuid(String value) {
    try {
      return UUID.fromString(value).toString().equals(value);
    } catch (IllegalArgumentException e) {
      return false;
    }
  }
}
```

Run: `cd gateway && ./mvnw -B -q test -Dtest=MediaKeyTest`
Expected: PASS.

- [ ] **Step 4: Write the storage test support and the failing route tests**

`gateway/src/test/java/com/bograh/streaming/gateway/testsupport/Storage.java`:

```java
package com.bograh.streaming.gateway.testsupport;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.S3Exception;

/** One SeaweedFS per test JVM with the uploads and media buckets, like the compose stack. */
public final class Storage {

  public static final String ACCESS_KEY = "devaccesskey";
  public static final String SECRET_KEY = "devsecretkey";
  public static final String UPLOADS_BUCKET = "uploads";
  public static final String MEDIA_BUCKET = "media";

  private static final GenericContainer<?> SEAWEED =
      new GenericContainer<>(DockerImageName.parse("chrislusf/seaweedfs:4.48"))
          .withCopyFileToContainer(
              MountableFile.forHostPath(Path.of("../deploy/compose/seaweedfs/s3.json")), "/etc/seaweedfs/s3.json")
          .withCommand("server", "-dir=/data", "-s3", "-s3.port=8333",
              "-s3.config=/etc/seaweedfs/s3.json", "-master.volumeSizeLimitMB=128", "-volume.max=100")
          .withExposedPorts(8333)
          .waitingFor(Wait.forLogMessage(".*Start Seaweed S3 API Server.*", 1)
              .withStartupTimeout(Duration.ofMinutes(2)));

  private static final S3Client S3;

  static {
    SEAWEED.start();
    S3 = S3Client.builder()
        .endpointOverride(URI.create(endpoint()))
        .region(Region.US_EAST_1)
        .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY)))
        .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
        .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
        .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
        .build();
    createBucket(UPLOADS_BUCKET);
    createBucket(MEDIA_BUCKET);
  }

  private Storage() {}

  public static String endpoint() {
    return "http://" + SEAWEED.getHost() + ":" + SEAWEED.getMappedPort(8333);
  }

  public static void put(String bucket, String key, String contentType, String body) {
    S3.putObject(b -> b.bucket(bucket).key(key).contentType(contentType), RequestBody.fromString(body));
  }

  public static void registerProperties(DynamicPropertyRegistry registry) {
    registry.add("streaming.gateway.media.endpoint", Storage::endpoint);
    registry.add("streaming.gateway.media.access-key", () -> ACCESS_KEY);
    registry.add("streaming.gateway.media.secret-key", () -> SECRET_KEY);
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

In `GatewayTest.java`, register the storage properties too. Replace the `properties` method with:

```java
  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry registry) {
    registry.add("streaming.gateway.video-uri", VIDEO::uri);
    Storage.registerProperties(registry);
  }
```

`gateway/src/test/java/com/bograh/streaming/gateway/media/MediaRouteTest.java`:

```java
package com.bograh.streaming.gateway.media;

import com.bograh.streaming.gateway.testsupport.GatewayTest;
import com.bograh.streaming.gateway.testsupport.Storage;
import java.net.URI;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.MediaType;

class MediaRouteTest extends GatewayTest {

  private static final String TEN_BYTES = "0123456789";
  private final String id = UUID.randomUUID().toString();

  @Test
  void servesAPlaylistWithItsMetadata() {
    Storage.put(Storage.MEDIA_BUCKET, id + "/hls/master.m3u8", "application/vnd.apple.mpegurl", TEN_BYTES);

    client.get().uri("/media/{id}/hls/master.m3u8", id).exchange()
        .expectStatus().isOk()
        .expectHeader().contentType("application/vnd.apple.mpegurl")
        .expectHeader().contentLength(10)
        .expectHeader().valueEquals("Cache-Control", "no-cache")
        .expectHeader().valueEquals("Accept-Ranges", "bytes")
        .expectHeader().exists("ETag")
        .expectHeader().exists("Last-Modified")
        .expectBody(String.class).isEqualTo(TEN_BYTES);
  }

  @Test
  void segmentsAndThumbnailsAreCachedForAnHour() {
    Storage.put(Storage.MEDIA_BUCKET, id + "/hls/360p/seg_00001.m4s", "video/iso.segment", TEN_BYTES);
    Storage.put(Storage.MEDIA_BUCKET, id + "/thumbnails/poster.jpg", "image/jpeg", TEN_BYTES);

    client.get().uri("/media/{id}/hls/360p/seg_00001.m4s", id).exchange()
        .expectStatus().isOk()
        .expectHeader().valueEquals("Cache-Control", "public, max-age=3600");
    client.get().uri("/media/{id}/thumbnails/poster.jpg", id).exchange()
        .expectStatus().isOk()
        .expectHeader().contentType(MediaType.IMAGE_JPEG)
        .expectHeader().valueEquals("Cache-Control", "public, max-age=3600");
  }

  @Test
  void passesRangeRequestsThrough() {
    Storage.put(Storage.MEDIA_BUCKET, id + "/hls/360p/seg_00001.m4s", "video/iso.segment", TEN_BYTES);

    client.get().uri("/media/{id}/hls/360p/seg_00001.m4s", id).header("Range", "bytes=2-4").exchange()
        .expectStatus().isEqualTo(206)
        .expectHeader().valueEquals("Content-Range", "bytes 2-4/10")
        .expectHeader().contentLength(3)
        .expectBody(String.class).isEqualTo("234");
  }

  @Test
  void anUnsatisfiableRangeIs416() {
    Storage.put(Storage.MEDIA_BUCKET, id + "/hls/360p/seg_00001.m4s", "video/iso.segment", TEN_BYTES);

    client.get().uri("/media/{id}/hls/360p/seg_00001.m4s", id).header("Range", "bytes=50-60").exchange()
        .expectStatus().isEqualTo(416);
  }

  @Test
  void answersConditionalRequestsWith304() {
    Storage.put(Storage.MEDIA_BUCKET, id + "/hls/master.m3u8", "application/vnd.apple.mpegurl", TEN_BYTES);
    String etag = client.get().uri("/media/{id}/hls/master.m3u8", id).exchange()
        .expectStatus().isOk()
        .returnResult(String.class).getResponseHeaders().getETag();

    client.get().uri("/media/{id}/hls/master.m3u8", id).header("If-None-Match", etag).exchange()
        .expectStatus().isNotModified()
        .expectHeader().valueEquals("Cache-Control", "no-cache");
  }

  @Test
  void headReturnsMetadataWithoutABody() {
    Storage.put(Storage.MEDIA_BUCKET, id + "/thumbnails/poster.jpg", "image/jpeg", TEN_BYTES);

    client.head().uri("/media/{id}/thumbnails/poster.jpg", id).exchange()
        .expectStatus().isOk()
        .expectHeader().contentType(MediaType.IMAGE_JPEG)
        .expectHeader().contentLength(10)
        .expectHeader().exists("ETag")
        .expectBody().isEmpty();
  }

  @Test
  void missingObjectsAre404() {
    client.get().uri("/media/{id}/hls/master.m3u8", id).exchange()
        .expectStatus().isNotFound()
        .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON);
    client.head().uri("/media/{id}/hls/master.m3u8", id).exchange().expectStatus().isNotFound();
  }

  @Test
  void rawUploadsCannotBeReached() {
    Storage.put(Storage.UPLOADS_BUCKET, id + "/source", "video/mp4", "secret");

    client.get().uri("/media/{id}/source", id).exchange().expectStatus().isNotFound();
  }

  /** Absolute URIs, so the client sends the path exactly as written. */
  @ParameterizedTest
  @ValueSource(strings = {"/../uploads/x", "/hls/../../x", "/%2e%2e/x", "/hls%2Fmaster.m3u8"})
  void traversalIsRejected(String suffix) {
    client.get().uri(URI.create("http://localhost:" + port + "/media/" + id + suffix)).exchange()
        .expectStatus().isBadRequest();
  }

  @Test
  void aPathWithoutAVideoIdIsRejected() {
    client.get().uri("/media/not-a-uuid/hls/master.m3u8").exchange().expectStatus().isBadRequest();
  }

  @Test
  void otherMethodsAre405() {
    client.post().uri("/media/{id}/hls/master.m3u8", id).exchange()
        .expectStatus().isEqualTo(405)
        .expectHeader().valueEquals("Allow", "GET, HEAD");
    client.delete().uri("/media/{id}/hls/master.m3u8", id).exchange().expectStatus().isEqualTo(405);
  }
}
```

`gateway/src/test/java/com/bograh/streaming/gateway/media/MediaOutageTest.java`:

```java
package com.bograh.streaming.gateway.media;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.FakeServer;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.http.MediaType;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

/** Storage that answers 500 to everything. Opens the media breaker, so the context is discarded. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
    "management.tracing.export.otlp.enabled=false",
    "management.otlp.metrics.export.enabled=false"})
@AutoConfigureWebTestClient
@DirtiesContext
class MediaOutageTest {

  static final FakeServer STORAGE = FakeServer.start();

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry registry) {
    registry.add("streaming.gateway.media.endpoint", STORAGE::uri);
  }

  @Autowired WebTestClient client;

  @Test
  void storageFailuresAre503AndOpenTheBreaker() {
    STORAGE.respond(500, "<Error><Code>InternalError</Code></Error>");
    String path = "/media/" + UUID.randomUUID() + "/hls/master.m3u8";

    for (int i = 0; i < 10; i++) {
      client.get().uri(path).exchange()
          .expectStatus().isEqualTo(503)
          .expectHeader().valueEquals("Retry-After", "30")
          .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON);
    }
    assertThat(STORAGE.requests()).isNotEmpty();

    STORAGE.reset();
    client.get().uri(path).exchange().expectStatus().isEqualTo(503);

    assertThat(STORAGE.requests()).as("an open breaker does not call storage").isEmpty();
  }
}
```

- [ ] **Step 5: Run them to verify they fail**

Run: `cd gateway && ./mvnw -B -q test -Dtest='MediaRouteTest,MediaOutageTest'`
Expected: FAIL. Every `/media` request returns 404, because no route exists yet.

- [ ] **Step 6: Implement the media properties, handler and routes**

Append to `gateway/src/main/resources/application.yaml`, under `streaming.gateway`:

```yaml
    media:
      # Compose sets http://seaweedfs:8333.
      endpoint: http://localhost:8333
      access-key: devaccesskey
      secret-key: devsecretkey
```

The result is:

```yaml
streaming:
  gateway:
    # Compose sets http://video:8080.
    video-uri: http://localhost:8080
    media:
      # Compose sets http://seaweedfs:8333.
      endpoint: http://localhost:8333
      access-key: devaccesskey
      secret-key: devsecretkey
```

`gateway/src/main/java/com/bograh/streaming/gateway/media/MediaProperties.java`:

```java
package com.bograh.streaming.gateway.media;

import java.net.URI;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Read-only access to the media bucket (ADR-0077). */
@ConfigurationProperties("streaming.gateway.media")
public record MediaProperties(
    URI endpoint,
    @DefaultValue("us-east-1") String region,
    String accessKey,
    String secretKey,
    @DefaultValue("media") String bucket) {}
```

`gateway/src/main/java/com/bograh/streaming/gateway/media/MediaHandler.java`:

```java
package com.bograh.streaming.gateway.media;

import com.bograh.streaming.gateway.web.Problems;
import java.time.Instant;
import java.util.EnumSet;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;
import org.springframework.cloud.circuitbreaker.resilience4j.ReactiveResilience4JCircuitBreakerFactory;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.InvalidMediaTypeException;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * Streams objects from the media bucket (ADR-0049) with the ADR-0111 cache headers. Storage calls run in
 * the "media" breaker. Storage's answers about the object (304, 404, 412, 416) are responses, not failures.
 */
public class MediaHandler {

  static final String BREAKER = "media";

  private static final Set<HttpStatus> OBJECT_ANSWERS = EnumSet.of(HttpStatus.NOT_MODIFIED, HttpStatus.NOT_FOUND,
      HttpStatus.PRECONDITION_FAILED, HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE);

  private final S3AsyncClient s3;
  private final String bucket;
  private final ReactiveResilience4JCircuitBreakerFactory breakers;

  public MediaHandler(S3AsyncClient s3, String bucket, ReactiveResilience4JCircuitBreakerFactory breakers) {
    this.s3 = s3;
    this.bucket = bucket;
    this.breakers = breakers;
  }

  public Mono<ServerResponse> get(ServerRequest request) {
    return withKey(request, key -> {
      GetObjectRequest.Builder object = GetObjectRequest.builder().bucket(bucket).key(key);
      header(request, HttpHeaders.RANGE).ifPresent(object::range);
      header(request, HttpHeaders.IF_NONE_MATCH).ifPresent(object::ifNoneMatch);
      ifModifiedSince(request).ifPresent(object::ifModifiedSince);
      return Mono.fromFuture(() -> s3.getObject(object.build(), AsyncResponseTransformer.toPublisher()))
          .flatMap(body -> {
            GetObjectResponse r = body.response();
            HttpStatus status = r.contentRange() == null ? HttpStatus.OK : HttpStatus.PARTIAL_CONTENT;
            ServerResponse.BodyBuilder response = metadata(ServerResponse.status(status), key, r.eTag(),
                r.lastModified())
                .contentType(contentType(r.contentType()))
                .contentLength(r.contentLength());
            if (r.contentRange() != null) response.header(HttpHeaders.CONTENT_RANGE, r.contentRange());
            return response.body(BodyInserters.fromDataBuffers(
                Flux.from(body).map(DefaultDataBufferFactory.sharedInstance::wrap)));
          });
    });
  }

  public Mono<ServerResponse> head(ServerRequest request) {
    return withKey(request, key -> {
      HeadObjectRequest.Builder object = HeadObjectRequest.builder().bucket(bucket).key(key);
      header(request, HttpHeaders.IF_NONE_MATCH).ifPresent(object::ifNoneMatch);
      ifModifiedSince(request).ifPresent(object::ifModifiedSince);
      return Mono.fromFuture(() -> s3.headObject(object.build()))
          .flatMap(r -> metadata(ServerResponse.ok(), key, r.eTag(), r.lastModified())
              .contentType(contentType(r.contentType()))
              .contentLength(r.contentLength())
              .build());
    });
  }

  private Mono<ServerResponse> withKey(ServerRequest request, Function<String, Mono<ServerResponse>> fetch) {
    Optional<String> key = MediaKey.fromPath(request.uri().getRawPath());
    if (key.isEmpty()) return Problems.response(HttpStatus.BAD_REQUEST, "Invalid media path");
    Mono<ServerResponse> answered = fetch.apply(key.get())
        .onErrorResume(S3Exception.class, e -> objectAnswer(e, key.get()));
    // Created per request so the configured defaults always apply; the registry keeps one breaker.
    return breakers.create(BREAKER).run(answered,
        error -> Problems.serviceUnavailable("Media storage is unavailable"));
  }

  private static Mono<ServerResponse> objectAnswer(S3Exception e, String key) {
    HttpStatus status = HttpStatus.resolve(e.statusCode());
    if (status == null || !OBJECT_ANSWERS.contains(status)) return Mono.error(e);
    if (status == HttpStatus.NOT_FOUND) return Problems.response(status, "No such media object");
    ServerResponse.BodyBuilder response = ServerResponse.status(status)
        .header(HttpHeaders.CACHE_CONTROL, MediaKey.cacheControl(key));
    if (e.awsErrorDetails() != null) {
      e.awsErrorDetails().sdkHttpResponse().firstMatchingHeader(HttpHeaders.ETAG).ifPresent(response::eTag);
    }
    return response.build();
  }

  private static ServerResponse.BodyBuilder metadata(ServerResponse.BodyBuilder response, String key,
      @Nullable String eTag, @Nullable Instant lastModified) {
    response.header(HttpHeaders.CACHE_CONTROL, MediaKey.cacheControl(key))
        .header(HttpHeaders.ACCEPT_RANGES, "bytes");
    if (eTag != null) response.eTag(eTag);
    if (lastModified != null) response.lastModified(lastModified);
    return response;
  }

  private static MediaType contentType(@Nullable String value) {
    if (value == null) return MediaType.APPLICATION_OCTET_STREAM;
    try {
      return MediaType.parseMediaType(value);
    } catch (InvalidMediaTypeException e) {
      return MediaType.APPLICATION_OCTET_STREAM;
    }
  }

  private static Optional<String> header(ServerRequest request, String name) {
    return request.headers().header(name).stream().findFirst();
  }

  private static Optional<Instant> ifModifiedSince(ServerRequest request) {
    long millis = request.headers().asHttpHeaders().getIfModifiedSince();
    return millis < 0 ? Optional.empty() : Optional.of(Instant.ofEpochMilli(millis));
  }
}
```

`gateway/src/main/java/com/bograh/streaming/gateway/media/MediaConfiguration.java`:

```java
package com.bograh.streaming.gateway.media;

import java.time.Duration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.cloud.circuitbreaker.resilience4j.ReactiveResilience4JCircuitBreakerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.web.reactive.function.server.RequestPredicates;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Configuration;

/** The read-only /media route (ADR-0049). Not a proxied gateway route: a router function streams from S3. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(MediaProperties.class)
public class MediaConfiguration {

  /** SeaweedFS needs path-style addressing and checksums only when required (the storage spike). */
  @Bean
  S3AsyncClient mediaS3Client(MediaProperties props) {
    return S3AsyncClient.builder()
        .endpointOverride(props.endpoint())
        .region(Region.of(props.region()))
        .credentialsProvider(StaticCredentialsProvider.create(
            AwsBasicCredentials.create(props.accessKey(), props.secretKey())))
        .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
        .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
        .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
        .httpClientBuilder(NettyNioAsyncHttpClient.builder().connectionTimeout(Duration.ofSeconds(2)))
        .build();
  }

  @Bean
  MediaHandler mediaHandler(S3AsyncClient mediaS3Client, MediaProperties props,
      ReactiveResilience4JCircuitBreakerFactory breakers) {
    return new MediaHandler(mediaS3Client, props.bucket(), breakers);
  }

  /** HEAD is declared before GET so a HEAD never falls through to the GET handler. */
  @Bean
  RouterFunction<ServerResponse> mediaRoutes(MediaHandler handler) {
    return RouterFunctions.route()
        .HEAD("/media/**", handler::head)
        .GET("/media/**", handler::get)
        .route(RequestPredicates.path("/media/**"), request -> ServerResponse.status(HttpStatus.METHOD_NOT_ALLOWED)
            .header(HttpHeaders.ALLOW, "GET, HEAD")
            .build())
        .build();
  }
}
```

- [ ] **Step 7: Run all the tests**

Run: `cd gateway && ./mvnw -B -q verify`
Expected: BUILD SUCCESS. This covers `MediaKeyTest`, `MediaRouteTest`, `MediaOutageTest` and all the earlier tests.

If `headReturnsMetadataWithoutABody` fails only on `contentLength(10)` because the server rewrote `Content-Length` to 0 for HEAD, the problem is in the server, not the handler. Check with `curl -I` against a running gateway. Then add `.header(HttpHeaders.CONTENT_LENGTH, Long.toString(r.contentLength()))` in `head` in place of `.contentLength(...)` and re-run. Don't remove the assertion.

- [ ] **Step 8: Commit**

```bash
git add gateway
git commit -m "feat(gateway): /media streams from the media bucket with range, conditional and cache headers behind a breaker"
```

---

### Task 4: The dev-only HLS test player

**Files:**
- Create: `gateway/src/main/resources/dev/player.html`
- Create: `gateway/src/main/java/com/bograh/streaming/gateway/dev/DevPlayerConfiguration.java`
- Test: `gateway/src/test/java/com/bograh/streaming/gateway/dev/DevPlayerTest.java`
- Modify: `gateway/src/test/java/com/bograh/streaming/gateway/dev/DevProfileGuardTest.java`

**Interfaces:**
- Consumes: `DevGatewayTest` and `DevProfileGuardTest` (Task 2), and the `/videos/{id}/playback` route (Task 1) and `/media` (Task 3), which the page calls.
- Produces: the `devPlayerRoutes` bean (`GET /dev/player`).

- [ ] **Step 1: Write the failing tests**

`gateway/src/test/java/com/bograh/streaming/gateway/dev/DevPlayerTest.java`:

```java
package com.bograh.streaming.gateway.dev;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.DevGatewayTest;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;

class DevPlayerTest extends DevGatewayTest {

  @Test
  void servesThePlayerPageWithPinnedHlsJs() {
    String page = client.get().uri("/dev/player?video=abc").exchange()
        .expectStatus().isOk()
        .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_HTML)
        .expectBody(String.class).returnResult().getResponseBody();

    assertThat(page)
        .contains("https://cdn.jsdelivr.net/npm/hls.js@1.7.3/dist/hls.min.js")
        .contains("integrity=\"sha384-cciJ0zi8d1uMKC2zJd7jvPY4HQt7W4ByUI/FlMkltvBi31aW61rcpVBhpmW8/NwX\"")
        .contains("crossorigin=\"anonymous\"")
        .contains("/playback");
  }
}
```

In `DevProfileGuardTest`, add a test for the player and make the scan expect both configurations. Add this test method:

```java
  @Test
  void thePlayerIsNotServedOutsideTheDevProfile() {
    assertThat(context.containsBean("devPlayerRoutes")).isFalse();
    assertThat(context.getBeanNamesForType(DevPlayerConfiguration.class)).isEmpty();

    client.get().uri("/dev/player").exchange().expectStatus().isNotFound();
  }
```

In `everyDevComponentIsGuardedByTheDevProfile`, replace `assertThat(components).contains(DevIdentityConfiguration.class);` with:

```java
    assertThat(components).contains(DevIdentityConfiguration.class, DevPlayerConfiguration.class);
```

- [ ] **Step 2: Run them to verify they fail**

Run: `cd gateway && ./mvnw -B -q test -Dtest='DevPlayerTest,DevProfileGuardTest'`
Expected: compilation fails because `DevPlayerConfiguration` doesn't exist.

- [ ] **Step 3: Implement the page and its configuration**

`gateway/src/main/resources/dev/player.html`:

```html
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Dev player</title>
  <!-- Dev only (ADR-0100). hls.js is pinned with SRI (ADR-0109): change the version and the hash together. -->
  <script src="https://cdn.jsdelivr.net/npm/hls.js@1.7.3/dist/hls.min.js"
          integrity="sha384-cciJ0zi8d1uMKC2zJd7jvPY4HQt7W4ByUI/FlMkltvBi31aW61rcpVBhpmW8/NwX"
          crossorigin="anonymous"></script>
  <style>
    body { font-family: system-ui, sans-serif; margin: 2rem; }
    video { width: min(960px, 100%); background: #000; }
  </style>
</head>
<body>
  <h1>Dev player</h1>
  <form method="get" action="/dev/player">
    <label>Video ID <input name="video" size="40" required></label>
    <button type="submit">Play</button>
  </form>
  <p id="status-line"></p>
  <video id="video" controls></video>
  <script>
    const statusLine = document.getElementById('status-line');
    const video = document.getElementById('video');
    const id = new URLSearchParams(location.search).get('video');

    async function play(id) {
      statusLine.textContent = 'Loading…';
      const response = await fetch('/videos/' + encodeURIComponent(id) + '/playback');
      if (!response.ok) throw new Error('Playback is not available (HTTP ' + response.status + ')');
      const { url } = await response.json();
      if (window.Hls && Hls.isSupported()) {
        const hls = new Hls();
        hls.on(Hls.Events.ERROR, (_, data) => {
          if (data.fatal) statusLine.textContent = 'Playback error: ' + data.details;
        });
        hls.loadSource(url);
        hls.attachMedia(video);
      } else if (video.canPlayType('application/vnd.apple.mpegurl')) {
        video.src = url;
      } else {
        throw new Error('This browser cannot play HLS');
      }
      statusLine.textContent = 'Playing ' + url;
    }

    if (id) {
      document.querySelector('input[name=video]').value = id;
      play(id).catch(e => { statusLine.textContent = String(e); });
    }
  </script>
</body>
</html>
```

`gateway/src/main/java/com/bograh/streaming/gateway/dev/DevPlayerConfiguration.java`:

```java
package com.bograh.streaming.gateway.dev;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.Resource;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.RequestPredicates;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;

/**
 * The HLS test player at /dev/player?video={id}, dev profile only (ADR-0100). The page lives outside
 * static/, so Boot never serves it on its own. The SPA replaces it in phase 6.
 */
@Configuration(proxyBeanMethods = false)
@Profile("dev")
public class DevPlayerConfiguration {

  @Bean
  RouterFunction<ServerResponse> devPlayerRoutes() {
    Resource page = new ClassPathResource("dev/player.html");
    return RouterFunctions.route(RequestPredicates.GET("/dev/player"),
        request -> ServerResponse.ok().contentType(MediaType.TEXT_HTML).bodyValue(page));
  }
}
```

- [ ] **Step 4: Run all the tests**

Run: `cd gateway && ./mvnw -B -q verify`
Expected: BUILD SUCCESS.

- [ ] **Step 5: Commit**

```bash
git add gateway
git commit -m "feat(gateway): dev-only HLS test player with hls.js pinned by SRI"
```

---

### Task 5: Trace propagation, image, README and gateway CI

**Files:**
- Test: `gateway/src/test/java/com/bograh/streaming/gateway/TracePropagationTest.java`
- Create: `gateway/Dockerfile`, `gateway/README.md`, `.github/workflows/gateway.yml`

**Interfaces:**
- Consumes: `GatewayTest` (Tasks 1 and 3).
- Produces: the image built with `docker build -f gateway/Dockerfile .` from the repository root (used by compose in Task 6).

- [ ] **Step 1: Write the trace propagation test**

`gateway/src/test/java/com/bograh/streaming/gateway/TracePropagationTest.java`:

```java
package com.bograh.streaming.gateway;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.GatewayTest;
import org.junit.jupiter.api.Test;

/** W3C trace context reaches Video, so a trace spans the edge too (ADR-0068). */
class TracePropagationTest extends GatewayTest {

  private static final String TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
  private static final String CALLER_SPAN = "00f067aa0ba902b7";

  @Test
  void continuesTheCallersTraceInAChildSpan() {
    client.get().uri("/videos").header("traceparent", "00-" + TRACE_ID + "-" + CALLER_SPAN + "-01")
        .exchange().expectStatus().isOk();

    assertThat(VIDEO.lastRequest().headers().get("traceparent"))
        .startsWith("00-" + TRACE_ID + "-")
        .doesNotContain(CALLER_SPAN);
  }

  @Test
  void startsATraceWhenThereIsNone() {
    client.get().uri("/videos").exchange().expectStatus().isOk();

    assertThat(VIDEO.lastRequest().headers().get("traceparent")).matches("00-[0-9a-f]{32}-[0-9a-f]{16}-01");
  }
}
```

- [ ] **Step 2: Run it**

Run: `cd gateway && ./mvnw -B -q test -Dtest=TracePropagationTest`
Expected: PASS. Spring Cloud Gateway instruments its HTTP client with Micrometer Observation when an `ObservationRegistry` exists, and the OpenTelemetry starter provides one with W3C propagation.

If `startsATraceWhenThereIsNone` fails with a null header, check that `spring.cloud.gateway.server.webflux.observability.enabled` is not `false` anywhere. Don't add a hand-written propagation filter.

- [ ] **Step 3: Add the Dockerfile**

`gateway/Dockerfile`:

```dockerfile
# syntax=docker/dockerfile:1
# Build from the repository root: docker build -f gateway/Dockerfile .
# The gateway uses neither the contracts nor the messaging library, so only gateway/ is copied.
FROM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY gateway gateway
RUN --mount=type=cache,target=/root/.m2 \
    cd gateway && ./mvnw -B -q package -DskipTests

FROM eclipse-temurin:25-jre
RUN useradd --system --no-create-home app
COPY --from=build /src/gateway/target/gateway.jar /app/gateway.jar
USER app
EXPOSE 8081
ENTRYPOINT ["java", "-jar", "/app/gateway.jar"]
```

Run: `docker build -f gateway/Dockerfile -t gateway:dev .`
Expected: the image builds.

- [ ] **Step 4: Write the README**

`gateway/README.md`:

````markdown
# gateway

The edge gateway (spec `docs/superpowers/specs/2026-10-23-phase-1-video-pipeline-design.md` §6): Spring
Cloud Gateway (WebFlux) on Spring Boot 4.0 and Spring Cloud 2025.1 (ADR-0106). It listens on port 8081.

## Routes

| Path | Target |
|---|---|
| `/videos/**`, `/me/videos/**` | Video (`streaming.gateway.video-uri`), behind the `video` breaker |
| `/media/{videoId}/**` | GET/HEAD streamed from the `media` bucket (ADR-0049), behind the `media` breaker |
| `/dev/player?video={id}` | the HLS test player, dev profile only (ADR-0100) |

* **Breakers (ADR-0110):** ADR-0086 defaults, a 10 s time limit, and 5xx/timeouts/connection errors counted. There are no retries. A failure or open breaker answers `503` problem+json with `Retry-After: 30`.
* **/media (ADR-0111):** `Range` and conditional requests are passed through. `.m3u8` gets `Cache-Control: no-cache`, everything else `public, max-age=3600`. Paths that aren't `{uuid}/plain/segments` get 400.

## Identity

Client `X-User-*` headers are always stripped (ADR-0017). Under the `dev` profile, a stub adds
`X-User-Id` and `X-User-Roles`:

| `X-Dev-User` | Identity sent |
|---|---|
| absent | `dev-user-1` / `user` |
| `dev-user-2` | `dev-user-2` / `user` |
| `dev-admin` | `dev-admin` / `user,admin` |
| `none` | no identity (anonymous) |

`DevProfileGuardTest` fails the build if a dev-only bean can load outside the dev profile.

## Run

    ./mvnw -B verify                                         # Docker needed (SeaweedFS via Testcontainers)
    ./mvnw spring-boot:run -Dspring-boot.run.profiles=dev    # against deploy/compose/up.sh
    docker build -f gateway/Dockerfile .                     # from the repository root

## Settings

| Property | Default |
|---|---|
| `streaming.gateway.video-uri` | `http://localhost:8080` |
| `streaming.gateway.media.endpoint` / `access-key` / `secret-key` / `bucket` | `http://localhost:8333` / `devaccesskey` / `devsecretkey` / `media` |
| `streaming.gateway.resilience.timeout` | `10s` (ADR-0110) |
| `streaming.gateway.dev-identity.default-user` / `users` | see `application-dev.yaml` |
````

- [ ] **Step 5: Add the CI workflow**

`.github/workflows/gateway.yml`:

```yaml
name: gateway
on:
  push:
    branches: [main]
    paths:
      - "gateway/**"
      - "deploy/compose/seaweedfs/**"
      - ".github/workflows/gateway.yml"
      - ".github/actions/**"
  pull_request:
    paths:
      - "gateway/**"
      - "deploy/compose/seaweedfs/**"
      - ".github/workflows/gateway.yml"
      - ".github/actions/**"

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
        working-directory: gateway

  image:
    runs-on: ubuntu-latest
    timeout-minutes: 20
    steps:
      - uses: actions/checkout@v5
      - run: docker build -f gateway/Dockerfile -t gateway:ci .
```

- [ ] **Step 6: Verify and commit**

Run: `cd gateway && ./mvnw -B -q verify`
Expected: BUILD SUCCESS.

```bash
git add gateway .github/workflows/gateway.yml
git commit -m "feat(gateway): trace propagation test, image, README and CI"
```

---

### Task 6: Compose wiring under the `apps` profile

**Files:**
- Modify: `deploy/compose/compose.yaml` (add four services before `volumes:`)
- Modify: `deploy/compose/up.sh`
- Modify: `deploy/compose/README.md`
- Modify: `README.md`

**Interfaces:**
- Consumes: the images built from `video/Dockerfile`, `media-processing/Dockerfile` and `gateway/Dockerfile`. These are the existing environment variable and property names:
  * Video: Spring relaxed binding of `spring.datasource.*`, `spring.kafka.bootstrap-servers`, `streaming.storage.*` and `management.*`;
  * Media Processing: `KAFKA_BROKERS`, `DATABASE_URL`, `S3_ENDPOINT`, `OTEL_EXPORTER_OTLP_ENDPOINT`;
  * Gateway: `streaming.gateway.video-uri`, `streaming.gateway.media.endpoint`, `spring.profiles.active`.
- Produces: `deploy/compose/up.sh --apps`, and the gateway on `http://localhost:8081` (used by Task 7).

- [ ] **Step 1: Add the services**

In `deploy/compose/compose.yaml`, add the following services after `kafbat-ui` (before the top-level `volumes:`). The healthchecks use bash's `/dev/tcp`, because neither runtime image has curl or wget.

```yaml
  # Application services: opt-in with `up.sh --apps` (ADR-0108). Only the gateway publishes a host port
  # (ADR-0017).
  video:
    profiles: [apps]
    build:
      context: ../..
      dockerfile: video/Dockerfile
    image: streaming/video:dev
    depends_on:
      postgres:
        condition: service_healthy
      kafka:
        condition: service_healthy
      seaweedfs:
        condition: service_healthy
    environment:
      SPRING_DATASOURCE_URL: jdbc:postgresql://postgres:5432/video
      SPRING_KAFKA_BOOTSTRAP_SERVERS: kafka:9092
      STREAMING_STORAGE_ENDPOINT: http://seaweedfs:8333
      # Pre-signed URLs are used by clients on the host (spec §4.3).
      STREAMING_STORAGE_PUBLIC_ENDPOINT: http://localhost:8333
      MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT: http://lgtm:4318/v1/traces
      MANAGEMENT_OTLP_METRICS_EXPORT_URL: http://lgtm:4318/v1/metrics
    healthcheck:
      test: ["CMD", "bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/8080 && printf 'GET /actuator/health HTTP/1.0\\r\\n\\r\\n' >&3 && head -1 <&3 | grep -q ' 200 '"]
      interval: 5s
      timeout: 5s
      retries: 30
      start_period: 30s

  transcoder:
    profiles: [apps]
    build:
      context: ../..
      dockerfile: media-processing/Dockerfile
    image: streaming/media-processing:dev
    command: ["transcoder"]
    depends_on: &media-processing-depends-on
      postgres:
        condition: service_healthy
      kafka:
        condition: service_healthy
      seaweedfs:
        condition: service_healthy
    environment: &media-processing-environment
      KAFKA_BROKERS: kafka:9092
      DATABASE_URL: postgres://media:media@postgres:5432/media?sslmode=disable
      S3_ENDPOINT: http://seaweedfs:8333
      OTEL_EXPORTER_OTLP_ENDPOINT: http://lgtm:4318
    healthcheck: &media-processing-healthcheck
      test: ["CMD", "bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/8080 && printf 'GET /healthz HTTP/1.0\\r\\n\\r\\n' >&3 && head -1 <&3 | grep -q ' 200 '"]
      interval: 5s
      timeout: 5s
      retries: 30
      start_period: 10s

  thumbnailer:
    profiles: [apps]
    build:
      context: ../..
      dockerfile: media-processing/Dockerfile
    image: streaming/media-processing:dev
    command: ["thumbnailer"]
    depends_on: *media-processing-depends-on
    environment: *media-processing-environment
    healthcheck: *media-processing-healthcheck

  gateway:
    profiles: [apps]
    build:
      context: ../..
      dockerfile: gateway/Dockerfile
    image: streaming/gateway:dev
    depends_on:
      video:
        condition: service_started
    ports:
      - "127.0.0.1:8081:8081"
    environment:
      # Stub identity and the dev player (spec §6.3, ADR-0100).
      SPRING_PROFILES_ACTIVE: dev
      STREAMING_GATEWAY_VIDEO_URI: http://video:8080
      STREAMING_GATEWAY_MEDIA_ENDPOINT: http://seaweedfs:8333
      MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT: http://lgtm:4318/v1/traces
      MANAGEMENT_OTLP_METRICS_EXPORT_URL: http://lgtm:4318/v1/metrics
    healthcheck:
      test: ["CMD", "bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/8081 && printf 'GET /actuator/health HTTP/1.0\\r\\n\\r\\n' >&3 && head -1 <&3 | grep -q ' 200 '"]
      interval: 5s
      timeout: 5s
      retries: 30
      start_period: 30s
```

Run: `docker compose -f deploy/compose/compose.yaml --profile apps config --quiet && echo ok`
Expected: `ok`.

- [ ] **Step 2: Add `--apps` to `up.sh`**

Replace `deploy/compose/up.sh` with:

```bash
#!/usr/bin/env bash
# Starts the local stack and waits until long-running services are up.
# --apps also builds and starts video, transcoder, thumbnailer and gateway (ADR-0108).
set -euo pipefail
cd "$(dirname "$0")"
APPS=0
for arg in "$@"; do
  case "$arg" in
    --apps) APPS=1 ;;
    *) echo "usage: $0 [--apps]" >&2; exit 2 ;;
  esac
done
DC=(docker compose -f compose.yaml)
"${DC[@]}" up -d --wait --wait-timeout 240 postgres kafka seaweedfs redis mailpit lgtm
"${DC[@]}" run --rm kafka-init
"${DC[@]}" run --rm seaweedfs-init
"${DC[@]}" up -d kafbat-ui
if (( APPS )); then
  # After topics and buckets exist: the services expect both at startup.
  "${DC[@]}" --profile apps up -d --build --wait --wait-timeout 600 video transcoder thumbnailer gateway
fi
```

- [ ] **Step 3: Start it and check it**

Run: `deploy/compose/up.sh --apps`
Expected: it exits 0, and `docker compose -f deploy/compose/compose.yaml --profile apps ps` shows all four services as `healthy`.

Then check by hand:

```bash
curl -fsS http://localhost:8081/actuator/health                    # {"status":"UP"...}
curl -fsS 'http://localhost:8081/videos?limit=1'                   # {"items":[],...} (or existing READY videos)
curl -fsS http://localhost:8081/me/videos                          # dev-user-1's videos
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:8081/dev/player   # 200
```

- [ ] **Step 4: Document it**

In `deploy/compose/README.md`, add this row to the table, after Kafbat UI:

```markdown
| Gateway (`--apps`) | `http://localhost:8081` | the only application port on the host (ADR-0017); dev profile: stub identity (`X-Dev-User`: `dev-user-1` default, `dev-user-2`, `dev-admin`, `none`) and `/dev/player?video={id}` |
```

Then replace the `## Commands` block with:

````markdown
## Commands

```bash
./up.sh                                   # start + provision topics and buckets (infrastructure only)
./up.sh --apps                            # also build and start video, transcoder, thumbnailer, gateway (ADR-0108)
./smoke-test.sh [component...]            # postgres kafka seaweedfs redis mailpit lgtm kafbat
docker compose -f compose.yaml --profile apps down -v    # stop everything and delete data
```

The application services carry the `apps` profile, so a plain `up.sh` leaves them stopped. You can then
run one of them from the IDE without a container competing for its consumer group. Video, transcoder and
thumbnailer publish no host ports: reach Video through the gateway.
````

In the root `README.md`, replace the Quickstart code block with:

```bash
scripts/check-toolchain.sh          # Java 25, Go 1.26+, Docker Compose, buf, protoc-gen-go
deploy/compose/up.sh                # start the local stack (infrastructure only)
deploy/compose/smoke-test.sh        # verify every component
contracts/check.sh                  # lint/breaking/generate the Protobuf contracts
deploy/compose/up.sh --apps         # also build and start the services; the gateway is http://localhost:8081
tests/e2e/pipeline.sh               # upload → READY → playback → delete, through the gateway
```

- [ ] **Step 5: Commit**

```bash
git add deploy/compose README.md
git commit -m "feat(compose): video, transcoder, thumbnailer and gateway under the apps profile"
```

---

### Task 7: The pipeline end-to-end test and its CI workflow

**Files:**
- Create: `tests/e2e/pipeline.sh` (executable)
- Create: `.github/workflows/pipeline-e2e.yml`

**Interfaces:**
- Consumes: the running stack from `deploy/compose/up.sh --apps` (Task 6), with the gateway on `http://localhost:8081` in the dev profile.
  * Video's JSON (spec §4.3): `POST /videos` returns `{video:{id,...}, upload:{partSizeBytes, parts:[{partNumber,url}], expiresAt}}`.
  * `GET /videos/{id}` returns `{id, status, thumbnailKey, renditions:[{name,width,height,bandwidthBps}], failureReason, failureDetail, ...}`.
  * `GET /videos/{id}/playback` returns `{url}`.
  * The HLS layout (1c): `master.m3u8`, plus per rendition `{name}/index.m3u8`, `{name}/init.mp4` and `{name}/seg_NNNNN.m4s`, all with relative URIs.
- Produces: the `pipeline-e2e` workflow.

- [ ] **Step 1: Write the script**

`tests/e2e/pipeline.sh`:

```bash
#!/usr/bin/env bash
# End-to-end test of the video pipeline through the gateway (spec 2026-10-23 §7).
# Start the stack first: deploy/compose/up.sh --apps
# Needs curl, jq, ffmpeg and docker on the host.
set -euo pipefail

GATEWAY="${GATEWAY:-http://localhost:8081}"
TIMEOUT="${TIMEOUT:-300}" # seconds to wait for each asynchronous step
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/deploy/compose/compose.yaml")
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

log() { printf '==> %s\n' "$*" >&2; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

# call METHOD URL [JSON]: prints the HTTP status; the body is in $WORK/body.
call() {
  local method=$1 url=$2 data=${3:-}
  local args=(-sS -o "$WORK/body" -w '%{http_code}' -X "$method" "$url")
  if [[ -n "$data" ]]; then args+=(-H 'Content-Type: application/json' --data "$data"); fi
  curl "${args[@]}"
}

# expect STATUS METHOD URL [JSON]: like call, but fails unless the status matches.
expect() {
  local want=$1 got
  shift
  got=$(call "$@")
  [[ "$got" == "$want" ]] || fail "$1 $2: expected $want, got $got: $(head -c 500 "$WORK/body")"
}

wait_for_gateway() {
  local deadline=$((SECONDS + 120))
  until curl -fsS "$GATEWAY/actuator/health" >/dev/null 2>&1; do
    (( SECONDS < deadline )) || fail "the gateway at $GATEWAY is not healthy"
    sleep 2
  done
}

# upload FILE CONTENT_TYPE TITLE: creates the video, PUTs every part, completes the upload; prints the ID.
upload() {
  local file=$1 type=$2 title=$3 size id part_size parts='[]' n url etag
  size=$(stat -c %s "$file")
  expect 201 POST "$GATEWAY/videos" \
    "$(jq -n --arg t "$title" --arg c "$type" --argjson s "$size" '{title: $t, sizeBytes: $s, contentType: $c}')"
  cp "$WORK/body" "$WORK/created.json"
  id=$(jq -r .video.id "$WORK/created.json")
  part_size=$(jq -r .upload.partSizeBytes "$WORK/created.json")
  while read -r n url; do
    dd if="$file" of="$WORK/part" bs="$part_size" skip=$((n - 1)) count=1 status=none
    etag=$(curl -sS -f -H 'Expect:' -T "$WORK/part" -D - -o /dev/null "$url" \
      | tr -d '\r' | awk 'tolower($1) == "etag:" { print $2 }')
    [[ -n "$etag" ]] || fail "video $id part $n: no ETag from the pre-signed PUT"
    parts=$(jq -c --argjson n "$n" --arg e "$etag" '. + [{partNumber: $n, etag: $e}]' <<<"$parts")
  done < <(jq -r '.upload.parts[] | "\(.partNumber) \(.url)"' "$WORK/created.json")
  expect 202 POST "$GATEWAY/videos/$id/complete-upload" "{\"parts\": $parts}"
  echo "$id"
}

# wait_for_video ID JQ_CONDITION: polls GET /videos/{id} until the condition holds; the video is in $WORK/body.
wait_for_video() {
  local id=$1 condition=$2 deadline=$((SECONDS + TIMEOUT))
  while true; do
    expect 200 GET "$GATEWAY/videos/$id"
    jq -e "$condition" "$WORK/body" >/dev/null && return 0
    (( SECONDS < deadline )) || fail "video $id: '$condition' not true after ${TIMEOUT}s: $(jq -c . "$WORK/body")"
    sleep 3
  done
}

# object_count BUCKET PREFIX: the number of objects under the prefix, read inside the compose network.
object_count() {
  "${COMPOSE[@]}" run --rm --no-deps -T --entrypoint aws seaweedfs-init \
    --endpoint-url http://seaweedfs:8333 s3api list-objects-v2 --bucket "$1" --prefix "$2" \
    --query 'length(Contents || `[]`)' --output text
}

wait_for_gateway

log "case 1: a 10 s 720p test video becomes READY, plays and is deleted"
ffmpeg -hide_banner -loglevel error \
  -f lavfi -i testsrc=duration=10:size=1280x720:rate=30 \
  -f lavfi -i sine=frequency=440:duration=10 \
  -c:v libx264 -pix_fmt yuv420p -c:a aac -shortest "$WORK/test.mp4"
id=$(upload "$WORK/test.mp4" video/mp4 "e2e pipeline")
log "uploaded $id"

other=$(curl -sS -o /dev/null -w '%{http_code}' -H 'X-Dev-User: dev-user-2' "$GATEWAY/videos/$id")
[[ "$other" == 404 ]] || fail "another user can see an unfinished video: HTTP $other"

wait_for_video "$id" '.status == "READY" or .status == "FAILED"'
[[ $(jq -r .status "$WORK/body") == READY ]] \
  || fail "video $id failed: $(jq -c '{failureReason, failureDetail}' "$WORK/body")"
renditions=$(jq -c '[.renditions[].name] | sort' "$WORK/body")
[[ "$renditions" == '["360p","720p"]' ]] || fail "renditions: expected [\"360p\",\"720p\"], got $renditions"
log "READY with $renditions"

expect 200 GET "$GATEWAY/videos/$id/playback"
master=$(jq -r .url "$WORK/body")
[[ "$master" == "/media/$id/hls/master.m3u8" ]] || fail "playback URL: $master"
expect 200 GET "$GATEWAY$master"
grep -q '^#EXT-X-STREAM-INF' "$WORK/body" || fail "master playlist has no variants"
variants=$(grep -c '^#EXT-X-STREAM-INF' "$WORK/body")
[[ "$variants" == 2 ]] || fail "master playlist: expected 2 variants, got $variants"
variant=$(grep -v '^#' "$WORK/body" | grep -m1 .)
media_playlist="${master%/*}/$variant"
expect 200 GET "$GATEWAY$media_playlist"
media_dir="${media_playlist%/*}"
init=$(grep -o 'URI="[^"]*"' "$WORK/body" | head -1 | cut -d'"' -f2)
segment=$(grep -v '^#' "$WORK/body" | grep -m1 .)
[[ -n "$init" && -n "$segment" ]] || fail "media playlist $media_playlist has no init or media segment"
expect 200 GET "$GATEWAY$media_dir/$init"
expect 200 GET "$GATEWAY$media_dir/$segment"
[[ -s "$WORK/body" ]] || fail "segment $media_dir/$segment is empty"
range=$(curl -sS -o /dev/null -w '%{http_code}' -H 'Range: bytes=0-99' "$GATEWAY$media_dir/$segment")
[[ "$range" == 206 ]] || fail "range request: expected 206, got $range"
log "master, media playlist, init and segment served through /media"

wait_for_video "$id" '.thumbnailKey != null'
thumbnail=$(jq -r .thumbnailKey "$WORK/body")
type=$(curl -sS -f -o "$WORK/poster.jpg" -w '%{content_type}' "$GATEWAY/media/$thumbnail")
[[ "$type" == image/jpeg && -s "$WORK/poster.jpg" ]] || fail "thumbnail $thumbnail: content type '$type'"
log "thumbnail served"

expect 204 DELETE "$GATEWAY/videos/$id"
expect 404 GET "$GATEWAY/videos/$id/playback"
deadline=$((SECONDS + TIMEOUT))
until [[ $(object_count media "$id/") == 0 && $(object_count uploads "$id/") == 0 ]]; do
  (( SECONDS < deadline )) || fail "video $id: storage prefixes still not empty after ${TIMEOUT}s"
  sleep 3
done
expect 404 GET "$GATEWAY$master"
log "deleted: playback 404 and both storage prefixes empty"

log "case 2: a file that isn't a video fails with INVALID_INPUT"
head -c 200000 /dev/urandom >"$WORK/not-a-video.mp4"
bad=$(upload "$WORK/not-a-video.mp4" video/mp4 "e2e invalid input")
wait_for_video "$bad" '.status == "FAILED" or .status == "READY"'
[[ $(jq -r '.status + " " + (.failureReason // "")' "$WORK/body") == "FAILED INVALID_INPUT" ]] \
  || fail "video $bad: expected FAILED INVALID_INPUT, got $(jq -c '{status, failureReason, failureDetail}' "$WORK/body")"
expect 204 DELETE "$GATEWAY/videos/$bad"
log "FAILED with INVALID_INPUT"

log "PASS"
```

Run: `chmod +x tests/e2e/pipeline.sh && bash -n tests/e2e/pipeline.sh && echo ok`
Expected: `ok`.

- [ ] **Step 2: Run it against the stack**

Run: `deploy/compose/up.sh --apps && tests/e2e/pipeline.sh`
Expected: the log lines for both cases, ending with `==> PASS`, and exit code 0.

If it fails, read the service logs (`docker compose -f deploy/compose/compose.yaml --profile apps logs video transcoder thumbnailer gateway`) and fix the cause in the service or the wiring. Don't loosen the script's checks. Use superpowers:systematic-debugging.

- [ ] **Step 3: Add the CI workflow**

`.github/workflows/pipeline-e2e.yml`:

```yaml
name: pipeline-e2e
# The compose stack with every service, driven through the gateway (spec 2026-10-23 §7, ADR-0071).
on:
  push:
    branches: [main]
    paths:
      - "gateway/**"
      - "video/**"
      - "media-processing/**"
      - "contracts/**"
      - "libs/**"
      - "deploy/compose/**"
      - "tests/e2e/**"
      - ".github/workflows/pipeline-e2e.yml"
  schedule:
    - cron: "0 3 * * *" # nightly
  workflow_dispatch:

permissions:
  contents: read

jobs:
  e2e:
    runs-on: ubuntu-latest
    timeout-minutes: 45
    steps:
      - uses: actions/checkout@v5
      - name: Install ffmpeg
        run: sudo apt-get update && sudo apt-get install -y --no-install-recommends ffmpeg
      - name: Start the stack with the services
        run: deploy/compose/up.sh --apps
      - name: Pipeline end-to-end
        run: tests/e2e/pipeline.sh
      - name: Logs on failure
        if: failure()
        run: docker compose -f deploy/compose/compose.yaml --profile apps logs --no-color
      - name: Tear down
        if: always()
        run: docker compose -f deploy/compose/compose.yaml --profile apps down -v
```

- [ ] **Step 4: Tear down and commit**

Run: `docker compose -f deploy/compose/compose.yaml --profile apps down -v`

```bash
git add tests/e2e/pipeline.sh .github/workflows/pipeline-e2e.yml
git commit -m "test(e2e): pipeline end-to-end script through the gateway, and its CI workflow"
```

---

## Spec coverage

| Spec item | Task |
|---|---|
| §6.1 Boot 4.0.9, Spring Cloud 2025.1.4, gateway-server-webflux; breaker per route | 1 |
| §6.2 `/videos/**`, `/me/videos/**` → Video | 1 |
| §6.2 `/media/{videoId}/**`: GET/HEAD, 405, Range, Content-Type, 404, traversal | 3 |
| §6.2 `/dev/player` (dev only) | 4 |
| §6.3 strip `X-User-*`; dev stub, defaults, `X-Dev-User`; guard test for the stub and the player | 2, 4 |
| §7 compose adds the four services, gateway on 8081 | 6 |
| §7 end-to-end script, both cases | 7 |
| §7 CI: gateway workflow (video and media-processing exist); `pipeline-e2e` on main, nightly and manual | 5, 7 |
| §8 OTLP export and trace context | 1 (config), 5 (test), 6 (compose endpoints) |
| ADR-0108–0111 | 6, 4, 1, 3 |
