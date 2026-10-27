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
