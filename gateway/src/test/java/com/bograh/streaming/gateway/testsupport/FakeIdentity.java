package com.bograh.streaming.gateway.testsupport;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;
import reactor.netty.http.server.HttpServerRequest;
import reactor.netty.http.server.HttpServerResponse;

/**
 * Stands in for Identity behind {@code /auth}: the JWKS, the token endpoint (authorization code and
 * refresh grants for the gateway client) and, for any other path, a plain page that records the request.
 */
public final class FakeIdentity {

  /** Header names are lower-cased, with the first value of each. */
  public record Request(String method, String uri, Map<String, String> headers, String body) {}

  private final List<Request> requests = new CopyOnWriteArrayList<>();
  private final AtomicInteger refreshes = new AtomicInteger();
  private volatile String userId = "user-1";
  private volatile List<String> roles = List.of("user");
  private volatile Duration accessTtl = Duration.ofMinutes(5);
  private volatile @Nullable String nonce;
  private volatile boolean rejectRefresh;
  private final DisposableServer server;

  private FakeIdentity() {
    server = HttpServer.create().host("127.0.0.1").port(0)
        .handle((req, res) -> req.receive().aggregate().asString(StandardCharsets.UTF_8).defaultIfEmpty("")
            .flatMap(body -> {
              requests.add(new Request(req.method().name(), req.uri(), headers(req), body));
              return answer(req, res, body);
            }))
        .bindNow();
  }

  public static FakeIdentity start() {
    return new FakeIdentity();
  }

  public String uri() {
    return "http://127.0.0.1:" + server.port();
  }

  /** The user the next tokens are for. */
  public FakeIdentity user(String userId, String... roles) {
    this.userId = userId;
    this.roles = List.of(roles);
    return this;
  }

  /** The nonce of the pending authorization request, echoed in the ID token. */
  public FakeIdentity nonce(String nonce) {
    this.nonce = nonce;
    return this;
  }

  public FakeIdentity accessTtl(Duration ttl) {
    this.accessTtl = ttl;
    return this;
  }

  public FakeIdentity rejectRefresh(boolean reject) {
    this.rejectRefresh = reject;
    return this;
  }

  public int refreshes() {
    return refreshes.get();
  }

  public void reset() {
    requests.clear();
    refreshes.set(0);
    userId = "user-1";
    roles = List.of("user");
    accessTtl = Duration.ofMinutes(5);
    nonce = null;
    rejectRefresh = false;
  }

  public List<Request> requests() {
    return List.copyOf(requests);
  }

  public Request lastRequest() {
    if (requests.isEmpty()) throw new AssertionError("the fake identity received no request");
    return requests.getLast();
  }

  private Mono<Void> answer(HttpServerRequest req, HttpServerResponse res, String body) {
    String path = req.uri().split("\\?")[0];
    if (path.equals("/auth/oauth2/jwks")) return json(res, 200, TestTokens.jwks());
    if (path.equals("/auth/oauth2/token")) return token(res, form(body));
    return res.status(200).header("Content-Type", "text/html").sendString(Mono.just("<p>identity</p>")).then();
  }

  private Mono<Void> token(HttpServerResponse res, Map<String, String> form) {
    String grant = form.getOrDefault("grant_type", "");
    if (grant.equals("refresh_token")) {
      refreshes.incrementAndGet();
      if (rejectRefresh) return json(res, 400, "{\"error\":\"invalid_grant\"}");
    } else if (!grant.equals("authorization_code")) {
      return json(res, 400, "{\"error\":\"unsupported_grant_type\"}");
    }
    String access = TestTokens.access(userId, roles, "gateway", accessTtl);
    String id = TestTokens.idToken(userId, "gateway", nonce);
    String body = """
        {"access_token":"%s","token_type":"Bearer","expires_in":%d,"refresh_token":"refresh-%d",\
        "id_token":"%s","scope":"openid profile"}""".formatted(access, Math.max(accessTtl.toSeconds(), 1),
        System.nanoTime(), id);
    return json(res, 200, body);
  }

  private static Mono<Void> json(HttpServerResponse res, int status, String body) {
    return res.status(status).header("Content-Type", "application/json").sendString(Mono.just(body)).then();
  }

  private static Map<String, String> form(String body) {
    return Arrays.stream(body.split("&"))
        .filter(pair -> !pair.isEmpty())
        .map(pair -> pair.split("=", 2))
        .collect(Collectors.toMap(
            kv -> URLDecoder.decode(kv[0], StandardCharsets.UTF_8),
            kv -> kv.length > 1 ? URLDecoder.decode(kv[1], StandardCharsets.UTF_8) : "",
            (a, b) -> a));
  }

  private static Map<String, String> headers(HttpServerRequest req) {
    Map<String, String> headers = new LinkedHashMap<>();
    req.requestHeaders().forEach(e -> headers.putIfAbsent(e.getKey().toLowerCase(Locale.ROOT), e.getValue()));
    return headers;
  }
}
