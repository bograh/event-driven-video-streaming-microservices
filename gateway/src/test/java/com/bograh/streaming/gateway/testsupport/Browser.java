package com.bograh.streaming.gateway.testsupport;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Function;
import org.springframework.http.ResponseCookie;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.util.UriComponentsBuilder;

/** A cookie jar over WebTestClient, for the BFF session path (ADR-0028). */
public final class Browser {

  private final WebTestClient client;
  private final URI base;
  private final Map<String, String> cookies = new LinkedHashMap<>();

  /** {@code port} is the gateway's: a relative {@link URI} isn't resolved against WebTestClient's base URL. */
  public Browser(WebTestClient client, int port) {
    this.client = client;
    this.base = URI.create("http://localhost:" + port);
  }

  public EntityExchangeResult<byte[]> get(String uri) {
    return send(c -> c.get().uri(base.resolve(uri)));
  }

  /** An unsafe request; {@code csrf} echoes the XSRF-TOKEN cookie in X-XSRF-TOKEN (ADR-0118). */
  public EntityExchangeResult<byte[]> post(String uri, boolean csrf) {
    return send(c -> {
      var spec = c.post().uri(base.resolve(uri));
      if (csrf && cookies.containsKey("XSRF-TOKEN")) spec.header("X-XSRF-TOKEN", cookies.get("XSRF-TOKEN"));
      return spec;
    });
  }

  public EntityExchangeResult<byte[]> send(Function<WebTestClient, WebTestClient.RequestHeadersSpec<?>> request) {
    EntityExchangeResult<byte[]> result = request.apply(client)
        .cookies(jar -> cookies.forEach(jar::add))
        .exchange()
        .expectBody().returnResult();
    for (var entry : result.getResponseCookies().entrySet()) {
      ResponseCookie cookie = entry.getValue().getLast();
      if (cookie.getMaxAge().isZero()) cookies.remove(entry.getKey());
      else cookies.put(entry.getKey(), cookie.getValue());
    }
    return result;
  }

  public Map<String, String> cookies() {
    return Map.copyOf(cookies);
  }

  public static String location(EntityExchangeResult<?> result) {
    URI location = result.getResponseHeaders().getLocation();
    if (location == null) throw new AssertionError("no Location header, status " + result.getStatus());
    return location.toString();
  }

  /** The decoded value of a query parameter. */
  public static String queryParam(String url, String name) {
    String value = UriComponentsBuilder.fromUriString(url).build().getQueryParams().getFirst(name);
    if (value == null) throw new AssertionError("no " + name + " in " + url);
    return URLDecoder.decode(value, StandardCharsets.UTF_8);
  }
}
