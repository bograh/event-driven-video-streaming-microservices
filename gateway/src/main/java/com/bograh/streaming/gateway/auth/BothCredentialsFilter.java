package com.bograh.streaming.gateway.auth;

import com.bograh.streaming.gateway.web.Problems;
import java.util.Locale;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

/**
 * A request with both the session cookie and a bearer token is ambiguous, so it is refused before any
 * authentication, on every path (ADR-0117).
 */
@Component
public class BothCredentialsFilter implements WebFilter, Ordered {

  public static final String SESSION_COOKIE = "SESSION";

  @Override
  public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
    String authorization = exchange.getRequest().getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
    boolean bearer = authorization != null && authorization.toLowerCase(Locale.ROOT).startsWith("bearer ");
    if (bearer && exchange.getRequest().getCookies().containsKey(SESSION_COOKIE)) {
      return Problems.write(exchange, HttpStatus.BAD_REQUEST,
          "Send either the session cookie or a bearer token, not both");
    }
    return chain.filter(exchange);
  }

  /** Before Spring Security's filter chain. */
  @Override
  public int getOrder() {
    return Ordered.HIGHEST_PRECEDENCE;
  }
}
