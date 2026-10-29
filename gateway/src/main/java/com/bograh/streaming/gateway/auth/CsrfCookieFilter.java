package com.bograh.streaming.gateway.auth;

import org.springframework.security.web.server.csrf.CsrfToken;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

/**
 * The CSRF token is loaded lazily; subscribing to it makes the repository write the {@code XSRF-TOKEN}
 * cookie, so a browser always has one to echo in {@code X-XSRF-TOKEN} (ADR-0118).
 */
final class CsrfCookieFilter implements WebFilter {

  @Override
  public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
    Mono<CsrfToken> token = exchange.getAttribute(CsrfToken.class.getName());
    return (token == null ? Mono.<CsrfToken>empty() : token).then(chain.filter(exchange));
  }
}
