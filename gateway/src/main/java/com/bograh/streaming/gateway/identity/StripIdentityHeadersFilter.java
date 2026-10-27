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
