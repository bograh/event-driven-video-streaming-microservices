package com.bograh.streaming.gateway.identity;

import com.bograh.streaming.gateway.auth.Tokens;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * Forwards the validated identity as {@code X-User-Id} ({@code sub}) and {@code X-User-Roles}
 * (comma-separated {@code roles}) (ADR-0017, ADR-0115). Both auth paths end in a
 * {@link JwtAuthenticationToken}; anonymous requests get no identity. Runs after
 * {@link StripIdentityHeadersFilter}, so services only ever see these values.
 */
@Component
public class ForwardIdentityFilter implements GlobalFilter, Ordered {

  @Override
  public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
    return ReactiveSecurityContextHolder.getContext()
        .mapNotNull(SecurityContext::getAuthentication)
        .filter(JwtAuthenticationToken.class::isInstance)
        .map(authentication -> {
          Jwt jwt = ((JwtAuthenticationToken) authentication).getToken();
          return exchange.mutate().request(exchange.getRequest().mutate()
              .header(IdentityHeaders.USER_ID, jwt.getSubject())
              .header(IdentityHeaders.USER_ROLES, String.join(",", Tokens.roles(jwt)))
              .build()).build();
        })
        .defaultIfEmpty(exchange)
        .flatMap(chain::filter);
  }

  @Override
  public int getOrder() {
    return StripIdentityHeadersFilter.ORDER + 1;
  }
}
