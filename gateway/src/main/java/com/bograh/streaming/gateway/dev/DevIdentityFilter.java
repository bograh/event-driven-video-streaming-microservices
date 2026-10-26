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
