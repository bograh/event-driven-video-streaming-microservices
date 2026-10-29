package com.bograh.streaming.gateway.auth;

import java.net.URI;
import org.jspecify.annotations.Nullable;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.web.server.DefaultServerRedirectStrategy;
import org.springframework.security.web.server.ServerRedirectStrategy;
import org.springframework.security.web.server.authentication.ServerAuthenticationSuccessHandler;
import org.springframework.web.reactive.function.server.RequestPredicates;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;

/**
 * Browser login starts at {@code GET /login?returnTo=/path} (ADR-0123). The return path is kept in the
 * session and used after Identity sends the browser back; only same-origin paths are accepted.
 */
@Configuration(proxyBeanMethods = false)
public class LoginRoutes {

  static final String RETURN_TO = "streaming.gateway.returnTo";
  private static final URI AUTHORIZE = URI.create("/oauth2/authorization/" + SecurityConfiguration.REGISTRATION_ID);

  @Bean
  RouterFunction<ServerResponse> loginRoutes() {
    return RouterFunctions.route(RequestPredicates.GET("/login"), request -> request.session()
        .doOnNext(session -> {
          String returnTo = safeReturnTo(request.queryParam("returnTo").orElse(null));
          if (returnTo == null) session.getAttributes().remove(RETURN_TO);
          else session.getAttributes().put(RETURN_TO, returnTo);
        })
        .then(ServerResponse.temporaryRedirect(AUTHORIZE).build()));
  }

  /** After the OAuth2 callback: back to the saved path, or the site root. */
  static ServerAuthenticationSuccessHandler successHandler() {
    ServerRedirectStrategy redirects = new DefaultServerRedirectStrategy();
    return (webFilterExchange, authentication) -> webFilterExchange.getExchange().getSession()
        .map(session -> {
          Object saved = session.getAttributes().remove(RETURN_TO);
          return saved instanceof String path ? path : "/";
        })
        .defaultIfEmpty("/")
        .flatMap(path -> redirects.sendRedirect(webFilterExchange.getExchange(), URI.create(path)));
  }

  /** A path on this origin: starts with one slash, no scheme or authority, no backslashes. */
  static @Nullable String safeReturnTo(@Nullable String value) {
    if (value == null || !value.startsWith("/") || value.startsWith("//") || value.contains("\\")) return null;
    try {
      URI uri = URI.create(value);
      return uri.getScheme() == null && uri.getRawAuthority() == null ? value : null;
    } catch (IllegalArgumentException e) {
      return null;
    }
  }
}
