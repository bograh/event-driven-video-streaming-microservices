package com.bograh.streaming.gateway.auth;

import com.bograh.streaming.gateway.web.Problems;
import java.util.Set;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.security.oauth2.client.OAuth2AuthorizeRequest;
import org.springframework.security.oauth2.client.ReactiveOAuth2AuthorizedClientManager;
import org.springframework.security.oauth2.client.authentication.OAuth2AuthenticationToken;
import org.springframework.security.oauth2.core.OAuth2AuthorizationException;
import org.springframework.security.oauth2.core.OAuth2ErrorCodes;
import org.springframework.security.oauth2.jwt.BadJwtException;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import org.springframework.web.server.WebSession;
import reactor.core.publisher.Mono;

/**
 * The BFF path (ADR-0028). For a session login, it fetches the session's current access token from the
 * authorized-client manager, which refreshes it when it has expired (ADR-0116), and decodes it. The rest
 * of the request then runs as that token, exactly like a bearer request, so roles always come from a
 * current access token (ADR-0115). If Identity rejects the refresh, or the token is invalid, the session
 * ends and the request gets 401; if Identity can't be reached, the request gets 503 and the session stays.
 * Runs before authorization; the session itself still holds the login.
 */
final class SessionAccessTokenFilter implements WebFilter {

  private static final Logger log = LoggerFactory.getLogger(SessionAccessTokenFilter.class);

  /** The outcome for one request: a token to run as, or a failed refresh. */
  private record Resolution(@Nullable JwtAuthenticationToken token, boolean failed, boolean unavailable) {
    static final Resolution NOT_A_SESSION_LOGIN = new Resolution(null, false, false);
    static final Resolution FAILED = new Resolution(null, true, false);
    static final Resolution UNAVAILABLE = new Resolution(null, false, true);
  }

  /** Identity's answers that mean the session can't continue (RFC 6749 §5.2, RFC 6750 §3.1). */
  private static final Set<String> SESSION_ENDING_ERRORS =
      Set.of(OAuth2ErrorCodes.INVALID_GRANT, OAuth2ErrorCodes.INVALID_TOKEN, OAuth2ErrorCodes.INVALID_CLIENT);

  private final ReactiveOAuth2AuthorizedClientManager clients;
  private final ReactiveJwtDecoder decoder;
  private final String registrationId;

  SessionAccessTokenFilter(ReactiveOAuth2AuthorizedClientManager clients, ReactiveJwtDecoder decoder,
      String registrationId) {
    this.clients = clients;
    this.decoder = decoder;
    this.registrationId = registrationId;
  }

  @Override
  public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
    return ReactiveSecurityContextHolder.getContext()
        .mapNotNull(SecurityContext::getAuthentication)
        .filter(OAuth2AuthenticationToken.class::isInstance)
        .flatMap(login -> currentToken(login, exchange))
        .defaultIfEmpty(Resolution.NOT_A_SESSION_LOGIN)
        .flatMap(resolution -> {
          if (resolution.unavailable()) {
            return Problems.writeUnavailable(exchange, "Sign-in is unavailable; retry later");
          }
          if (resolution.failed()) {
            return exchange.getSession().flatMap(WebSession::invalidate)
                .then(Problems.write(exchange, HttpStatus.UNAUTHORIZED, "The session has expired; sign in again"));
          }
          if (resolution.token() == null) return chain.filter(exchange);
          return chain.filter(exchange)
              .contextWrite(ReactiveSecurityContextHolder.withAuthentication(resolution.token()));
        });
  }

  private Mono<Resolution> currentToken(Authentication login, ServerWebExchange exchange) {
    OAuth2AuthorizeRequest request = OAuth2AuthorizeRequest.withClientRegistrationId(registrationId)
        .principal(login)
        .attribute(ServerWebExchange.class.getName(), exchange)
        .build();
    return clients.authorize(request)
        .flatMap(client -> decoder.decode(client.getAccessToken().getTokenValue()))
        .map(jwt -> new Resolution(Tokens.authenticate(jwt), false, false))
        // No authorized client: it was removed after a rejected refresh.
        .defaultIfEmpty(Resolution.FAILED)
        .onErrorResume(e -> {
          if (endsSession(e)) {
            log.debug("The session's access token was rejected", e);
            return Mono.just(Resolution.FAILED);
          }
          log.warn("Could not refresh or validate the session's access token", e);
          return Mono.just(Resolution.UNAVAILABLE);
        });
  }

  private static boolean endsSession(Throwable e) {
    if (e instanceof BadJwtException) return true;
    return e instanceof OAuth2AuthorizationException oauth
        && SESSION_ENDING_ERRORS.contains(oauth.getError().getErrorCode());
  }
}
