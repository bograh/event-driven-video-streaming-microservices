package com.bograh.streaming.gateway.auth;

import com.bograh.streaming.gateway.web.Problems;
import org.springframework.http.HttpStatus;
import org.springframework.security.web.server.ServerAuthenticationEntryPoint;
import org.springframework.security.web.server.authentication.ServerAuthenticationFailureHandler;
import org.springframework.security.web.server.authorization.ServerAccessDeniedHandler;

/** API routes never redirect: 401 and 403 are problem details (ADR-0123). */
final class ProblemHandlers {

  private ProblemHandlers() {}

  static ServerAuthenticationEntryPoint unauthenticated() {
    return (exchange, e) -> Problems.write(exchange, HttpStatus.UNAUTHORIZED, "Authentication required");
  }

  static ServerAccessDeniedHandler forbidden() {
    return (exchange, e) -> Problems.write(exchange, HttpStatus.FORBIDDEN, "Not allowed");
  }

  static ServerAuthenticationFailureHandler loginFailed() {
    return (webFilterExchange, e) ->
        Problems.write(webFilterExchange.getExchange(), HttpStatus.UNAUTHORIZED, "Sign-in failed");
  }
}
