package com.bograh.streaming.gateway.auth;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * How the gateway authenticates (spec 2026-10-29-phase-2 §5). Front-channel URLs use the public
 * {@code issuer}; back-channel calls (token endpoint, JWKS) use Identity's internal address (ADR-0021).
 */
@ConfigurationProperties("streaming.gateway.auth")
public record AuthProperties(
    @DefaultValue("http://localhost:8081/auth") URI issuer,
    @DefaultValue("http://localhost:8080") URI identityUri,
    @DefaultValue("gateway") String clientId,
    String clientSecret,
    // Bearer tokens must be issued to one of these clients (ADR-0114).
    @DefaultValue("cli") List<String> bearerAudiences,
    @DefaultValue("60s") Duration clockSkew) {

  public String authorizationUri() {
    return issuer + "/oauth2/authorize";
  }

  public String endSessionUri() {
    return issuer + "/connect/logout";
  }

  public String tokenUri() {
    return identityUri + "/auth/oauth2/token";
  }

  public String jwkSetUri() {
    return identityUri + "/auth/oauth2/jwks";
  }
}
