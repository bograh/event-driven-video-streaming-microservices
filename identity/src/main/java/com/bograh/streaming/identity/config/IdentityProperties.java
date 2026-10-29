package com.bograh.streaming.identity.config;

import java.net.URI;
import java.time.Duration;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.core.io.Resource;

/** Identity settings; the defaults suit a local run against the compose stack and are the ADR values. */
@ConfigurationProperties("streaming.identity")
public record IdentityProperties(
    // The public gateway URL plus /auth (ADR-0119). Tokens carry it whichever host a request came in on.
    @DefaultValue("http://localhost:8081/auth") URI issuer,
    @DefaultValue SigningKey signingKey,
    @DefaultValue Tokens tokens,
    @DefaultValue Gateway gateway,
    @DefaultValue Admin admin) {

  /** ADR-0121: a PKCS#8 PEM RSA private key and its key ID. The checked-in key is dev-only. */
  public record SigningKey(
      @DefaultValue("file:../deploy/compose/identity/dev-signing-key.pem") Resource location,
      @DefaultValue("dev-1") String id) {}

  /** ADR-0116 and ADR-0114. */
  public record Tokens(
      @DefaultValue("5m") Duration accessTokenTtl,
      @DefaultValue("8h") Duration refreshTokenTtl,
      @DefaultValue("10m") Duration deviceCodeTtl) {}

  /** The gateway's confidential client (ADR-0114). The default secret is dev-only. */
  public record Gateway(
      @DefaultValue("dev-gateway-secret") String clientSecret,
      @DefaultValue("http://localhost:8081/login/oauth2/code/identity") String redirectUri,
      @DefaultValue("http://localhost:8081/") String postLogoutRedirectUri) {}

  /** The first admin, seeded at startup when the email is set (ADR-0058, spec §4.3). */
  public record Admin(@Nullable String email, @Nullable String password, @DefaultValue("Admin") String displayName) {}
}
