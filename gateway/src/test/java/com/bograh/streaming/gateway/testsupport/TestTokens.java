package com.bograh.streaming.gateway.testsupport;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.KeyUse;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/** Identity-like RS256 tokens, signed with a key generated for this test JVM (ADR-0115, ADR-0121). */
public final class TestTokens {

  public static final String ISSUER = "http://localhost:8081/auth";
  private static final RSAKey KEY;
  private static final RSAKey OTHER_KEY;

  static {
    try {
      KEY = new RSAKeyGenerator(2048).keyID("test-1").keyUse(KeyUse.SIGNATURE).generate();
      OTHER_KEY = new RSAKeyGenerator(2048).keyID("test-1").keyUse(KeyUse.SIGNATURE).generate();
    } catch (JOSEException e) {
      throw new IllegalStateException(e);
    }
  }

  private TestTokens() {}

  /** The public JWKS Identity would serve. */
  public static String jwks() {
    return new JWKSet(KEY.toPublicJWK()).toString();
  }

  /** A valid {@code cli} access token, as the device flow issues (ADR-0114). */
  public static String bearer(String userId, String... roles) {
    return access(userId, List.of(roles), "cli", Duration.ofMinutes(5));
  }

  public static String access(String userId, List<String> roles, String audience, Duration ttl) {
    return sign(KEY, claims(ISSUER, audience, userId, ttl).claim("roles", roles).build());
  }

  public static String withIssuer(String issuer, String userId) {
    return sign(KEY, claims(issuer, "cli", userId, Duration.ofMinutes(5)).claim("roles", List.of("user")).build());
  }

  public static String expired(String userId) {
    return access(userId, List.of("user"), "cli", Duration.ofMinutes(-10));
  }

  /** Signed with a key that isn't in the JWKS (same key ID). */
  public static String forged(String userId) {
    return sign(OTHER_KEY, claims(ISSUER, "cli", userId, Duration.ofMinutes(5)).claim("roles", List.of("admin")).build());
  }

  public static String idToken(String userId, String audience, @Nullable String nonce) {
    JWTClaimsSet.Builder claims = claims(ISSUER, audience, userId, Duration.ofMinutes(5))
        .claim("roles", List.of("user"));
    if (nonce != null) claims.claim("nonce", nonce);
    return sign(KEY, claims.build());
  }

  private static JWTClaimsSet.Builder claims(String issuer, String audience, String subject, Duration ttl) {
    Instant now = Instant.now();
    Instant issuedAt = ttl.isNegative() ? now.plus(ttl).minus(Duration.ofMinutes(5)) : now;
    return new JWTClaimsSet.Builder()
        .issuer(issuer)
        .subject(subject)
        .audience(audience)
        .jwtID(UUID.randomUUID().toString())
        .issueTime(Date.from(issuedAt))
        .notBeforeTime(Date.from(issuedAt))
        .expirationTime(Date.from(now.plus(ttl)));
  }

  private static String sign(RSAKey key, JWTClaimsSet claims) {
    try {
      SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(key.getKeyID()).build(), claims);
      jwt.sign(new RSASSASigner(key));
      return jwt.serialize();
    } catch (JOSEException e) {
      throw new IllegalStateException(e);
    }
  }
}
