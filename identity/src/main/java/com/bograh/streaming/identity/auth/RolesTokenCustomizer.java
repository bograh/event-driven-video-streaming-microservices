package com.bograh.streaming.identity.auth;

import com.bograh.streaming.identity.config.IdentityProperties;
import com.bograh.streaming.identity.user.UserRecord;
import com.bograh.streaming.identity.user.UserRepository;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Optional;
import java.util.UUID;
import org.springframework.security.oauth2.core.OAuth2AuthenticationException;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2ErrorCodes;
import org.springframework.security.oauth2.core.oidc.endpoint.OidcParameterNames;
import org.springframework.security.oauth2.jwt.JwtClaimNames;
import org.springframework.security.oauth2.server.authorization.OAuth2TokenType;
import org.springframework.security.oauth2.server.authorization.token.JwtEncodingContext;
import org.springframework.security.oauth2.server.authorization.token.OAuth2TokenCustomizer;
import org.springframework.stereotype.Component;

/**
 * Adds the {@code roles} claim to access and ID tokens (ADR-0115). Roles are reloaded from the users
 * table for every token, so a refresh picks up role changes (ADR-0116). A user that no longer exists
 * gets {@code invalid_grant}. ID tokens live as long as access tokens; the library fixes them at 30 min.
 */
@Component
class RolesTokenCustomizer implements OAuth2TokenCustomizer<JwtEncodingContext> {

  static final String ROLES_CLAIM = "roles";

  private final UserRepository users;
  private final Duration idTokenTtl;

  RolesTokenCustomizer(UserRepository users, IdentityProperties properties) {
    this.users = users;
    this.idTokenTtl = properties.tokens().accessTokenTtl();
  }

  @Override
  public void customize(JwtEncodingContext context) {
    boolean accessToken = OAuth2TokenType.ACCESS_TOKEN.equals(context.getTokenType());
    boolean idToken = OidcParameterNames.ID_TOKEN.equals(context.getTokenType().getValue());
    if (!accessToken && !idToken) return;

    UserRecord user = find(context.getPrincipal().getName()).orElseThrow(() -> new OAuth2AuthenticationException(
        new OAuth2Error(OAuth2ErrorCodes.INVALID_GRANT, "The user no longer exists", null)));
    // A mutable ArrayList: the claims are stored with the authorization, and the JDBC authorization
    // service's Jackson allowlist rejects List.of()/List.copyOf() types when reading them back.
    context.getClaims().claim(ROLES_CLAIM, new ArrayList<>(user.roles()));
    if (idToken) {
      context.getClaims().claims(claims -> {
        if (claims.get(JwtClaimNames.IAT) instanceof Instant issuedAt) {
          claims.put(JwtClaimNames.EXP, issuedAt.plus(idTokenTtl));
        }
      });
    }
  }

  private Optional<UserRecord> find(String principalName) {
    try {
      return users.find(UUID.fromString(principalName));
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }
}
