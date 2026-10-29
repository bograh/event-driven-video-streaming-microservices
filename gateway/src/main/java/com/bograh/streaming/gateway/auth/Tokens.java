package com.bograh.streaming.gateway.auth;

import java.util.Collection;
import java.util.List;
import org.springframework.core.convert.converter.Converter;
import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtClaimNames;
import org.springframework.security.oauth2.jwt.JwtClaimValidator;
import org.springframework.security.oauth2.jwt.JwtIssuerValidator;
import org.springframework.security.oauth2.jwt.JwtTimestampValidator;
import org.springframework.security.oauth2.jwt.NimbusReactiveJwtDecoder;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.security.oauth2.server.resource.authentication.JwtGrantedAuthoritiesConverter;

/**
 * Validating Identity's access tokens and turning them into the one identity both auth paths share
 * (ADR-0028, ADR-0115): the principal is {@code sub}, the authorities are {@code ROLE_<role>}.
 */
public final class Tokens {

  public static final String ROLES_CLAIM = "roles";

  private Tokens() {}

  /** Signature via Identity's JWKS, issuer, timestamps, and an audience in {@code audiences}. */
  public static ReactiveJwtDecoder decoder(AuthProperties props, Collection<String> audiences) {
    NimbusReactiveJwtDecoder decoder = NimbusReactiveJwtDecoder.withJwkSetUri(props.jwkSetUri()).build();
    OAuth2TokenValidator<Jwt> validator = new DelegatingOAuth2TokenValidator<>(
        new JwtTimestampValidator(props.clockSkew()),
        new JwtIssuerValidator(props.issuer().toString()),
        new JwtClaimValidator<Collection<String>>(JwtClaimNames.AUD,
            aud -> aud != null && aud.stream().anyMatch(audiences::contains)));
    decoder.setJwtValidator(validator);
    return decoder;
  }

  public static Converter<Jwt, AbstractAuthenticationToken> authenticationConverter() {
    JwtGrantedAuthoritiesConverter authorities = new JwtGrantedAuthoritiesConverter();
    authorities.setAuthoritiesClaimName(ROLES_CLAIM);
    authorities.setAuthorityPrefix("ROLE_");
    JwtAuthenticationConverter converter = new JwtAuthenticationConverter();
    converter.setJwtGrantedAuthoritiesConverter(authorities);
    return converter;
  }

  public static JwtAuthenticationToken authenticate(Jwt jwt) {
    return (JwtAuthenticationToken) authenticationConverter().convert(jwt);
  }

  /** The roles claim; absent means none. */
  public static List<String> roles(Jwt jwt) {
    List<String> roles = jwt.getClaimAsStringList(ROLES_CLAIM);
    return roles == null ? List.of() : roles;
  }
}
