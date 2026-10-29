package com.bograh.streaming.identity.auth;

import com.bograh.streaming.identity.config.IdentityProperties;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.source.ImmutableJWKSet;
import com.nimbusds.jose.jwk.source.JWKSource;
import com.nimbusds.jose.proc.SecurityContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.security.config.annotation.web.configuration.OAuth2AuthorizationServerConfiguration;
import org.springframework.security.crypto.factory.PasswordEncoderFactories;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.oauth2.core.AuthorizationGrantType;
import org.springframework.security.oauth2.core.ClientAuthenticationMethod;
import org.springframework.security.oauth2.core.oidc.OidcScopes;
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.server.authorization.JdbcOAuth2AuthorizationConsentService;
import org.springframework.security.oauth2.server.authorization.JdbcOAuth2AuthorizationService;
import org.springframework.security.oauth2.server.authorization.OAuth2AuthorizationConsentService;
import org.springframework.security.oauth2.server.authorization.OAuth2AuthorizationService;
import org.springframework.security.oauth2.server.authorization.client.InMemoryRegisteredClientRepository;
import org.springframework.security.oauth2.server.authorization.client.RegisteredClient;
import org.springframework.security.oauth2.server.authorization.client.RegisteredClientRepository;
import org.springframework.security.oauth2.server.authorization.settings.AuthorizationServerSettings;
import org.springframework.security.oauth2.server.authorization.settings.ClientSettings;
import org.springframework.security.oauth2.server.authorization.settings.TokenSettings;

/** The authorization server's beans (spec §4.4). The filter chains are in {@link SecurityConfiguration}. */
@Configuration(proxyBeanMethods = false)
class AuthorizationServerConfiguration {

  static final String GATEWAY_CLIENT_ID = "gateway";
  static final String CLI_CLIENT_ID = "cli";

  @Bean
  PasswordEncoder passwordEncoder() {
    // bcrypt by default; also verifies the gateway client's secret (ADR-0124).
    return PasswordEncoderFactories.createDelegatingPasswordEncoder();
  }

  /** The issuer is fixed, so tokens carry the public URL whatever host the request used (ADR-0119). */
  @Bean
  AuthorizationServerSettings authorizationServerSettings(IdentityProperties properties) {
    return AuthorizationServerSettings.builder().issuer(properties.issuer().toString()).build();
  }

  /** Two first-party clients, neither with a consent screen (ADR-0114). */
  @Bean
  RegisteredClientRepository registeredClientRepository(IdentityProperties properties,
      PasswordEncoder passwordEncoder) {
    IdentityProperties.Tokens ttl = properties.tokens();
    TokenSettings tokens = TokenSettings.builder()
        .accessTokenTimeToLive(ttl.accessTokenTtl())
        .refreshTokenTimeToLive(ttl.refreshTokenTtl())
        .reuseRefreshTokens(false)
        .deviceCodeTimeToLive(ttl.deviceCodeTtl())
        .idTokenSignatureAlgorithm(SignatureAlgorithm.RS256)
        .build();

    IdentityProperties.Gateway gateway = properties.gateway();
    RegisteredClient gatewayClient = RegisteredClient.withId(GATEWAY_CLIENT_ID)
        .clientId(GATEWAY_CLIENT_ID)
        .clientSecret(passwordEncoder.encode(gateway.clientSecret()))
        .clientAuthenticationMethod(ClientAuthenticationMethod.CLIENT_SECRET_BASIC)
        .authorizationGrantType(AuthorizationGrantType.AUTHORIZATION_CODE)
        .authorizationGrantType(AuthorizationGrantType.REFRESH_TOKEN)
        .redirectUri(gateway.redirectUri())
        .postLogoutRedirectUri(gateway.postLogoutRedirectUri())
        .scope(OidcScopes.OPENID)
        .scope(OidcScopes.PROFILE)
        .clientSettings(ClientSettings.builder().requireProofKey(true).requireAuthorizationConsent(false).build())
        .tokenSettings(tokens)
        .build();

    // Public, so no refresh tokens: the user repeats the device flow when the token expires (ADR-0114).
    RegisteredClient cliClient = RegisteredClient.withId(CLI_CLIENT_ID)
        .clientId(CLI_CLIENT_ID)
        .clientAuthenticationMethod(ClientAuthenticationMethod.NONE)
        .authorizationGrantType(AuthorizationGrantType.DEVICE_CODE)
        // Not openid: Spring Authorization Server rejects it on the device grant (no ID token there).
        .scope(OidcScopes.PROFILE)
        .clientSettings(ClientSettings.builder().requireAuthorizationConsent(false).build())
        .tokenSettings(tokens)
        .build();

    return new InMemoryRegisteredClientRepository(gatewayClient, cliClient);
  }

  /** Server-side state for the device flow, refresh rotation and account deletion (spec §4.2). */
  @Bean
  OAuth2AuthorizationService authorizationService(JdbcOperations jdbc, RegisteredClientRepository clients) {
    return new JdbcOAuth2AuthorizationService(jdbc, clients);
  }

  @Bean
  OAuth2AuthorizationConsentService authorizationConsentService(JdbcOperations jdbc,
      RegisteredClientRepository clients) {
    return new JdbcOAuth2AuthorizationConsentService(jdbc, clients);
  }

  @Bean
  JWKSource<SecurityContext> jwkSource(IdentityProperties properties) {
    IdentityProperties.SigningKey key = properties.signingKey();
    return new ImmutableJWKSet<>(new JWKSet(SigningKeys.load(key.location(), key.id())));
  }

  /** For the OIDC user info endpoint. */
  @Bean
  JwtDecoder jwtDecoder(JWKSource<SecurityContext> jwkSource) {
    return OAuth2AuthorizationServerConfiguration.jwtDecoder(jwkSource);
  }
}
