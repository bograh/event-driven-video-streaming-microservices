package com.bograh.streaming.gateway.auth;

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.web.server.SecurityWebFiltersOrder;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.oauth2.client.ReactiveOAuth2AuthorizedClientManager;
import org.springframework.security.oauth2.client.ReactiveOAuth2AuthorizedClientProvider;
import org.springframework.security.oauth2.client.ReactiveOAuth2AuthorizedClientProviderBuilder;
import org.springframework.security.oauth2.client.oidc.web.server.logout.OidcClientInitiatedServerLogoutSuccessHandler;
import org.springframework.security.oauth2.client.registration.ClientRegistration;
import org.springframework.security.oauth2.client.registration.InMemoryReactiveClientRegistrationRepository;
import org.springframework.security.oauth2.client.registration.ReactiveClientRegistrationRepository;
import org.springframework.security.oauth2.client.web.DefaultReactiveOAuth2AuthorizedClientManager;
import org.springframework.security.oauth2.client.web.OAuth2AuthorizationRequestCustomizers;
import org.springframework.security.oauth2.client.web.server.DefaultServerOAuth2AuthorizationRequestResolver;
import org.springframework.security.oauth2.client.web.server.ServerOAuth2AuthorizedClientRepository;
import org.springframework.security.oauth2.client.web.server.WebSessionServerOAuth2AuthorizedClientRepository;
import org.springframework.security.oauth2.core.AuthorizationGrantType;
import org.springframework.security.oauth2.core.ClientAuthenticationMethod;
import org.springframework.security.oauth2.core.oidc.OidcScopes;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.ReactiveJwtAuthenticationConverterAdapter;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.csrf.CookieServerCsrfTokenRepository;
import org.springframework.security.web.server.csrf.ServerCsrfTokenRequestAttributeHandler;
import org.springframework.security.web.server.util.matcher.ServerWebExchangeMatcher;
import org.springframework.security.web.server.util.matcher.ServerWebExchangeMatcher.MatchResult;
import reactor.core.publisher.Mono;

/**
 * Both auth paths at the edge (ADR-0028, spec 2026-10-29-phase-2 §5): the BFF session (OAuth2 login with
 * Identity, tokens kept in the Redis-backed WebSession) and bearer JWTs. Both end in a
 * {@code JwtAuthenticationToken} that authorizes the request and is forwarded as identity headers.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(AuthProperties.class)
public class SecurityConfiguration {

  public static final String REGISTRATION_ID = "identity";
  private static final Set<HttpMethod> SAFE_METHODS =
      Set.of(HttpMethod.GET, HttpMethod.HEAD, HttpMethod.OPTIONS, HttpMethod.TRACE);

  @Bean
  SecurityWebFilterChain securityWebFilterChain(ServerHttpSecurity http, AuthProperties props,
      ReactiveClientRegistrationRepository registrations, ServerOAuth2AuthorizedClientRepository authorizedClients,
      ReactiveOAuth2AuthorizedClientManager clientManager) {
    // Bearer tokens come from public clients (ADR-0114); the session's tokens were issued to the gateway.
    ReactiveJwtDecoder bearerDecoder = Tokens.decoder(props, props.bearerAudiences());
    ReactiveJwtDecoder sessionDecoder = Tokens.decoder(props, List.of(props.clientId()));

    var authorizationRequests = new DefaultServerOAuth2AuthorizationRequestResolver(registrations);
    // The gateway is a confidential client, which Spring doesn't give PKCE by default (ADR-0028).
    authorizationRequests.setAuthorizationRequestCustomizer(OAuth2AuthorizationRequestCustomizers.withPkce());

    var logoutSuccess = new OidcClientInitiatedServerLogoutSuccessHandler(registrations);
    logoutSuccess.setPostLogoutRedirectUri("{baseUrl}/");

    http
        .authorizeExchange(exchanges -> exchanges
            .pathMatchers("/actuator/health", "/actuator/health/**", "/actuator/info").permitAll()
            // Identity's own API needs a caller (ADR-0122); its pages and OAuth2 endpoints are public.
            .pathMatchers("/auth/account", "/auth/account/**").authenticated()
            .pathMatchers("/auth/**").permitAll()
            // Watching and the catalogue are public (ADR-0048, ADR-0075).
            .pathMatchers(HttpMethod.GET, "/videos", "/videos/**", "/media/**").permitAll()
            .pathMatchers(HttpMethod.HEAD, "/videos", "/videos/**", "/media/**").permitAll()
            .pathMatchers("/media/**").permitAll() // the handler answers 405 to other methods
            .pathMatchers("/admin/**").hasRole("admin") // ADR-0058
            .pathMatchers("/login", "/login/**", "/oauth2/authorization/**", "/fallback/**", "/dev/player")
            .permitAll()
            .anyExchange().authenticated())
        .oauth2Login(login -> login
            // A custom page turns off Spring's generated one; GET /login is LoginRoutes (ADR-0123).
            .loginPage("/login")
            .authorizationRequestResolver(authorizationRequests)
            .authorizedClientRepository(authorizedClients)
            .authenticationSuccessHandler(LoginRoutes.successHandler())
            .authenticationFailureHandler(ProblemHandlers.loginFailed()))
        .oauth2ResourceServer(resourceServer -> resourceServer
            .jwt(jwt -> jwt
                .jwtDecoder(bearerDecoder)
                .jwtAuthenticationConverter(new ReactiveJwtAuthenticationConverterAdapter(Tokens.authenticationConverter())))
            .authenticationEntryPoint(ProblemHandlers.unauthenticated())
            .accessDeniedHandler(ProblemHandlers.forbidden()))
        .exceptionHandling(exceptions -> exceptions
            .authenticationEntryPoint(ProblemHandlers.unauthenticated())
            .accessDeniedHandler(ProblemHandlers.forbidden()))
        .csrf(csrf -> csrf
            .csrfTokenRepository(CookieServerCsrfTokenRepository.withHttpOnlyFalse())
            // The SPA echoes the raw cookie value, so no XOR masking.
            .csrfTokenRequestHandler(new ServerCsrfTokenRequestAttributeHandler())
            .requireCsrfProtectionMatcher(SecurityConfiguration::requiresCsrf))
        .logout(logout -> logout.logoutSuccessHandler(logoutSuccess))
        .addFilterAfter(new CsrfCookieFilter(), SecurityWebFiltersOrder.CSRF)
        .addFilterBefore(new SessionAccessTokenFilter(clientManager, sessionDecoder, REGISTRATION_ID),
            SecurityWebFiltersOrder.AUTHORIZATION);
    return http.build();
  }

  /**
   * CSRF applies to unsafe requests that carry the session cookie (ADR-0118). Bearer requests carry no
   * cookie (ADR-0117). Identity's pages under /auth have Identity's own CSRF protection, except the
   * account API, which the gateway authenticates.
   */
  static Mono<MatchResult> requiresCsrf(org.springframework.web.server.ServerWebExchange exchange) {
    var request = exchange.getRequest();
    String path = request.getPath().pathWithinApplication().value();
    boolean identityPage = path.startsWith("/auth/") && !path.equals("/auth/account") && !path.startsWith("/auth/account/");
    boolean required = !SAFE_METHODS.contains(request.getMethod())
        && request.getCookies().containsKey(BothCredentialsFilter.SESSION_COOKIE)
        && !identityPage;
    return required ? MatchResult.match() : MatchResult.notMatch();
  }

  /** Front-channel URLs use the public issuer, back-channel ones Identity's internal address (ADR-0021). */
  @Bean
  ReactiveClientRegistrationRepository clientRegistrations(AuthProperties props) {
    ClientRegistration identity = ClientRegistration.withRegistrationId(REGISTRATION_ID)
        .clientId(props.clientId())
        .clientSecret(props.clientSecret())
        .clientAuthenticationMethod(ClientAuthenticationMethod.CLIENT_SECRET_BASIC)
        .authorizationGrantType(AuthorizationGrantType.AUTHORIZATION_CODE)
        .redirectUri("{baseUrl}/login/oauth2/code/{registrationId}")
        .scope(OidcScopes.OPENID, OidcScopes.PROFILE)
        .authorizationUri(props.authorizationUri())
        .tokenUri(props.tokenUri())
        .jwkSetUri(props.jwkSetUri())
        .issuerUri(props.issuer().toString())
        .userNameAttributeName("sub")
        .providerConfigurationMetadata(Map.of("end_session_endpoint", props.endSessionUri()))
        .build();
    return new InMemoryReactiveClientRegistrationRepository(identity);
  }

  /** Authorized clients live in the WebSession, which Spring Session keeps in Redis (ADR-0020). */
  @Bean
  ServerOAuth2AuthorizedClientRepository authorizedClientRepository() {
    return new WebSessionServerOAuth2AuthorizedClientRepository();
  }

  /** Refreshes the session's access token when it has expired (ADR-0116). */
  @Bean
  ReactiveOAuth2AuthorizedClientManager authorizedClientManager(ReactiveClientRegistrationRepository registrations,
      ServerOAuth2AuthorizedClientRepository authorizedClients, AuthProperties props) {
    ReactiveOAuth2AuthorizedClientProvider provider = ReactiveOAuth2AuthorizedClientProviderBuilder.builder()
        .authorizationCode()
        .refreshToken(refresh -> refresh.clockSkew(props.clockSkew()))
        .build();
    var manager = new DefaultReactiveOAuth2AuthorizedClientManager(registrations, authorizedClients);
    manager.setAuthorizedClientProvider(provider);
    return manager;
  }
}
