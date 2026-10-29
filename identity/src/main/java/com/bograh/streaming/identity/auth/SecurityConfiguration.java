package com.bograh.streaming.identity.auth;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.http.MediaType;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.server.authorization.authentication.OAuth2DeviceVerificationAuthenticationProvider;
import org.springframework.security.oauth2.server.authorization.client.RegisteredClientRepository;
import org.springframework.security.oauth2.server.authorization.settings.AuthorizationServerSettings;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.LoginUrlAuthenticationEntryPoint;
import org.springframework.security.web.authentication.SimpleUrlAuthenticationFailureHandler;
import org.springframework.security.web.authentication.SimpleUrlAuthenticationSuccessHandler;
import org.springframework.security.web.util.matcher.MediaTypeRequestMatcher;

/** Identity's three filter chains (spec §4.7). Paths are relative to the /auth context path. */
@Configuration(proxyBeanMethods = false)
class SecurityConfiguration {

  /** The device-code entry page: the verification URI handed to device-flow clients (ADR-0114). */
  static final String ACTIVATE_PAGE = "/activate";
  static final String ACTIVATED_PAGE = "/activated";
  static final String LOGIN_PAGE = "/login";

  /** 1. The OAuth2 and OIDC endpoints. A browser that isn't logged in is sent to the login page. */
  @Bean
  @Order(1)
  SecurityFilterChain authorizationServerChain(HttpSecurity http, RegisteredClientRepository clients,
      AuthorizationServerSettings settings) throws Exception {
    http.oauth2AuthorizationServer(server -> {
          http.securityMatcher(server.getEndpointsMatcher());
          server
              .oidc(Customizer.withDefaults())
              .clientAuthentication(client -> client
                  .authenticationConverter(
                      new DeviceClientAuthenticationConverter(settings.getDeviceAuthorizationEndpoint()))
                  .authenticationProvider(new DeviceClientAuthenticationProvider(clients)))
              // Absolute, from the fixed issuer (ADR-0119), so it never depends on the request's host.
              .deviceAuthorizationEndpoint(device -> device.verificationUri(settings.getIssuer() + ACTIVATE_PAGE))
              .deviceVerificationEndpoint(verification -> verification
                  // The library always asks for consent on the device flow; honour the client's setting
                  // instead, as the authorization code flow does (ADR-0114: first-party, no consent).
                  .authenticationProviders(providers -> providers.forEach(provider -> {
                    if (provider instanceof OAuth2DeviceVerificationAuthenticationProvider device) {
                      device.setAuthorizationConsentRequired(context ->
                          context.getRegisteredClient().getClientSettings().isRequireAuthorizationConsent());
                    }
                  }))
                  .deviceVerificationResponseHandler(new SimpleUrlAuthenticationSuccessHandler(ACTIVATED_PAGE))
                  .errorResponseHandler(new SimpleUrlAuthenticationFailureHandler(ACTIVATE_PAGE + "?error")));
        })
        .authorizeHttpRequests(authorize -> authorize.anyRequest().authenticated())
        .exceptionHandling(exceptions -> exceptions.defaultAuthenticationEntryPointFor(
            new LoginUrlAuthenticationEntryPoint(LOGIN_PAGE), new MediaTypeRequestMatcher(MediaType.TEXT_HTML)))
        // The OIDC user info endpoint takes the access token.
        .oauth2ResourceServer(resourceServer -> resourceServer.jwt(Customizer.withDefaults()));
    return http.build();
  }

  /**
   * 2. The account API (ADR-0122). The caller comes from the gateway's {@code X-User-Id}, which only the
   * gateway can set (ADR-0017), so this chain permits every request and the controller checks the header.
   */
  @Bean
  @Order(2)
  SecurityFilterChain accountApiChain(HttpSecurity http) throws Exception {
    http.securityMatcher("/account", "/account/**")
        .authorizeHttpRequests(authorize -> authorize.anyRequest().permitAll())
        .csrf(csrf -> csrf.disable())
        .requestCache(cache -> cache.disable())
        .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS));
    return http.build();
  }

  /** 3. The pages (ADR-0120): form login with Identity's own session, registration and the device pages. */
  @Bean
  @Order(3)
  SecurityFilterChain pagesChain(HttpSecurity http) throws Exception {
    http.authorizeHttpRequests(authorize -> authorize
            .requestMatchers(LOGIN_PAGE, "/register", ACTIVATE_PAGE, "/css/**", "/error").permitAll()
            .requestMatchers("/actuator/health", "/actuator/health/**", "/actuator/info").permitAll()
            .anyRequest().authenticated())
        .formLogin(form -> form.loginPage(LOGIN_PAGE).permitAll());
    return http.build();
  }
}
