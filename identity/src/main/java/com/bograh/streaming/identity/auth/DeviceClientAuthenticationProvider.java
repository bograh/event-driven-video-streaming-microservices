package com.bograh.streaming.identity.auth;

import org.jspecify.annotations.Nullable;
import org.springframework.security.authentication.AuthenticationProvider;
import org.springframework.security.core.Authentication;
import org.springframework.security.oauth2.core.AuthorizationGrantType;
import org.springframework.security.oauth2.core.ClientAuthenticationMethod;
import org.springframework.security.oauth2.core.OAuth2AuthenticationException;
import org.springframework.security.oauth2.core.OAuth2ErrorCodes;
import org.springframework.security.oauth2.server.authorization.authentication.OAuth2ClientAuthenticationToken;
import org.springframework.security.oauth2.server.authorization.client.RegisteredClient;
import org.springframework.security.oauth2.server.authorization.client.RegisteredClientRepository;

/**
 * Authenticates the tokens from {@link DeviceClientAuthenticationConverter}. Only public clients whose
 * only grant is the device code pass. A PKCE public client is left to Spring's provider, which checks
 * the code verifier.
 */
final class DeviceClientAuthenticationProvider implements AuthenticationProvider {

  private final RegisteredClientRepository clients;

  DeviceClientAuthenticationProvider(RegisteredClientRepository clients) {
    this.clients = clients;
  }

  @Override
  public @Nullable Authentication authenticate(Authentication authentication) {
    var token = (OAuth2ClientAuthenticationToken) authentication;
    if (!ClientAuthenticationMethod.NONE.equals(token.getClientAuthenticationMethod())) return null;

    RegisteredClient client = clients.findByClientId(String.valueOf(token.getPrincipal()));
    if (client == null) return null;
    boolean deviceOnly = client.getAuthorizationGrantTypes().contains(AuthorizationGrantType.DEVICE_CODE)
        && !client.getAuthorizationGrantTypes().contains(AuthorizationGrantType.AUTHORIZATION_CODE);
    if (!deviceOnly) return null;
    if (!client.getClientAuthenticationMethods().contains(ClientAuthenticationMethod.NONE)) {
      throw new OAuth2AuthenticationException(OAuth2ErrorCodes.INVALID_CLIENT);
    }
    return new OAuth2ClientAuthenticationToken(client, ClientAuthenticationMethod.NONE, null);
  }

  @Override
  public boolean supports(Class<?> authentication) {
    return OAuth2ClientAuthenticationToken.class.isAssignableFrom(authentication);
  }
}
