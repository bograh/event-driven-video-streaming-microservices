package com.bograh.streaming.identity.auth;

import jakarta.servlet.http.HttpServletRequest;
import org.jspecify.annotations.Nullable;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.security.core.Authentication;
import org.springframework.security.oauth2.core.AuthorizationGrantType;
import org.springframework.security.oauth2.core.ClientAuthenticationMethod;
import org.springframework.security.oauth2.core.OAuth2AuthenticationException;
import org.springframework.security.oauth2.core.OAuth2ErrorCodes;
import org.springframework.security.oauth2.core.endpoint.OAuth2ParameterNames;
import org.springframework.security.oauth2.server.authorization.authentication.OAuth2ClientAuthenticationToken;
import org.springframework.security.web.authentication.AuthenticationConverter;
import org.springframework.security.web.servlet.util.matcher.PathPatternRequestMatcher;
import org.springframework.security.web.util.matcher.RequestMatcher;

/**
 * Public device-flow clients (ADR-0114) authenticate with their {@code client_id} alone. Spring
 * Authorization Server's own public-client support covers only PKCE token requests, so this follows its
 * device-flow how-to. It matches only device authorization requests and device-code token requests that
 * carry no {@code Authorization} header, so confidential clients are never authenticated by it.
 */
final class DeviceClientAuthenticationConverter implements AuthenticationConverter {

  private final RequestMatcher deviceAuthorizationRequest;

  DeviceClientAuthenticationConverter(String deviceAuthorizationEndpointUri) {
    this.deviceAuthorizationRequest =
        PathPatternRequestMatcher.withDefaults().matcher(HttpMethod.POST, deviceAuthorizationEndpointUri);
  }

  @Override
  public @Nullable Authentication convert(HttpServletRequest request) {
    if (request.getHeader(HttpHeaders.AUTHORIZATION) != null) return null;
    boolean deviceCodeTokenRequest =
        AuthorizationGrantType.DEVICE_CODE.getValue().equals(request.getParameter(OAuth2ParameterNames.GRANT_TYPE))
            && request.getParameter(OAuth2ParameterNames.DEVICE_CODE) != null;
    if (!deviceCodeTokenRequest && !deviceAuthorizationRequest.matches(request)) return null;

    String[] clientIds = request.getParameterValues(OAuth2ParameterNames.CLIENT_ID);
    if (clientIds == null || clientIds.length != 1 || clientIds[0].isBlank()) {
      throw new OAuth2AuthenticationException(OAuth2ErrorCodes.INVALID_REQUEST);
    }
    return new OAuth2ClientAuthenticationToken(clientIds[0], ClientAuthenticationMethod.NONE, null, null);
  }
}
