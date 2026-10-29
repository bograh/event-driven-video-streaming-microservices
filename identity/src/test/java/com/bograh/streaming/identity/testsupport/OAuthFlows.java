package com.bograh.streaming.identity.testsupport;

import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.user;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.bograh.streaming.identity.user.AccountUserDetailsService;
import com.bograh.streaming.identity.user.UserRecord;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import org.springframework.http.MediaType;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.FactorGrantedAuthority;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.util.UriComponentsBuilder;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Drives the OAuth2 endpoints with MockMvc, as the gateway and the CLI would (ADR-0114). */
public final class OAuthFlows {

  private final MockMvc mvc;
  private final JsonMapper json;

  public OAuthFlows(MockMvc mvc, JsonMapper json) {
    this.mvc = mvc;
    this.json = json;
  }

  /** Authorization code + PKCE for the gateway client, as a logged-in user; returns the token response. */
  public JsonNode authorizationCode(UserRecord account) throws Exception {
    String verifier = randomString();
    String location = mvc.perform(get(IntegrationTest.AUTH + "/oauth2/authorize").contextPath(IntegrationTest.AUTH)
            .queryParam("response_type", "code")
            .queryParam("client_id", "gateway")
            .queryParam("scope", "openid profile")
            .queryParam("redirect_uri", IntegrationTest.GATEWAY_REDIRECT)
            .queryParam("state", "state-1")
            .queryParam("code_challenge", challenge(verifier))
            .queryParam("code_challenge_method", "S256")
            .with(user(principal(account))))
        .andExpect(status().is3xxRedirection())
        .andReturn().getResponse().getRedirectedUrl();
    String code = UriComponentsBuilder.fromUriString(location).build().getQueryParams().getFirst("code");
    if (code == null) throw new AssertionError("No code in the redirect " + location);

    return tokenResponse(mvc.perform(post(IntegrationTest.AUTH + "/oauth2/token").contextPath(IntegrationTest.AUTH)
            .with(httpBasic("gateway", IntegrationTest.GATEWAY_SECRET))
            .contentType(MediaType.APPLICATION_FORM_URLENCODED)
            .param("grant_type", "authorization_code")
            .param("code", code)
            .param("redirect_uri", IntegrationTest.GATEWAY_REDIRECT)
            .param("code_verifier", verifier))
        .andExpect(status().isOk())
        .andReturn().getResponse().getContentAsString());
  }

  /** A refresh by the gateway client; the caller checks the status. */
  public org.springframework.test.web.servlet.ResultActions refresh(String refreshToken) throws Exception {
    return mvc.perform(post(IntegrationTest.AUTH + "/oauth2/token").contextPath(IntegrationTest.AUTH)
        .with(httpBasic("gateway", IntegrationTest.GATEWAY_SECRET))
        .contentType(MediaType.APPLICATION_FORM_URLENCODED)
        .param("grant_type", "refresh_token")
        .param("refresh_token", refreshToken));
  }

  public JsonNode tokenResponse(String body) {
    return json.readTree(body);
  }

  /**
   * Spring's own User named by the user ID, with the password factor form login adds (spec §4.3). Spring
   * Security 7 takes the ID token's {@code auth_time} from that factor.
   */
  public static User principal(UserRecord account) {
    UserDetails details = AccountUserDetailsService.toUserDetails(account);
    List<GrantedAuthority> authorities = new ArrayList<>(details.getAuthorities());
    authorities.add(FactorGrantedAuthority.withAuthority(FactorGrantedAuthority.PASSWORD_AUTHORITY)
        .issuedAt(Instant.now()).build());
    User principal = (User) User.withUserDetails(details).authorities(authorities).build();
    principal.eraseCredentials();
    return principal;
  }

  private static String randomString() {
    byte[] bytes = new byte[32];
    new SecureRandom().nextBytes(bytes);
    return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
  }

  private static String challenge(String verifier) throws NoSuchAlgorithmException {
    byte[] digest = MessageDigest.getInstance("SHA-256").digest(verifier.getBytes(StandardCharsets.US_ASCII));
    return Base64.getUrlEncoder().withoutPadding().encodeToString(digest);
  }
}
