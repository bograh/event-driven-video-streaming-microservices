package com.bograh.streaming.identity.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.user;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.bograh.streaming.identity.testsupport.IntegrationTest;
import com.bograh.streaming.identity.testsupport.OAuthFlows;
import com.bograh.streaming.identity.testsupport.Users;
import com.bograh.streaming.identity.user.UserRecord;
import com.bograh.streaming.identity.user.UserService;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class AuthorizationServerTest extends IntegrationTest {

  @Autowired MockMvc mvc;
  @Autowired JsonMapper json;
  @Autowired JwtDecoder jwtDecoder;
  @Autowired UserService users;
  @Autowired JdbcClient jdbc;

  OAuthFlows flows;

  @BeforeEach
  void setUp() {
    flows = new OAuthFlows(mvc, json);
  }

  @Test
  void discoveryPublishesTheConfiguredIssuerAndEndpoints() throws Exception {
    mvc.perform(get(AUTH + "/.well-known/openid-configuration").contextPath(AUTH))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.issuer").value(ISSUER))
        .andExpect(jsonPath("$.token_endpoint").value(ISSUER + "/oauth2/token"))
        .andExpect(jsonPath("$.jwks_uri").value(ISSUER + "/oauth2/jwks"))
        .andExpect(jsonPath("$.device_authorization_endpoint").value(ISSUER + "/oauth2/device_authorization"));
  }

  @Test
  void theJwksPublishesOnlyThePublicKeyWithItsKeyId() throws Exception {
    mvc.perform(get(AUTH + "/oauth2/jwks").contextPath(AUTH))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.keys.length()").value(1))
        .andExpect(jsonPath("$.keys[0].kid").value("dev-1"))
        .andExpect(jsonPath("$.keys[0].alg").value("RS256"))
        .andExpect(jsonPath("$.keys[0].d").doesNotExist());
  }

  @Test
  void theAuthorizationCodeFlowIssuesTokensNamingTheUserAndTheirRoles() throws Exception {
    UserRecord account = users.register(Users.email(), "Ada", Users.PASSWORD);

    JsonNode tokens = flows.authorizationCode(account);

    Jwt access = jwtDecoder.decode(tokens.get("access_token").asString());
    assertThat(access.getSubject()).isEqualTo(account.id().toString());
    assertThat(access.getClaimAsStringList("roles")).containsExactly("user");
    assertThat(access.getIssuer()).hasToString(ISSUER);
    assertThat(access.getAudience()).containsExactly("gateway");
    assertThat(Duration.between(access.getIssuedAt(), access.getExpiresAt())).isEqualTo(Duration.ofMinutes(5));

    Jwt id = jwtDecoder.decode(tokens.get("id_token").asString());
    assertThat(id.getClaimAsStringList("roles")).containsExactly("user");
    assertThat(Duration.between(id.getIssuedAt(), id.getExpiresAt())).isEqualTo(Duration.ofMinutes(5));
    assertThat(tokens.get("refresh_token")).isNotNull();
  }

  @Test
  void refreshTokensRotateAndAUsedOneIsRejected() throws Exception {
    UserRecord account = users.register(Users.email(), "Ada", Users.PASSWORD);
    String first = flows.authorizationCode(account).get("refresh_token").asString();

    String second = flows.tokenResponse(flows.refresh(first).andExpect(status().isOk())
        .andReturn().getResponse().getContentAsString()).get("refresh_token").asString();

    assertThat(second).isNotEqualTo(first);
    flows.refresh(first).andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("invalid_grant"));
  }

  @Test
  void aRefreshPicksUpRoleChanges() throws Exception {
    UserRecord account = users.register(Users.email(), "Ada", Users.PASSWORD);
    String refresh = flows.authorizationCode(account).get("refresh_token").asString();
    jdbc.sql("update users set roles = array['user', 'admin'] where id = :id").param("id", account.id()).update();

    JsonNode refreshed = flows.tokenResponse(flows.refresh(refresh).andExpect(status().isOk())
        .andReturn().getResponse().getContentAsString());

    assertThat(jwtDecoder.decode(refreshed.get("access_token").asString()).getClaimAsStringList("roles"))
        .containsExactly("user", "admin");
  }

  @Test
  void aDeletedUserCanNoLongerRefresh() throws Exception {
    UserRecord account = users.register(Users.email(), "Ada", Users.PASSWORD);
    String refresh = flows.authorizationCode(account).get("refresh_token").asString();

    users.delete(account.id());

    flows.refresh(refresh).andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("invalid_grant"));
  }

  @Test
  void theDeviceFlowIssuesAnAccessTokenButNoRefreshToken() throws Exception {
    UserRecord account = users.register(Users.email(), "Ada", Users.PASSWORD);

    JsonNode authorization = json.readTree(mvc.perform(post(AUTH + "/oauth2/device_authorization").contextPath(AUTH)
            .contentType(MediaType.APPLICATION_FORM_URLENCODED)
            .param("client_id", "cli")
            .param("scope", "openid profile"))
        .andExpect(status().isOk())
        .andReturn().getResponse().getContentAsString());
    assertThat(authorization.get("verification_uri").asString()).isEqualTo(ISSUER + "/activate");
    String deviceCode = authorization.get("device_code").asString();
    String userCode = authorization.get("user_code").asString();

    // Before approval the client is told to keep polling.
    deviceToken(deviceCode).andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.error").value("authorization_pending"));

    mvc.perform(get(AUTH + "/oauth2/device_verification").contextPath(AUTH)
            .queryParam("user_code", userCode)
            .with(user(OAuthFlows.principal(account))))
        .andExpect(status().is3xxRedirection())
        .andExpect(redirectedUrl(AUTH + "/activated"));

    JsonNode tokens = json.readTree(deviceToken(deviceCode).andExpect(status().isOk())
        .andReturn().getResponse().getContentAsString());
    Jwt access = jwtDecoder.decode(tokens.get("access_token").asString());
    assertThat(access.getSubject()).isEqualTo(account.id().toString());
    assertThat(access.getAudience()).isEqualTo(List.of("cli"));
    assertThat(access.getClaimAsStringList("roles")).containsExactly("user");
    assertThat(tokens.get("refresh_token")).isNull();
  }

  @Test
  void aWrongUserCodeSendsTheBrowserBackToTheEntryPage() throws Exception {
    UserRecord account = users.register(Users.email(), "Ada", Users.PASSWORD);

    mvc.perform(get(AUTH + "/oauth2/device_verification").contextPath(AUTH)
            .queryParam("user_code", "WRONG-CODE")
            .with(user(OAuthFlows.principal(account))))
        .andExpect(status().is3xxRedirection())
        .andExpect(redirectedUrl(AUTH + "/activate?error"));
  }

  @Test
  void aConfidentialClientCannotPoseAsAPublicDeviceClient() throws Exception {
    mvc.perform(post(AUTH + "/oauth2/device_authorization").contextPath(AUTH)
            .contentType(MediaType.APPLICATION_FORM_URLENCODED)
            .param("client_id", "gateway")
            .param("scope", "openid"))
        .andExpect(status().isUnauthorized());
  }

  private org.springframework.test.web.servlet.ResultActions deviceToken(String deviceCode) throws Exception {
    return mvc.perform(post(AUTH + "/oauth2/token").contextPath(AUTH)
        .contentType(MediaType.APPLICATION_FORM_URLENCODED)
        .param("grant_type", "urn:ietf:params:oauth:grant-type:device_code")
        .param("device_code", deviceCode)
        .param("client_id", "cli"));
  }
}
