package com.bograh.streaming.identity.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.bograh.streaming.contracts.identity.v1.UserDeleted;
import com.bograh.streaming.contracts.identity.v1.UserDetailsChanged;
import com.bograh.streaming.identity.events.Topics;
import com.bograh.streaming.identity.testsupport.IntegrationTest;
import com.bograh.streaming.identity.testsupport.KafkaTestSupport;
import com.bograh.streaming.identity.testsupport.OAuthFlows;
import com.bograh.streaming.identity.testsupport.Users;
import com.bograh.streaming.identity.user.UserRecord;
import com.bograh.streaming.identity.user.UserRepository;
import com.bograh.streaming.identity.user.UserService;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.json.JsonMapper;

class AccountApiTest extends IntegrationTest {

  private static final String ACCOUNT = AUTH + "/account";

  @Autowired MockMvc mvc;
  @Autowired JsonMapper json;
  @Autowired UserService service;
  @Autowired UserRepository users;
  @Autowired JdbcClient jdbc;

  @Test
  void withoutTheGatewayHeaderTheCallerIsUnauthenticated() throws Exception {
    mvc.perform(get(ACCOUNT).contextPath(AUTH))
        .andExpect(status().isUnauthorized())
        .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON));
  }

  @Test
  void anUnknownUserIsNotFound() throws Exception {
    mvc.perform(get(ACCOUNT).contextPath(AUTH).header("X-User-Id", UUID.randomUUID().toString()))
        .andExpect(status().isNotFound());
    mvc.perform(get(ACCOUNT).contextPath(AUTH).header("X-User-Id", "dev-user-1"))
        .andExpect(status().isNotFound());
  }

  @Test
  void getReturnsTheProfileWithoutThePassword() throws Exception {
    UserRecord user = service.register(Users.email(), "Ada", Users.PASSWORD);

    mvc.perform(get(ACCOUNT).contextPath(AUTH).header("X-User-Id", user.id().toString()))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.id").value(user.id().toString()))
        .andExpect(jsonPath("$.email").value(user.email()))
        .andExpect(jsonPath("$.displayName").value("Ada"))
        .andExpect(jsonPath("$.roles[0]").value("user"))
        .andExpect(jsonPath("$.passwordHash").doesNotExist());
  }

  @Test
  void patchChangesTheDetailsAndPublishesTheChange() throws Exception {
    UserRecord user = service.register(Users.email(), "Ada", Users.PASSWORD);
    String newEmail = Users.email();

    mvc.perform(patch(ACCOUNT).contextPath(AUTH).header("X-User-Id", user.id().toString())
            .contentType(MediaType.APPLICATION_JSON)
            .content("{\"email\": \"" + newEmail.toUpperCase() + "\", \"displayName\": \"Ada L.\"}"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.email").value(newEmail))
        .andExpect(jsonPath("$.displayName").value("Ada L."));

    var changed = UserDetailsChanged.parseFrom(
        KafkaTestSupport.awaitRecords(Topics.USER_DETAILS_CHANGED, user.id().toString(), 1).getFirst().value());
    assertThat(changed.getUser().getEmail()).isEqualTo(newEmail);
  }

  @Test
  void patchRejectsInvalidAndTakenValues() throws Exception {
    UserRecord other = service.register(Users.email(), "Other", Users.PASSWORD);
    UserRecord user = service.register(Users.email(), "Ada", Users.PASSWORD);

    mvc.perform(patch(ACCOUNT).contextPath(AUTH).header("X-User-Id", user.id().toString())
            .contentType(MediaType.APPLICATION_JSON).content("{\"displayName\": \"   \"}"))
        .andExpect(status().isBadRequest());
    mvc.perform(patch(ACCOUNT).contextPath(AUTH).header("X-User-Id", user.id().toString())
            .contentType(MediaType.APPLICATION_JSON).content("{\"email\": \"not-an-email\"}"))
        .andExpect(status().isBadRequest());
    mvc.perform(patch(ACCOUNT).contextPath(AUTH).header("X-User-Id", user.id().toString())
            .contentType(MediaType.APPLICATION_JSON).content("{\"email\": \"" + other.email() + "\"}"))
        .andExpect(status().isConflict());
  }

  @Test
  void deleteRemovesTheAccountItsAuthorizationsAndPublishesATombstone() throws Exception {
    UserRecord user = service.register(Users.email(), "Ada", Users.PASSWORD);
    String refresh = new OAuthFlows(mvc, json).authorizationCode(user).get("refresh_token").asString();

    mvc.perform(delete(ACCOUNT).contextPath(AUTH).header("X-User-Id", user.id().toString()))
        .andExpect(status().isNoContent());

    String key = user.id().toString();
    assertThat(users.find(user.id())).isEmpty();
    assertThat(jdbc.sql("select count(*) from oauth2_authorization where principal_name = :name")
        .param("name", key).query(Long.class).single()).isZero();
    var deleted = UserDeleted.parseFrom(KafkaTestSupport.awaitRecords(Topics.USER_DELETED, key, 1).getFirst().value());
    assertThat(deleted.getUser().getUserId()).isEqualTo(key);
    assertThat(KafkaTestSupport.awaitRecords(Topics.USER_STATE, key, 2).get(1).value()).isNull();
    new OAuthFlows(mvc, json).refresh(refresh).andExpect(status().isBadRequest());
  }
}
