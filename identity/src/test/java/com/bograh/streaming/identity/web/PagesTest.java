package com.bograh.streaming.identity.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.security.test.web.servlet.response.SecurityMockMvcResultMatchers.authenticated;
import static org.springframework.security.test.web.servlet.response.SecurityMockMvcResultMatchers.unauthenticated;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrlPattern;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.bograh.streaming.identity.testsupport.IntegrationTest;
import com.bograh.streaming.identity.testsupport.Users;
import com.bograh.streaming.identity.user.UserRecord;
import com.bograh.streaming.identity.user.UserRepository;
import com.bograh.streaming.identity.user.UserService;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpSession;
import org.springframework.test.web.servlet.MockMvc;

class PagesTest extends IntegrationTest {

  @Autowired MockMvc mvc;
  @Autowired UserService service;
  @Autowired UserRepository users;

  @Test
  void theLoginPageRenders() throws Exception {
    mvc.perform(get(AUTH + "/login").contextPath(AUTH))
        .andExpect(status().isOk())
        .andExpect(content().string(Matchers.containsString("Sign in")));
  }

  @Test
  void loginIsByEmailAndThePrincipalIsTheUserId() throws Exception {
    UserRecord user = service.register(Users.email(), "Ada", Users.PASSWORD);

    mvc.perform(post(AUTH + "/login").contextPath(AUTH).with(csrf())
            .param("username", user.email().toUpperCase())
            .param("password", Users.PASSWORD))
        .andExpect(status().is3xxRedirection())
        .andExpect(authenticated().withUsername(user.id().toString()));
  }

  @Test
  void aWrongPasswordIsRejected() throws Exception {
    UserRecord user = service.register(Users.email(), "Ada", Users.PASSWORD);

    mvc.perform(post(AUTH + "/login").contextPath(AUTH).with(csrf())
            .param("username", user.email())
            .param("password", "not-the-password"))
        .andExpect(redirectedUrl(AUTH + "/login?error"))
        .andExpect(unauthenticated());
  }

  @Test
  void anUnauthenticatedAuthorizeRequestIsSentToLogin() throws Exception {
    mvc.perform(get(AUTH + "/oauth2/authorize").contextPath(AUTH).accept(MediaType.TEXT_HTML)
            .queryParam("response_type", "code")
            .queryParam("client_id", "gateway")
            .queryParam("scope", "openid")
            .queryParam("redirect_uri", GATEWAY_REDIRECT)
            .queryParam("code_challenge", "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM")
            .queryParam("code_challenge_method", "S256"))
        .andExpect(status().is3xxRedirection())
        .andExpect(redirectedUrlPattern("**/auth/login"));
  }

  @Test
  void registrationValidatesTheForm() throws Exception {
    String taken = service.register(Users.email(), "Ada", Users.PASSWORD).email();

    register(new MockHttpSession(), "not-an-email", "Ada", Users.PASSWORD, Users.PASSWORD)
        .andExpect(status().isOk())
        .andExpect(content().string(Matchers.containsString("Enter a valid email")));
    register(new MockHttpSession(), Users.email(), "Ada", "too-short", "too-short")
        .andExpect(content().string(Matchers.containsString("12 to 128 characters")));
    register(new MockHttpSession(), Users.email(), "Ada", Users.PASSWORD, Users.PASSWORD + "x")
        .andExpect(content().string(Matchers.containsString("The passwords don&#39;t match")));
    register(new MockHttpSession(), taken, "Ada", Users.PASSWORD, Users.PASSWORD)
        .andExpect(content().string(Matchers.containsString("already exists")));
  }

  @Test
  void registrationSignsTheUserInAndLandsOnTheWelcomePage() throws Exception {
    String email = Users.email();

    register(new MockHttpSession(), email, "Ada", Users.PASSWORD, Users.PASSWORD)
        .andExpect(redirectedUrl(AUTH + "/welcome"))
        .andExpect(authenticated().withUsername(users.findByEmail(email).orElseThrow().id().toString()));
  }

  @Test
  void registrationResumesASignInInProgress() throws Exception {
    MockHttpSession session = new MockHttpSession();
    mvc.perform(get(AUTH + "/welcome").contextPath(AUTH).session(session).accept(MediaType.TEXT_HTML))
        .andExpect(redirectedUrlPattern("**/auth/login"));

    String location = register(session, Users.email(), "Ada", Users.PASSWORD, Users.PASSWORD)
        .andReturn().getResponse().getRedirectedUrl();

    assertThat(location).contains("/auth/welcome");
  }

  @Test
  void theActivatePagePrefillsTheUserCode() throws Exception {
    mvc.perform(get(AUTH + "/activate").contextPath(AUTH).queryParam("user_code", "ABCD-EFGH"))
        .andExpect(status().isOk())
        .andExpect(content().string(Matchers.containsString("value=\"ABCD-EFGH\"")));
  }

  private org.springframework.test.web.servlet.ResultActions register(MockHttpSession session, String email,
      String displayName, String password, String confirm) throws Exception {
    return mvc.perform(post(AUTH + "/register").contextPath(AUTH).session(session).with(csrf())
        .param("email", email)
        .param("displayName", displayName)
        .param("password", password)
        .param("confirmPassword", confirm));
  }
}
