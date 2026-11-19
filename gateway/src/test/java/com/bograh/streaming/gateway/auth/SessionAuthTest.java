package com.bograh.streaming.gateway.auth;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.Browser;
import com.bograh.streaming.gateway.testsupport.GatewayTest;
import com.bograh.streaming.gateway.testsupport.TestTokens;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

/**
 * The BFF session path (ADR-0028): login through Identity with PKCE, a Redis-backed session, CSRF,
 * refresh, and logout. The browser's trip to Identity's login page is skipped: the test plays Identity
 * redirecting back with a code.
 */
class SessionAuthTest extends GatewayTest {

  Browser browser;

  @BeforeEach
  void newBrowser() {
    browser = new Browser(client, port);
  }

  @Test
  void loginRedirectsToIdentityWithPkceAndBackToTheReturnPath() {
    String authorize = startLogin("/me/videos");

    assertThat(authorize).startsWith(TestTokens.ISSUER + "/oauth2/authorize?");
    assertThat(Browser.queryParam(authorize, "client_id")).isEqualTo("gateway");
    assertThat(Browser.queryParam(authorize, "code_challenge_method")).isEqualTo("S256");
    assertThat(Browser.queryParam(authorize, "scope")).contains("openid");

    var callback = finishLogin(authorize, "user-7", "user");

    assertThat(Browser.location(callback)).isEqualTo("/me/videos");
    assertThat(browser.cookies()).containsKey("SESSION");
  }

  @Test
  void theSessionForwardsTheUserFromItsAccessToken() {
    login("user-7", "user");

    var result = browser.get("/me/videos");

    assertThat(result.getStatus()).isEqualTo(HttpStatus.OK);
    assertThat(VIDEO.lastRequest().headers())
        .containsEntry("x-user-id", "user-7")
        .containsEntry("x-user-roles", "user");
  }

  @Test
  void unsafeSessionRequestsNeedTheCsrfToken() {
    login("user-7", "user");
    browser.get("/me/videos"); // issues the XSRF-TOKEN cookie

    assertThat(browser.post("/videos", false).getStatus()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(VIDEO.requests()).noneMatch(r -> r.method().equals("POST"));

    assertThat(browser.post("/videos", true).getStatus()).isEqualTo(HttpStatus.OK);
    assertThat(VIDEO.lastRequest().method()).isEqualTo("POST");
  }

  @Test
  void anExpiringTokenIsRefreshedAndPicksUpNewRoles() {
    IDENTITY.accessTtl(Duration.ofSeconds(30)); // inside the 60 s clock skew, so every use refreshes
    login("user-7", "user");
    IDENTITY.user("user-7", "user", "admin");

    browser.get("/me/videos");

    assertThat(IDENTITY.refreshes()).isPositive();
    assertThat(VIDEO.lastRequest().headers()).containsEntry("x-user-roles", "user,admin");
  }

  @Test
  void aRejectedRefreshEndsTheSession() {
    IDENTITY.accessTtl(Duration.ofSeconds(30));
    login("user-7", "user");
    IDENTITY.rejectRefresh(true);

    assertThat(browser.get("/me/videos").getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED);
    IDENTITY.rejectRefresh(false);
    int refreshes = IDENTITY.refreshes();
    assertThat(browser.get("/me/videos").getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED);
    assertThat(IDENTITY.refreshes()).as("the session is gone, so nothing is refreshed").isEqualTo(refreshes);
  }

  @Test
  void logoutEndsTheSessionAtTheGatewayAndAtIdentity() {
    login("user-7", "user");
    browser.get("/me/videos");

    var logout = browser.post("/logout", true);

    assertThat(logout.getStatus().is3xxRedirection()).isTrue();
    assertThat(Browser.location(logout)).startsWith(TestTokens.ISSUER + "/connect/logout?");
    assertThat(browser.get("/me/videos").getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED);
  }

  private void login(String userId, String... roles) {
    finishLogin(startLogin("/"), userId, roles);
  }

  /** GET /login, then the authorization redirect; returns Identity's authorize URL. */
  private String startLogin(String returnTo) {
    var login = browser.get("/login?returnTo=" + returnTo);
    assertThat(Browser.location(login)).isEqualTo("/oauth2/authorization/identity");
    var authorization = browser.get("/oauth2/authorization/identity");
    assertThat(authorization.getStatus().is3xxRedirection()).isTrue();
    return Browser.location(authorization);
  }

  /** Identity sends the browser back with a code; the gateway exchanges it for tokens. */
  private org.springframework.test.web.reactive.server.EntityExchangeResult<byte[]> finishLogin(String authorize,
      String userId, String... roles) {
    IDENTITY.user(userId, roles).nonce(Browser.queryParam(authorize, "nonce"));
    String state = URLEncoder.encode(Browser.queryParam(authorize, "state"), StandardCharsets.UTF_8);
    var callback = browser.get("/login/oauth2/code/identity?code=code-1&state=" + state);
    assertThat(callback.getStatus().is3xxRedirection()).as("callback status %s", callback.getStatus()).isTrue();
    return callback;
  }
}
