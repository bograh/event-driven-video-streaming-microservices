package com.bograh.streaming.gateway.auth;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.GatewayTest;
import com.bograh.streaming.gateway.testsupport.TestTokens;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;

/** The bearer path (ADR-0028, ADR-0114, ADR-0115). */
class BearerAuthTest extends GatewayTest {

  @Test
  void aProtectedRouteWithoutCredentialsIs401WithoutRedirect() {
    client.post().uri("/videos").contentType(MediaType.APPLICATION_JSON).bodyValue("{}").exchange()
        .expectStatus().isUnauthorized()
        .expectHeader().doesNotExist(HttpHeaders.LOCATION)
        .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
        .expectBody().jsonPath("$.status").isEqualTo(401);

    assertThat(VIDEO.requests()).isEmpty();
  }

  @Test
  void aValidTokenIsForwardedAsIdentityHeaders() {
    client.get().uri("/me/videos").header(HttpHeaders.AUTHORIZATION, bearer("user-42", "user", "admin"))
        .exchange().expectStatus().isOk()
        .expectBody().returnResult();

    assertThat(VIDEO.lastRequest().headers())
        .containsEntry("x-user-id", "user-42")
        .containsEntry("x-user-roles", "user,admin");
  }

  @Test
  void spoofedIdentityHeadersAreReplacedByTheTokens() {
    client.get().uri("/me/videos")
        .header(HttpHeaders.AUTHORIZATION, bearer("user-42", "user"))
        .header("X-User-Id", "attacker")
        .header("X-User-Roles", "admin")
        .exchange().expectStatus().isOk()
        .expectBody().returnResult();

    assertThat(VIDEO.lastRequest().headers())
        .containsEntry("x-user-id", "user-42")
        .containsEntry("x-user-roles", "user");
  }

  @Test
  void publicRoutesForwardAnIdentityWhenThereIsOne() {
    client.get().uri("/videos/v-1").header(HttpHeaders.AUTHORIZATION, bearer("user-42", "user"))
        .exchange().expectStatus().isOk()
        .expectBody().returnResult();
    assertThat(VIDEO.lastRequest().headers()).containsEntry("x-user-id", "user-42");

    client.get().uri("/videos/v-1").exchange().expectStatus().isOk()
        .expectBody().returnResult();
    assertThat(VIDEO.lastRequest().headers()).doesNotContainKeys("x-user-id", "x-user-roles");
  }

  @Test
  void invalidTokensAreRejected() {
    for (String token : List.of(
        TestTokens.expired("user-42"),
        TestTokens.forged("user-42"),
        TestTokens.withIssuer("http://evil.example/auth", "user-42"),
        // Issued to the gateway's session, not to a bearer client (ADR-0114).
        TestTokens.access("user-42", List.of("user"), "gateway", Duration.ofMinutes(5)),
        "not-a-jwt")) {
      client.get().uri("/me/videos").header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
          .exchange().expectStatus().isUnauthorized()
          .expectBody().returnResult();
    }

    assertThat(VIDEO.requests()).isEmpty();
  }

  @Test
  void bearerRequestsNeedNoCsrfToken() {
    client.delete().uri("/videos/v-1").header(HttpHeaders.AUTHORIZATION, bearer("user-42", "user"))
        .exchange().expectStatus().isOk()
        .expectBody().returnResult();

    assertThat(VIDEO.lastRequest().method()).isEqualTo("DELETE");
  }
}
