package com.bograh.streaming.gateway.auth;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.GatewayTest;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;

/** Identity is served under /auth through the gateway (ADR-0119, ADR-0122). */
class IdentityRouteTest extends GatewayTest {

  @Test
  void identityPagesAreRoutedWithTheirPathAndForwardedHeaders() {
    client.get().uri("/auth/login?error").exchange().expectStatus().isOk()
        .expectBody().returnResult();

    var request = IDENTITY.lastRequest();
    assertThat(request.uri()).isEqualTo("/auth/login?error");
    assertThat(request.headers()).containsKeys("x-forwarded-host", "x-forwarded-proto");
  }

  @Test
  void identityFormsPostWithoutTheGatewaysCsrfToken() {
    // Identity checks its own CSRF token on its forms (ADR-0118).
    client.post().uri("/auth/register").cookie("SESSION", "some-session")
        .contentType(MediaType.APPLICATION_FORM_URLENCODED).bodyValue("email=a%40example.com")
        .exchange().expectStatus().isOk()
        .expectBody().returnResult();

    assertThat(IDENTITY.lastRequest().method()).isEqualTo("POST");
  }

  @Test
  void theAccountApiNeedsACaller() {
    client.get().uri("/auth/account").exchange().expectStatus().isUnauthorized()
        .expectBody().returnResult();
    assertThat(IDENTITY.requests()).isEmpty();

    client.get().uri("/auth/account").header(HttpHeaders.AUTHORIZATION, bearer("user-42", "user"))
        .exchange().expectStatus().isOk()
        .expectBody().returnResult();
    assertThat(IDENTITY.lastRequest().headers()).containsEntry("x-user-id", "user-42");
  }

  @Test
  void clientSentIdentityHeadersNeverReachIdentity() {
    client.get().uri("/auth/login").header("X-User-Id", "attacker").exchange().expectStatus().isOk()
        .expectBody().returnResult();

    assertThat(IDENTITY.lastRequest().headers()).doesNotContainKey("x-user-id");
  }
}
