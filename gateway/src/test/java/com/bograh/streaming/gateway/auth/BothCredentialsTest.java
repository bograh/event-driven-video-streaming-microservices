package com.bograh.streaming.gateway.auth;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.GatewayTest;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;

/** ADR-0117. */
class BothCredentialsTest extends GatewayTest {

  @Test
  void aSessionCookieAndABearerTokenTogetherAre400() {
    client.get().uri("/videos").cookie("SESSION", "some-session").header(HttpHeaders.AUTHORIZATION, bearer("user-42", "user"))
        .exchange().expectStatus().isBadRequest()
        .expectBody().jsonPath("$.status").isEqualTo(400);
    client.get().uri("/auth/login").cookie("SESSION", "some-session").header(HttpHeaders.AUTHORIZATION, bearer("user-42", "user"))
        .exchange().expectStatus().isBadRequest()
        .expectBody().returnResult();

    assertThat(VIDEO.requests()).isEmpty();
    assertThat(IDENTITY.requests()).isEmpty();
  }

  @Test
  void otherCookiesAndOtherAuthorizationSchemesAreFine() {
    client.get().uri("/videos").cookie("XSRF-TOKEN", "t").header(HttpHeaders.AUTHORIZATION, bearer("user-42", "user"))
        .exchange().expectStatus().isOk()
        .expectBody().returnResult();
    client.get().uri("/videos").cookie("SESSION", "unknown-session")
        .exchange().expectStatus().isOk()
        .expectBody().returnResult();
  }
}
