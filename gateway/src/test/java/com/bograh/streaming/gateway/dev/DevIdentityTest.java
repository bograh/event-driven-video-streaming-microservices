package com.bograh.streaming.gateway.dev;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.DevGatewayTest;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;

class DevIdentityTest extends DevGatewayTest {

  @Test
  void addsTheDefaultUser() {
    client.get().uri("/me/videos").exchange().expectStatus().isOk()
        .expectBody().returnResult();

    assertThat(VIDEO.lastRequest().headers())
        .containsEntry("x-user-id", "dev-user-1")
        .containsEntry("x-user-roles", "user");
  }

  @Test
  void theDevUserHeaderPicksAConfiguredUserAndIsNotForwarded() {
    client.get().uri("/me/videos").header("X-Dev-User", "dev-admin").exchange().expectStatus().isOk()
        .expectBody().returnResult();

    assertThat(VIDEO.lastRequest().headers())
        .containsEntry("x-user-id", "dev-admin")
        .containsEntry("x-user-roles", "user,admin")
        .doesNotContainKey("x-dev-user");
  }

  @Test
  void spoofedIdentityIsReplaced() {
    client.get().uri("/me/videos")
        .header("X-User-Id", "attacker")
        .header("X-User-Roles", "admin")
        .header("X-Dev-User", "dev-user-2")
        .exchange().expectStatus().isOk()
        .expectBody().returnResult();

    assertThat(VIDEO.lastRequest().headers())
        .containsEntry("x-user-id", "dev-user-2")
        .containsEntry("x-user-roles", "user");
  }

  @Test
  void noneSendsNoIdentity() {
    client.get().uri("/videos").header("X-Dev-User", "none").exchange().expectStatus().isOk()
        .expectBody().returnResult();

    assertThat(VIDEO.lastRequest().headers()).doesNotContainKeys("x-user-id", "x-user-roles", "x-dev-user");
  }

  @Test
  void anUnknownDevUserIsRejected() {
    client.get().uri("/videos").header("X-Dev-User", "nobody").exchange()
        .expectStatus().isBadRequest()
        .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
        .expectBody().jsonPath("$.status").isEqualTo(400);

    assertThat(VIDEO.requests()).isEmpty();
  }
}
