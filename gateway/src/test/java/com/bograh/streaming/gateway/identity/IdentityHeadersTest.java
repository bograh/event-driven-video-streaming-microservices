package com.bograh.streaming.gateway.identity;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.GatewayTest;
import org.junit.jupiter.api.Test;

/** Client-sent identity headers never reach a service (ADR-0017); only the gateway sets them (ADR-0115). */
class IdentityHeadersTest extends GatewayTest {

  @Test
  void clientSuppliedIdentityHeadersAreStripped() {
    client.get().uri("/videos")
        .header("X-User-Id", "attacker")
        .header("X-User-Roles", "admin")
        .header("x-user-email", "a@example.com")
        .exchange().expectStatus().isOk()
        .expectBody().returnResult();

    assertThat(VIDEO.lastRequest().headers()).doesNotContainKeys("x-user-id", "x-user-roles", "x-user-email");
  }

  @Test
  void anonymousRequestsCarryNoIdentity() {
    client.get().uri("/videos").exchange().expectStatus().isOk()
        .expectBody().returnResult();

    assertThat(VIDEO.lastRequest().headers()).doesNotContainKeys("x-user-id", "x-user-roles");
  }
}
