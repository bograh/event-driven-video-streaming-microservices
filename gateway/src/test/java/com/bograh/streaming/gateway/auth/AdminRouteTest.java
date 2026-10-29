package com.bograh.streaming.gateway.auth;

import com.bograh.streaming.gateway.testsupport.GatewayTest;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;

/** /admin/** needs the admin role (ADR-0058); Operations arrives in phase 5, so it then answers 404. */
class AdminRouteTest extends GatewayTest {

  @Test
  void anonymousIs401() {
    client.get().uri("/admin/dlt").exchange().expectStatus().isUnauthorized()
        .expectBody().returnResult();
  }

  @Test
  void aUserWithoutTheRoleIs403() {
    client.get().uri("/admin/dlt").header(HttpHeaders.AUTHORIZATION, bearer("user-42", "user"))
        .exchange().expectStatus().isForbidden()
        .expectBody().jsonPath("$.status").isEqualTo(403);
  }

  @Test
  void anAdminPassesTheRoleCheck() {
    client.get().uri("/admin/dlt").header(HttpHeaders.AUTHORIZATION, bearer("admin-1", "user", "admin"))
        .exchange().expectStatus().isNotFound()
        .expectBody().returnResult();
  }
}
