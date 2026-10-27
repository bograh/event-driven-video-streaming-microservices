package com.bograh.streaming.gateway;

import com.bograh.streaming.gateway.testsupport.GatewayTest;
import org.junit.jupiter.api.Test;

class GatewayStartsTest extends GatewayTest {

  @Test
  void healthIsUp() {
    client.get().uri("/actuator/health").exchange()
        .expectStatus().isOk()
        .expectBody().jsonPath("$.status").isEqualTo("UP");
  }
}
