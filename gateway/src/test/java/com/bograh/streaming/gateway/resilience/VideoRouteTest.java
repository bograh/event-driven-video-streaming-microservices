package com.bograh.streaming.gateway.resilience;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import com.bograh.streaming.gateway.testsupport.FakeServer;
import com.bograh.streaming.gateway.testsupport.GatewayTest;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;

class VideoRouteTest extends GatewayTest {

  @Test
  void routesVideoPathsWithTheirMethodQueryAndBody() {
    client.get().uri("/videos?limit=5").exchange().expectStatus().isOk()
        .expectBody().returnResult();
    String user = bearer("user-1", "user");
    client.post().uri("/videos").header(HttpHeaders.AUTHORIZATION, user)
        .contentType(MediaType.APPLICATION_JSON).bodyValue("{\"title\":\"t\"}")
        .exchange().expectStatus().isOk()
        .expectBody().returnResult();
    client.patch().uri("/videos/abc").header(HttpHeaders.AUTHORIZATION, user)
        .contentType(MediaType.APPLICATION_JSON).bodyValue("{}")
        .exchange().expectStatus().isOk();
    client.delete().uri("/videos/abc").header(HttpHeaders.AUTHORIZATION, user).exchange().expectStatus().isOk()
        .expectBody().returnResult();
    client.get().uri("/me/videos").header(HttpHeaders.AUTHORIZATION, user).exchange().expectStatus().isOk()
        .expectBody().returnResult();

    assertThat(VIDEO.requests())
        .extracting(FakeServer.Request::method, FakeServer.Request::uri)
        .containsExactly(
            tuple("GET", "/videos?limit=5"),
            tuple("POST", "/videos"),
            tuple("PATCH", "/videos/abc"),
            tuple("DELETE", "/videos/abc"),
            tuple("GET", "/me/videos"));
    assertThat(VIDEO.requests().get(1).body()).isEqualTo("{\"title\":\"t\"}");
  }

  @Test
  void otherPathsAreNotRouted() {
    client.get().uri("/other").header(HttpHeaders.AUTHORIZATION, bearer("user-1", "user"))
        .exchange().expectStatus().isNotFound()
        .expectBody().returnResult();
    client.get().uri("/videosx").header(HttpHeaders.AUTHORIZATION, bearer("user-1", "user"))
        .exchange().expectStatus().isNotFound()
        .expectBody().returnResult();

    assertThat(VIDEO.requests()).isEmpty();
  }

  @Test
  void clientErrorsPassThroughUnchanged() {
    VIDEO.respond(409, "{\"status\":409,\"detail\":\"wrong state\"}");

    client.post().uri("/videos/abc/complete-upload").header(HttpHeaders.AUTHORIZATION, bearer("user-1", "user"))
        .exchange()
        .expectStatus().isEqualTo(409)
        .expectBody().jsonPath("$.detail").isEqualTo("wrong state");
  }

  @Test
  void serverErrorsBecomeA503Problem() {
    VIDEO.respond(500, "{}");

    client.get().uri("/videos").exchange()
        .expectStatus().isEqualTo(503)
        .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
        .expectHeader().valueEquals("Retry-After", "30")
        .expectBody().jsonPath("$.status").isEqualTo(503);
  }
}
