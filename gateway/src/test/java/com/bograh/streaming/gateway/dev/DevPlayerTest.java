package com.bograh.streaming.gateway.dev;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.DevGatewayTest;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;

class DevPlayerTest extends DevGatewayTest {

  @Test
  void servesThePlayerPageWithPinnedHlsJs() {
    String page = client.get().uri("/dev/player?video=abc").exchange()
        .expectStatus().isOk()
        .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_HTML)
        .expectBody(String.class).returnResult().getResponseBody();

    assertThat(page)
        .contains("https://cdn.jsdelivr.net/npm/hls.js@1.7.3/dist/hls.min.js")
        .contains("integrity=\"sha384-cciJ0zi8d1uMKC2zJd7jvPY4HQt7W4ByUI/FlMkltvBi31aW61rcpVBhpmW8/NwX\"")
        .contains("crossorigin=\"anonymous\"")
        .contains("/playback");
  }
}
