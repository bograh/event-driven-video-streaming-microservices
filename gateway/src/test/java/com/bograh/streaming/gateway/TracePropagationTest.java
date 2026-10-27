package com.bograh.streaming.gateway;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.GatewayTest;
import org.junit.jupiter.api.Test;

/** W3C trace context reaches Video, so a trace spans the edge too (ADR-0068). */
class TracePropagationTest extends GatewayTest {

  private static final String TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
  private static final String CALLER_SPAN = "00f067aa0ba902b7";

  @Test
  void continuesTheCallersTraceInAChildSpan() {
    client.get().uri("/videos").header("traceparent", "00-" + TRACE_ID + "-" + CALLER_SPAN + "-01")
        .exchange().expectStatus().isOk()
        .expectBody().returnResult();

    assertThat(VIDEO.lastRequest().headers().get("traceparent"))
        .startsWith("00-" + TRACE_ID + "-")
        .doesNotContain(CALLER_SPAN);
  }

  @Test
  void startsATraceWhenThereIsNone() {
    client.get().uri("/videos").exchange().expectStatus().isOk()
        .expectBody().returnResult();

    assertThat(VIDEO.lastRequest().headers().get("traceparent")).matches("00-[0-9a-f]{32}-[0-9a-f]{16}-01");
  }
}
