package com.bograh.streaming.contracts.platform.v1;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.util.JsonFormat;
import org.junit.jupiter.api.Test;

class ProbeTest {

  @Test
  void roundTripsThroughBinary() throws Exception {
    Probe in = Probe.newBuilder().setProbeId("p-1").setNote("hello").build();

    Probe out = Probe.parseFrom(in.toByteArray());

    assertThat(out).isEqualTo(in);
  }

  @Test
  void printsCamelCaseJsonLikeTheGoSide() throws Exception {
    Probe probe = Probe.newBuilder().setProbeId("p-1").build();

    String json = JsonFormat.printer().omittingInsignificantWhitespace().print(probe);

    assertThat(json).isEqualTo("{\"probeId\":\"p-1\"}");
  }
}
