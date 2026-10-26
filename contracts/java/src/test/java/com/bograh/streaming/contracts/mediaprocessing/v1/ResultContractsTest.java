package com.bograh.streaming.contracts.mediaprocessing.v1;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.contracts.common.v1.FailureReason;
import org.junit.jupiter.api.Test;

class ResultContractsTest {

  @Test
  void thumbnailFailedRoundTrips() throws Exception {
    var in = ThumbnailFailed.newBuilder().setVideoId("v-1").setVideoVersion(2)
        .setReason(FailureReason.FAILURE_REASON_INVALID_INPUT).setDetail("not a video").build();

    assertThat(ThumbnailFailed.parseFrom(in.toByteArray())).isEqualTo(in);
  }
}
