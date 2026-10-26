package com.bograh.streaming.contracts.video.v1;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.contracts.common.v1.Rendition;
import org.junit.jupiter.api.Test;

class VideoContractsTest {

  @Test
  void videoUploadedRoundTrips() throws Exception {
    var in = VideoUploaded.newBuilder()
        .setVideo(Video.newBuilder().setVideoId("v-1").setOwnerId("u-1").setStatus(VideoStatus.VIDEO_STATUS_PROCESSING)
            .setVersion(2).addRenditions(Rendition.newBuilder().setName("360p").setHeight(360)))
        .setSourceKey("v-1/source")
        .build();

    var out = VideoUploaded.parseFrom(in.toByteArray());

    assertThat(out).isEqualTo(in);
    assertThat(VideoUploaded.getDescriptor().getFullName()).isEqualTo("streaming.video.v1.VideoUploaded");
    assertThat(out.getVideo().hasThumbnailKey()).isFalse();
  }
}
