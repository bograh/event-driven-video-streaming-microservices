package com.bograh.streaming.video.events;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.contracts.common.v1.Rendition;
import com.bograh.streaming.video.domain.FailureReason;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRendition;
import com.bograh.streaming.video.domain.VideoStatus;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class VideoMessagesTest {

  static final Instant T0 = Instant.parse("2026-10-26T10:00:00.123456Z");

  @Test
  void mapsAnAwaitingUploadVideoWithoutOptionalFields() {
    VideoRecord v = VideoRecord.newUpload(UUID.randomUUID(), "u-1", "Title", "Desc", 10, "video/mp4", "up", T0);

    var proto = VideoMessages.toProto(v);

    assertThat(proto.getVideoId()).isEqualTo(v.id().toString());
    assertThat(proto.getOwnerId()).isEqualTo("u-1");
    assertThat(proto.getTitle()).isEqualTo("Title");
    assertThat(proto.getDescription()).isEqualTo("Desc");
    assertThat(proto.getStatus())
        .isEqualTo(com.bograh.streaming.contracts.video.v1.VideoStatus.VIDEO_STATUS_AWAITING_UPLOAD);
    assertThat(proto.getVersion()).isEqualTo(1);
    assertThat(proto.getCreatedAt().getSeconds()).isEqualTo(T0.getEpochSecond());
    assertThat(proto.getCreatedAt().getNanos()).isEqualTo(T0.getNano());
    assertThat(proto.hasThumbnailKey()).isFalse();
    assertThat(proto.hasMasterPlaylistKey()).isFalse();
    assertThat(proto.getRenditionsList()).isEmpty();
    assertThat(proto.getFailureReason())
        .isEqualTo(com.bograh.streaming.contracts.common.v1.FailureReason.FAILURE_REASON_UNSPECIFIED);
  }

  @Test
  void mapsReadyAndFailedFields() {
    VideoRecord base = VideoRecord.newUpload(UUID.randomUUID(), "u-1", "T", "", 10, "video/mp4", "up", T0);
    VideoRecord ready = base.startProcessing(T0)
        .ready("k/hls/master.m3u8", List.of(new VideoRendition("720p", 1280, 720, 2_800_000)), 9.5, T0)
        .withThumbnail("k/thumbnails/poster.jpg", T0);
    VideoRecord failed = base.startProcessing(T0).failed(FailureReason.TIMED_OUT, "no result", T0);

    var readyProto = VideoMessages.toProto(ready);
    var failedProto = VideoMessages.toProto(failed);

    assertThat(readyProto.getStatus()).isEqualTo(com.bograh.streaming.contracts.video.v1.VideoStatus.VIDEO_STATUS_READY);
    assertThat(readyProto.getMasterPlaylistKey()).isEqualTo("k/hls/master.m3u8");
    assertThat(readyProto.getThumbnailKey()).isEqualTo("k/thumbnails/poster.jpg");
    assertThat(readyProto.getDurationSeconds()).isEqualTo(9.5);
    assertThat(readyProto.getRenditions(0)).isEqualTo(
        Rendition.newBuilder().setName("720p").setWidth(1280).setHeight(720).setBandwidthBps(2_800_000).build());
    assertThat(failedProto.getFailureReason())
        .isEqualTo(com.bograh.streaming.contracts.common.v1.FailureReason.FAILURE_REASON_TIMED_OUT);
    assertThat(failedProto.getFailureDetail()).isEqualTo("no result");
  }

  @Test
  void everyDomainStatusAndReasonHasAContractValue() {
    for (VideoStatus s : VideoStatus.values()) {
      VideoRecord v = new VideoRecord(UUID.randomUUID(), "u", "t", "", s, 1, 1, "video/mp4", null, null, null,
          List.of(), null, null, null, T0, T0, null);
      assertThat(VideoMessages.toProto(v).getStatus().name()).isEqualTo("VIDEO_STATUS_" + s.name());
    }
    for (FailureReason r : FailureReason.values()) {
      var proto = com.bograh.streaming.contracts.common.v1.FailureReason.valueOf("FAILURE_REASON_" + r.name());
      assertThat(VideoMessages.reason(proto)).isEqualTo(r);
    }
  }

  @Test
  void unspecifiedOrUnknownReasonBecomesProcessingError() {
    assertThat(VideoMessages.reason(com.bograh.streaming.contracts.common.v1.FailureReason.FAILURE_REASON_UNSPECIFIED))
        .isEqualTo(FailureReason.PROCESSING_ERROR);
    assertThat(VideoMessages.reason(com.bograh.streaming.contracts.common.v1.FailureReason.UNRECOGNIZED))
        .isEqualTo(FailureReason.PROCESSING_ERROR);
  }

  @Test
  void mapsRenditionsFromResults() {
    var renditions = VideoMessages.renditions(List.of(
        Rendition.newBuilder().setName("360p").setWidth(640).setHeight(360).setBandwidthBps(800_000).build()));

    assertThat(renditions).containsExactly(new VideoRendition("360p", 640, 360, 800_000));
  }
}
