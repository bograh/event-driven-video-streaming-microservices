package com.bograh.streaming.video.consumer;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static com.bograh.streaming.video.testsupport.VideoFixtures.now;
import static com.bograh.streaming.video.testsupport.VideoFixtures.video;
import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.contracts.common.v1.FailureReason;
import com.bograh.streaming.contracts.common.v1.Rendition;
import com.bograh.streaming.contracts.mediaprocessing.v1.ThumbnailFailed;
import com.bograh.streaming.contracts.mediaprocessing.v1.ThumbnailGenerated;
import com.bograh.streaming.contracts.mediaprocessing.v1.TranscodingCompleted;
import com.bograh.streaming.contracts.mediaprocessing.v1.TranscodingFailed;
import com.bograh.streaming.contracts.video.v1.VideoDetailsChanged;
import com.bograh.streaming.contracts.video.v1.VideoProcessingFailed;
import com.bograh.streaming.contracts.video.v1.VideoReady;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRendition;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class ResultHandlerTest extends IntegrationTest {

  @Autowired ResultHandler handler;
  @Autowired VideoRepository repository;
  @Autowired MeterRegistry meters;

  VideoRecord insert(VideoStatus status) {
    VideoRecord v = video("owner-" + UUID.randomUUID(), status, now());
    repository.insert(v);
    return v;
  }

  VideoRecord reload(VideoRecord v) {
    return repository.find(v.id()).orElseThrow();
  }

  double rejected(String event, String status) {
    return meters.counter("video.results.rejected", "event", event, "status", status).count();
  }

  static TranscodingCompleted completed(VideoRecord v) {
    return TranscodingCompleted.newBuilder()
        .setVideoId(v.id().toString()).setVideoVersion(v.version())
        .setMasterPlaylistKey(v.id() + "/hls/master.m3u8")
        .addRenditions(Rendition.newBuilder().setName("720p").setWidth(1280).setHeight(720).setBandwidthBps(2_800_000))
        .setDurationSeconds(10.5)
        .build();
  }

  static TranscodingFailed failed(VideoRecord v) {
    return TranscodingFailed.newBuilder().setVideoId(v.id().toString()).setVideoVersion(v.version())
        .setReason(FailureReason.FAILURE_REASON_INVALID_INPUT).setDetail("not a video").setAttempts(1).build();
  }

  static ThumbnailGenerated thumbnail(VideoRecord v) {
    return ThumbnailGenerated.newBuilder().setVideoId(v.id().toString()).setVideoVersion(v.version())
        .setThumbnailKey(v.id() + "/thumbnails/poster.jpg").setWidth(1280).setHeight(720).build();
  }

  @Test
  void transcodingCompletedMakesAProcessingVideoReady() throws Exception {
    VideoRecord v = insert(VideoStatus.PROCESSING);

    assertThat(handler.transcodingCompleted(UUID.randomUUID(), completed(v))).isEqualTo(ResultOutcome.APPLIED);

    VideoRecord ready = reload(v);
    assertThat(ready.status()).isEqualTo(VideoStatus.READY);
    assertThat(ready.version()).isEqualTo(2);
    assertThat(ready.masterPlaylistKey()).isEqualTo(v.id() + "/hls/master.m3u8");
    assertThat(ready.renditions()).containsExactly(new VideoRendition("720p", 1280, 720, 2_800_000));
    assertThat(ready.durationSeconds()).isEqualTo(10.5);
    assertThat(VideoReady.parseFrom(awaitRecords(Topics.VIDEO_READY, v.id().toString(), 1).get(0).value())
        .getVideo().getVersion()).isEqualTo(2);
  }

  @Test
  void aLateTranscodingCompletedRescuesAFailedVideo() {
    VideoRecord v = video("o", VideoStatus.PROCESSING, now())
        .failed(com.bograh.streaming.video.domain.FailureReason.TIMED_OUT, "watchdog", now());
    repository.insert(v);

    assertThat(handler.transcodingCompleted(UUID.randomUUID(), completed(v))).isEqualTo(ResultOutcome.APPLIED);

    VideoRecord ready = reload(v);
    assertThat(ready.status()).isEqualTo(VideoStatus.READY);
    assertThat(ready.failureReason()).isNull();
    assertThat(ready.failureDetail()).isNull();
  }

  @Test
  void transcodingCompletedIsRejectedForDeletedExpiredReadyAndUnknownVideos() {
    for (VideoStatus status : new VideoStatus[] {VideoStatus.DELETED, VideoStatus.EXPIRED, VideoStatus.READY,
        VideoStatus.AWAITING_UPLOAD}) {
      VideoRecord v = insert(status);
      double before = rejected("TranscodingCompleted", status.name());

      assertThat(handler.transcodingCompleted(UUID.randomUUID(), completed(v))).isEqualTo(ResultOutcome.REJECTED);

      assertThat(reload(v)).isEqualTo(v);
      assertThat(rejected("TranscodingCompleted", status.name())).isEqualTo(before + 1);
    }
    VideoRecord missing = video("o", VideoStatus.PROCESSING, now());
    assertThat(handler.transcodingCompleted(UUID.randomUUID(), completed(missing))).isEqualTo(ResultOutcome.REJECTED);
  }

  @Test
  void aDuplicateEventIdChangesNothing() {
    VideoRecord v = insert(VideoStatus.PROCESSING);
    UUID eventId = UUID.randomUUID();
    handler.thumbnailGenerated(eventId, thumbnail(v));

    assertThat(handler.thumbnailGenerated(eventId, thumbnail(v))).isEqualTo(ResultOutcome.DUPLICATE);

    assertThat(reload(v).version()).isEqualTo(2);
  }

  @Test
  void transcodingFailedFailsAProcessingVideo() throws Exception {
    VideoRecord v = insert(VideoStatus.PROCESSING);

    assertThat(handler.transcodingFailed(UUID.randomUUID(), failed(v))).isEqualTo(ResultOutcome.APPLIED);

    VideoRecord failedVideo = reload(v);
    assertThat(failedVideo.status()).isEqualTo(VideoStatus.FAILED);
    assertThat(failedVideo.failureReason()).isEqualTo(com.bograh.streaming.video.domain.FailureReason.INVALID_INPUT);
    assertThat(failedVideo.failureDetail()).isEqualTo("not a video");
    assertThat(VideoProcessingFailed.parseFrom(
        awaitRecords(Topics.VIDEO_PROCESSING_FAILED, v.id().toString(), 1).get(0).value()).getVideo().getFailureReason())
        .isEqualTo(FailureReason.FAILURE_REASON_INVALID_INPUT);
  }

  @Test
  void transcodingFailedIsRejectedOutsideProcessing() {
    VideoRecord v = insert(VideoStatus.READY);

    assertThat(handler.transcodingFailed(UUID.randomUUID(), failed(v))).isEqualTo(ResultOutcome.REJECTED);

    assertThat(reload(v)).isEqualTo(v);
  }

  @Test
  void thumbnailGeneratedIsRecordedWithoutChangingTheStatus() throws Exception {
    for (VideoStatus status : new VideoStatus[] {VideoStatus.PROCESSING, VideoStatus.READY, VideoStatus.FAILED}) {
      VideoRecord v = insert(status);

      assertThat(handler.thumbnailGenerated(UUID.randomUUID(), thumbnail(v))).isEqualTo(ResultOutcome.APPLIED);

      VideoRecord withThumbnail = reload(v);
      assertThat(withThumbnail.status()).isEqualTo(status);
      assertThat(withThumbnail.thumbnailKey()).isEqualTo(v.id() + "/thumbnails/poster.jpg");
      assertThat(VideoDetailsChanged.parseFrom(
          awaitRecords(Topics.VIDEO_DETAILS_CHANGED, v.id().toString(), 1).get(0).value()).getVideo().getThumbnailKey())
          .isEqualTo(v.id() + "/thumbnails/poster.jpg");
    }
  }

  @Test
  void thumbnailGeneratedIsIgnoredForDeletedVideos() {
    VideoRecord v = insert(VideoStatus.DELETED);

    assertThat(handler.thumbnailGenerated(UUID.randomUUID(), thumbnail(v))).isEqualTo(ResultOutcome.IGNORED);

    assertThat(reload(v)).isEqualTo(v);
  }

  @Test
  void thumbnailFailedIsOnlyLogged() {
    VideoRecord v = insert(VideoStatus.PROCESSING);

    var outcome = handler.thumbnailFailed(ThumbnailFailed.newBuilder().setVideoId(v.id().toString())
        .setReason(FailureReason.FAILURE_REASON_PROCESSING_ERROR).setDetail("ffmpeg exit 1").build());

    assertThat(outcome).isEqualTo(ResultOutcome.IGNORED);
    assertThat(reload(v)).isEqualTo(v);
  }
}
