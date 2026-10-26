package com.bograh.streaming.video.domain;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class VideoRecordTest {

  static final Instant T0 = Instant.parse("2026-10-26T10:00:00Z");
  static final Instant T1 = T0.plusSeconds(60);

  VideoRecord upload() {
    return VideoRecord.newUpload(UUID.randomUUID(), "u-1", "Title", "", 10, "video/mp4", "up-1", T0);
  }

  @Test
  void newUploadStartsAtVersionOneAwaitingUpload() {
    VideoRecord v = upload();

    assertThat(v.status()).isEqualTo(VideoStatus.AWAITING_UPLOAD);
    assertThat(v.version()).isEqualTo(1);
    assertThat(v.createdAt()).isEqualTo(T0);
    assertThat(v.updatedAt()).isEqualTo(T0);
    assertThat(v.processingStartedAt()).isNull();
  }

  @Test
  void startProcessingBumpsVersionAndRecordsStart() {
    VideoRecord v = upload().startProcessing(T1);

    assertThat(v.status()).isEqualTo(VideoStatus.PROCESSING);
    assertThat(v.version()).isEqualTo(2);
    assertThat(v.updatedAt()).isEqualTo(T1);
    assertThat(v.processingStartedAt()).isEqualTo(T1);
    assertThat(v.createdAt()).isEqualTo(T0);
  }

  @Test
  void readyAfterFailureClearsTheFailure() {
    VideoRecord failed = upload().startProcessing(T0).failed(FailureReason.TIMED_OUT, "slow", T0);

    VideoRecord ready = failed.ready("k/hls/master.m3u8", List.of(new VideoRendition("360p", 640, 360, 800_000)), 9.5, T1);

    assertThat(ready.status()).isEqualTo(VideoStatus.READY);
    assertThat(ready.version()).isEqualTo(4);
    assertThat(ready.failureReason()).isNull();
    assertThat(ready.failureDetail()).isNull();
    assertThat(ready.masterPlaylistKey()).isEqualTo("k/hls/master.m3u8");
    assertThat(ready.durationSeconds()).isEqualTo(9.5);
    assertThat(ready.renditions()).hasSize(1);
  }

  @Test
  void detailsAndThumbnailKeepTheStatus() {
    VideoRecord v = upload().startProcessing(T0);

    VideoRecord changed = v.withDetails("New", "Desc", T1).withThumbnail("id/thumbnails/poster.jpg", T1);

    assertThat(changed.status()).isEqualTo(VideoStatus.PROCESSING);
    assertThat(changed.version()).isEqualTo(4);
    assertThat(changed.title()).isEqualTo("New");
    assertThat(changed.description()).isEqualTo("Desc");
    assertThat(changed.thumbnailKey()).isEqualTo("id/thumbnails/poster.jpg");
  }

  @Test
  void expiredAndDeletedBumpTheVersion() {
    assertThat(upload().expired(T1)).extracting(VideoRecord::status, VideoRecord::version)
        .containsExactly(VideoStatus.EXPIRED, 2L);
    assertThat(upload().deleted(T1)).extracting(VideoRecord::status, VideoRecord::version)
        .containsExactly(VideoStatus.DELETED, 2L);
  }
}
