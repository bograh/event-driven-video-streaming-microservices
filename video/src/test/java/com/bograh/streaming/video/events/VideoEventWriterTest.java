package com.bograh.streaming.video.events;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static com.bograh.streaming.video.testsupport.VideoFixtures.now;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.contracts.video.v1.Video;
import com.bograh.streaming.contracts.video.v1.VideoDeleted;
import com.bograh.streaming.contracts.video.v1.VideoDetailsChanged;
import com.bograh.streaming.contracts.video.v1.VideoProcessingFailed;
import com.bograh.streaming.contracts.video.v1.VideoReady;
import com.bograh.streaming.contracts.video.v1.VideoUploaded;
import com.bograh.streaming.messaging.headers.EventHeaders;
import com.bograh.streaming.video.domain.FailureReason;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRendition;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;

class VideoEventWriterTest extends IntegrationTest {

  @Autowired VideoEventWriter events;
  @Autowired TransactionTemplate tx;

  static VideoRecord processing() {
    return VideoRecord.newUpload(UUID.randomUUID(), "u-1", "T", "", 10, "video/mp4", "up", now()).startProcessing(now());
  }

  void write(Consumer<VideoEventWriter> action) {
    tx.executeWithoutResult(s -> action.accept(events));
  }

  static String eventType(ConsumerRecord<String, byte[]> r) {
    var h = r.headers().lastHeader(EventHeaders.EVENT_TYPE);
    return h == null ? null : new String(h.value(), UTF_8);
  }

  static Video state(VideoRecord v, int nth) throws Exception {
    var records = awaitRecords(Topics.VIDEO_STATE, v.id().toString(), nth);
    return Video.parseFrom(records.get(nth - 1).value());
  }

  @Test
  void createdWritesOnlyTheState() throws Exception {
    VideoRecord v = VideoRecord.newUpload(UUID.randomUUID(), "u-1", "T", "", 10, "video/mp4", "up", now());

    write(w -> w.created(v));

    assertThat(state(v, 1).getVersion()).isEqualTo(1);
  }

  @Test
  void uploadedWritesVideoUploadedWithTheSourceKeyAndTheState() throws Exception {
    VideoRecord v = processing();

    write(w -> w.uploaded(v));

    var record = awaitRecords(Topics.VIDEO_UPLOADED, v.id().toString(), 1).get(0);
    assertThat(eventType(record)).isEqualTo("streaming.video.v1.VideoUploaded");
    VideoUploaded event = VideoUploaded.parseFrom(record.value());
    assertThat(event.getSourceKey()).isEqualTo(v.id() + "/source");
    assertThat(event.getVideo()).isEqualTo(VideoMessages.toProto(v));
    assertThat(state(v, 1)).isEqualTo(VideoMessages.toProto(v));
  }

  @Test
  void readyFailedAndDetailsChangedEachWriteTheirEventAndTheState() throws Exception {
    VideoRecord ready = processing().ready("k/hls/master.m3u8", List.of(new VideoRendition("360p", 640, 360, 1)), 1.0, now());
    VideoRecord failed = processing().failed(FailureReason.INVALID_INPUT, "not a video", now());
    VideoRecord changed = processing().withDetails("New", "D", now());

    write(w -> {
      w.ready(ready);
      w.processingFailed(failed);
      w.detailsChanged(changed);
    });

    assertThat(VideoReady.parseFrom(awaitRecords(Topics.VIDEO_READY, ready.id().toString(), 1).get(0).value()).getVideo())
        .isEqualTo(VideoMessages.toProto(ready));
    assertThat(VideoProcessingFailed.parseFrom(
        awaitRecords(Topics.VIDEO_PROCESSING_FAILED, failed.id().toString(), 1).get(0).value()).getVideo())
        .isEqualTo(VideoMessages.toProto(failed));
    assertThat(VideoDetailsChanged.parseFrom(
        awaitRecords(Topics.VIDEO_DETAILS_CHANGED, changed.id().toString(), 1).get(0).value()).getVideo())
        .isEqualTo(VideoMessages.toProto(changed));
    assertThat(state(ready, 1).getStatus().name()).isEqualTo("VIDEO_STATUS_READY");
    assertThat(state(failed, 1).getStatus().name()).isEqualTo("VIDEO_STATUS_FAILED");
    assertThat(state(changed, 1).getTitle()).isEqualTo("New");
  }

  @Test
  void deletedWritesVideoDeletedAndAStateTombstone() throws Exception {
    VideoRecord v = processing().deleted(now());

    write(w -> w.deleted(v));

    assertThat(VideoDeleted.parseFrom(awaitRecords(Topics.VIDEO_DELETED, v.id().toString(), 1).get(0).value())
        .getVideo().getStatus().name()).isEqualTo("VIDEO_STATUS_DELETED");
    var tombstone = awaitRecords(Topics.VIDEO_STATE, v.id().toString(), 1).get(0);
    assertThat(tombstone.value()).isNull();
    assertThat(tombstone.headers().lastHeader(EventHeaders.EVENT_TYPE)).isNull();
  }

  @Test
  void expiredWritesOnlyTheState() throws Exception {
    VideoRecord v = VideoRecord.newUpload(UUID.randomUUID(), "u-1", "T", "", 10, "video/mp4", "up", now()).expired(now());

    write(w -> w.expired(v));

    assertThat(state(v, 1).getStatus().name()).isEqualTo("VIDEO_STATUS_EXPIRED");
  }

  @Test
  void writingOutsideATransactionFails() {
    assertThatThrownBy(() -> events.uploaded(processing())).isInstanceOf(IllegalStateException.class);
  }
}
