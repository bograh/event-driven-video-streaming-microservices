package com.bograh.streaming.video.sweeper;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static com.bograh.streaming.video.testsupport.VideoFixtures.now;
import static com.bograh.streaming.video.testsupport.VideoFixtures.video;
import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.contracts.video.v1.VideoProcessingFailed;
import com.bograh.streaming.video.domain.FailureReason;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class WatchdogTest extends IntegrationTest {

  @Autowired Watchdog watchdog;
  @Autowired VideoRepository repository;

  VideoRecord processingFor(Duration age) {
    VideoRecord v = video("owner-" + UUID.randomUUID(), VideoStatus.PROCESSING, now().minus(age));
    repository.insert(v);
    return v;
  }

  @Test
  void failsVideosProcessingForMoreThanTwoHoursWithTimedOut() throws Exception {
    VideoRecord stuck = processingFor(Duration.ofHours(3));
    VideoRecord recent = processingFor(Duration.ofMinutes(30));

    assertThat(watchdog.sweep()).isGreaterThanOrEqualTo(1);

    VideoRecord failed = repository.find(stuck.id()).orElseThrow();
    assertThat(failed.status()).isEqualTo(VideoStatus.FAILED);
    assertThat(failed.failureReason()).isEqualTo(FailureReason.TIMED_OUT);
    assertThat(failed.version()).isEqualTo(2);
    assertThat(VideoProcessingFailed.parseFrom(
        awaitRecords(Topics.VIDEO_PROCESSING_FAILED, stuck.id().toString(), 1).get(0).value()).getVideo()
        .getFailureReason().name()).isEqualTo("FAILURE_REASON_TIMED_OUT");
    assertThat(repository.find(recent.id()).orElseThrow().status()).isEqualTo(VideoStatus.PROCESSING);
  }

  @Test
  void drainsMoreThanOneBatch() {
    List<VideoRecord> stuck = new ArrayList<>();
    for (int i = 0; i < 101; i++) stuck.add(processingFor(Duration.ofHours(5)));

    assertThat(watchdog.sweep()).isGreaterThanOrEqualTo(101);

    assertThat(stuck).allSatisfy(v ->
        assertThat(repository.find(v.id()).orElseThrow().status()).isEqualTo(VideoStatus.FAILED));
  }
}
