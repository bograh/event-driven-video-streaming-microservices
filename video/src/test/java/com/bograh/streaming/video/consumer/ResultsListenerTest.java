package com.bograh.streaming.video.consumer;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static com.bograh.streaming.video.testsupport.KafkaTestSupport.publish;
import static com.bograh.streaming.video.testsupport.KafkaTestSupport.publishRaw;
import static com.bograh.streaming.video.testsupport.VideoFixtures.now;
import static com.bograh.streaming.video.testsupport.VideoFixtures.video;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.bograh.streaming.contracts.mediaprocessing.v1.ThumbnailGenerated;
import com.bograh.streaming.contracts.mediaprocessing.v1.TranscodingCompleted;
import com.bograh.streaming.messaging.consumer.DeadLetterHeaders;
import com.bograh.streaming.messaging.consumer.DeadLetterTopics;
import com.bograh.streaming.messaging.consumer.PermanentEventException;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;

class ResultsListenerTest extends IntegrationTest {

  @Autowired VideoRepository repository;
  @Autowired KafkaTemplate<String, byte[]> messagingKafkaTemplate;

  VideoRecord insertProcessing() {
    VideoRecord v = video("owner-" + UUID.randomUUID(), VideoStatus.PROCESSING, now());
    repository.insert(v);
    return v;
  }

  @Test
  void aTranscodingCompletedEventMakesTheVideoReady() {
    VideoRecord v = insertProcessing();

    publish(messagingKafkaTemplate, Topics.TRANSCODING_COMPLETED, v.id().toString(),
        TranscodingCompleted.newBuilder().setVideoId(v.id().toString()).setVideoVersion(1)
            .setMasterPlaylistKey(v.id() + "/hls/master.m3u8").setDurationSeconds(3).build());

    await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
        assertThat(repository.find(v.id()).orElseThrow().status()).isEqualTo(VideoStatus.READY));
  }

  @Test
  void aRedrivenThumbnailGeneratedIsProcessed() {
    VideoRecord v = insertProcessing();

    publish(messagingKafkaTemplate, DeadLetterTopics.redrive(Topics.THUMBNAIL_GENERATED, Topics.RESULTS_GROUP),
        v.id().toString(), ThumbnailGenerated.newBuilder().setVideoId(v.id().toString()).setVideoVersion(1)
            .setThumbnailKey(v.id() + "/thumbnails/poster.jpg").build());

    await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
        assertThat(repository.find(v.id()).orElseThrow().thumbnailKey()).isEqualTo(v.id() + "/thumbnails/poster.jpg"));
  }

  @Test
  void anUnparseablePayloadGoesStraightToTheGroupDlt() {
    String key = UUID.randomUUID().toString();

    publishRaw(messagingKafkaTemplate, Topics.TRANSCODING_COMPLETED, key, new byte[] {(byte) 0xff, 0x01},
        "streaming.mediaprocessing.v1.TranscodingCompleted");

    var dlt = awaitRecords(DeadLetterTopics.dlt(Topics.TRANSCODING_COMPLETED, Topics.RESULTS_GROUP), key, 1).get(0);
    assertThat(new String(dlt.headers().lastHeader(DeadLetterHeaders.ERROR_CLASS).value(), UTF_8))
        .isEqualTo(PermanentEventException.class.getName());
    assertThat(new String(dlt.headers().lastHeader(DeadLetterHeaders.ATTEMPTS).value(), UTF_8)).isEqualTo("1");
  }
}
