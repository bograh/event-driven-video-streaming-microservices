package com.bograh.streaming.video.sweeper;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.contracts.video.v1.Video;
import com.bograh.streaming.video.domain.StorageKeys;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.testsupport.ApiClient;
import com.bograh.streaming.video.testsupport.Containers;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.json.JsonMapper;

class OrphanSweeperTest extends IntegrationTest {

  @Autowired OrphanSweeper sweeper;
  @Autowired VideoRepository repository;
  @Autowired JdbcClient jdbc;
  @Autowired MockMvc mvc;
  @Autowired JsonMapper json;
  @Autowired CircuitBreaker storageCircuitBreaker;
  ApiClient api;
  String owner;

  @BeforeEach
  void setUp() {
    api = new ApiClient(mvc, json);
    owner = "owner-" + UUID.randomUUID();
  }

  /** A real AWAITING_UPLOAD video with a started multipart upload, backdated by {@code age}. */
  UUID awaitingUpload(Duration age) {
    UUID id = UUID.fromString(api.createVideo(owner, 4).get("video").get("id").asString());
    jdbc.sql("update videos set created_at = :t where id = :id")
        .param("t", Instant.now().minus(age).atOffset(ZoneOffset.UTC)).param("id", id).update();
    return id;
  }

  boolean uploadListed(UUID id, String uploadId) {
    return Containers.s3().listMultipartUploads(r -> r.bucket(Containers.UPLOADS_BUCKET).prefix(StorageKeys.source(id)))
        .uploads().stream().anyMatch(u -> u.uploadId().equals(uploadId));
  }

  @Test
  void expiresOldAwaitingUploadsAbortsTheirUploadAndWritesTheState() throws Exception {
    UUID old = awaitingUpload(Duration.ofHours(25));
    UUID fresh = awaitingUpload(Duration.ofHours(1));
    String uploadId = repository.find(old).orElseThrow().multipartUploadId();

    assertThat(sweeper.sweep()).isGreaterThanOrEqualTo(1);

    VideoRecord expired = repository.find(old).orElseThrow();
    assertThat(expired.status()).isEqualTo(VideoStatus.EXPIRED);
    assertThat(expired.version()).isEqualTo(2);
    assertThat(uploadListed(old, uploadId)).isFalse();
    assertThat(Video.parseFrom(awaitRecords(Topics.VIDEO_STATE, old.toString(), 2).get(1).value()).getStatus().name())
        .isEqualTo("VIDEO_STATUS_EXPIRED");
    assertThat(repository.find(fresh).orElseThrow().status()).isEqualTo(VideoStatus.AWAITING_UPLOAD);
  }

  @Test
  void aVideoWhoseCleanupFailsStaysForTheNextRun() {
    UUID old = awaitingUpload(Duration.ofHours(30));
    try {
      storageCircuitBreaker.transitionToForcedOpenState();

      sweeper.sweep();

      assertThat(repository.find(old).orElseThrow().status()).isEqualTo(VideoStatus.AWAITING_UPLOAD);
    } finally {
      storageCircuitBreaker.transitionToClosedState();
    }

    sweeper.sweep();

    assertThat(repository.find(old).orElseThrow().status()).isEqualTo(VideoStatus.EXPIRED);
  }
}
