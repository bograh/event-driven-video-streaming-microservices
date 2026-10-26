package com.bograh.streaming.video.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.bograh.streaming.video.domain.StorageKeys;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.storage.UploadStorage;
import com.bograh.streaming.video.testsupport.ApiClient;
import com.bograh.streaming.video.testsupport.Containers;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.json.JsonMapper;

class UploadCleanupTest extends IntegrationTest {

  @Autowired MockMvc mvc;
  @Autowired JsonMapper json;
  @Autowired VideoRepository repository;
  @Autowired UploadStorage storage;
  @Autowired CircuitBreaker storageCircuitBreaker;
  @Autowired KafkaListenerEndpointRegistry registry;
  ApiClient api;
  String owner;

  @BeforeEach
  void setUp() {
    api = new ApiClient(mvc, json);
    owner = "owner-" + UUID.randomUUID();
  }

  boolean uploadListed(String key, String uploadId) {
    return Containers.s3().listMultipartUploads(r -> r.bucket(Containers.UPLOADS_BUCKET).prefix(key)).uploads()
        .stream().anyMatch(u -> u.uploadId().equals(uploadId));
  }

  @Test
  void deletingAnUnfinishedUploadAbortsIt() throws Exception {
    var created = api.createVideo(owner, 4);
    UUID id = UUID.fromString(created.get("video").get("id").asString());
    api.upload(created, "abcd".getBytes());
    String key = StorageKeys.source(id);
    String uploadId = repository.find(id).orElseThrow().multipartUploadId();
    assertThat(uploadListed(key, uploadId)).isTrue();

    api.send(delete("/videos/{id}", id).header("X-User-Id", owner)).andExpect(status().isNoContent());

    await().atMost(Duration.ofSeconds(30)).until(() -> !uploadListed(key, uploadId));
  }

  @Test
  void deletingAnUploadedVideoDeletesTheSource() throws Exception {
    UUID id = api.uploadedVideo(owner, "some bytes".getBytes());
    assertThat(storage.size(StorageKeys.source(id))).isPresent();

    api.send(delete("/videos/{id}", id).header("X-User-Id", owner)).andExpect(status().isNoContent());

    await().atMost(Duration.ofSeconds(30)).until(() -> storage.size(StorageKeys.source(id)).isEmpty());
  }

  @Test
  void theListenerPausesWhileTheStorageBreakerIsOpen() {
    var container = registry.getListenerContainer("video-upload-cleanup");
    assertThat(container).isNotNull();
    try {
      storageCircuitBreaker.transitionToForcedOpenState();
      await().atMost(Duration.ofSeconds(10)).until(container::isPauseRequested);
    } finally {
      storageCircuitBreaker.transitionToClosedState();
    }
    await().atMost(Duration.ofSeconds(10)).until(() -> !container.isPauseRequested());
  }
}
