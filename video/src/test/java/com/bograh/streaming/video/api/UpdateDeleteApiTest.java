package com.bograh.streaming.video.api;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static com.bograh.streaming.video.testsupport.KafkaTestSupport.recordsNow;
import static com.bograh.streaming.video.testsupport.VideoFixtures.now;
import static com.bograh.streaming.video.testsupport.VideoFixtures.video;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.bograh.streaming.contracts.video.v1.Video;
import com.bograh.streaming.contracts.video.v1.VideoDeleted;
import com.bograh.streaming.contracts.video.v1.VideoDetailsChanged;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.testsupport.ApiClient;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import tools.jackson.databind.json.JsonMapper;

class UpdateDeleteApiTest extends IntegrationTest {

  @Autowired MockMvc mvc;
  @Autowired JdbcClient jdbc;
  @Autowired JsonMapper json;
  @Autowired VideoRepository repository;
  ApiClient api;
  String owner;

  @BeforeEach
  void setUp() {
    api = new ApiClient(mvc, json);
    owner = "owner-" + UUID.randomUUID();
  }

  VideoRecord insert(VideoStatus status) {
    VideoRecord v = video(owner, status, now());
    repository.insert(v);
    return v;
  }

  ResultActions patchAs(String user, UUID id, Map<String, Object> body) {
    return api.send(patch("/videos/{id}", id).header("X-User-Id", user)
        .contentType(MediaType.APPLICATION_JSON).content(json.writeValueAsString(body)));
  }

  @Test
  void patchChangesDetailsBumpsTheVersionAndPublishes() throws Exception {
    VideoRecord v = insert(VideoStatus.READY);

    patchAs(owner, v.id(), Map.of("title", "New title"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.title").value("New title"))
        .andExpect(jsonPath("$.description").value(""))
        .andExpect(jsonPath("$.version").value(2));

    String key = v.id().toString();
    VideoDetailsChanged event = VideoDetailsChanged.parseFrom(awaitRecords(Topics.VIDEO_DETAILS_CHANGED, key, 1).get(0).value());
    assertThat(event.getVideo().getTitle()).isEqualTo("New title");
    assertThat(Video.parseFrom(awaitRecords(Topics.VIDEO_STATE, key, 1).get(0).value()).getVersion()).isEqualTo(2);
  }

  @Test
  void patchWithNoChangeKeepsTheVersionAndPublishesNothing() throws Exception {
    VideoRecord v = insert(VideoStatus.READY);

    patchAs(owner, v.id(), Map.of("title", v.title())).andExpect(status().isOk()).andExpect(jsonPath("$.version").value(1));

    // Nothing reached the outbox, so nothing can be published later either.
    assertThat(jdbc.sql("select count(*) from outbox_events where message_key = ?")
        .param(v.id().toString()).query(Long.class).single()).isZero();
  }

  @Test
  void patchIsRejectedForExpiredAndDeletedVideos() throws Exception {
    patchAs(owner, insert(VideoStatus.EXPIRED).id(), Map.of("title", "x")).andExpect(status().isConflict());
    patchAs(owner, insert(VideoStatus.DELETED).id(), Map.of("title", "x")).andExpect(status().isConflict());
  }

  @Test
  void patchValidatesAndChecksOwnership() throws Exception {
    VideoRecord v = insert(VideoStatus.READY);

    patchAs(owner, v.id(), Map.of("title", " ")).andExpect(status().isBadRequest());
    patchAs(owner, v.id(), Map.of("description", "d".repeat(5001))).andExpect(status().isBadRequest());
    patchAs("someone-else", v.id(), Map.of("title", "x")).andExpect(status().isNotFound());
    api.send(patch("/videos/{id}", v.id()).contentType(MediaType.APPLICATION_JSON).content("{}"))
        .andExpect(status().isUnauthorized());
  }

  @Test
  void deleteTombstonesTheVideoAndIsIdempotent() throws Exception {
    VideoRecord v = insert(VideoStatus.READY);
    String key = v.id().toString();

    api.send(delete("/videos/{id}", v.id()).header("X-User-Id", owner)).andExpect(status().isNoContent());
    api.send(delete("/videos/{id}", v.id()).header("X-User-Id", owner)).andExpect(status().isNoContent());

    VideoRecord stored = repository.find(v.id()).orElseThrow();
    assertThat(stored.status()).isEqualTo(VideoStatus.DELETED);
    assertThat(stored.version()).isEqualTo(2);
    VideoDeleted event = VideoDeleted.parseFrom(awaitRecords(Topics.VIDEO_DELETED, key, 1).get(0).value());
    assertThat(event.getVideo().getVersion()).isEqualTo(2);
    assertThat(awaitRecords(Topics.VIDEO_STATE, key, 1).get(0).value()).isNull();
    assertThat(recordsNow(Topics.VIDEO_DELETED, key)).hasSize(1);
    api.send(get("/videos/{id}", v.id())).andExpect(status().isNotFound());
  }

  @Test
  void deleteChecksOwnershipAndNeedsAUser() throws Exception {
    VideoRecord v = insert(VideoStatus.READY);

    api.send(delete("/videos/{id}", v.id()).header("X-User-Id", "someone-else")).andExpect(status().isNotFound());
    api.send(delete("/videos/{id}", v.id())).andExpect(status().isUnauthorized());
    assertThat(repository.find(v.id()).orElseThrow().status()).isEqualTo(VideoStatus.READY);
  }

  @Test
  void completingTheUploadOfADeletedVideoIsAConflict() throws Exception {
    var created = api.createVideo(owner, 4);
    String id = created.get("video").get("id").asString();
    var parts = api.upload(created, "abcd".getBytes());
    api.send(delete("/videos/{id}", id).header("X-User-Id", owner)).andExpect(status().isNoContent());

    api.complete(owner, id, parts).andExpect(status().isConflict());
  }
}
