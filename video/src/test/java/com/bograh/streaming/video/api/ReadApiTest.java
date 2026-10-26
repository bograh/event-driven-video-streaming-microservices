package com.bograh.streaming.video.api;

import static com.bograh.streaming.video.testsupport.VideoFixtures.now;
import static com.bograh.streaming.video.testsupport.VideoFixtures.video;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.testsupport.ApiClient;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.json.JsonMapper;

class ReadApiTest extends IntegrationTest {

  @Autowired MockMvc mvc;
  @Autowired JsonMapper json;
  @Autowired VideoRepository repository;
  ApiClient api;
  String owner;

  @BeforeEach
  void setUp() {
    api = new ApiClient(mvc, json);
    owner = "owner-" + UUID.randomUUID();
  }

  VideoRecord insert(VideoStatus status, Instant createdAt) {
    VideoRecord v = video(owner, status, createdAt);
    repository.insert(v);
    return v;
  }

  @Test
  void aReadyVideoIsPublic() throws Exception {
    VideoRecord v = insert(VideoStatus.READY, now());

    api.send(get("/videos/{id}", v.id()))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.id").value(v.id().toString()))
        .andExpect(jsonPath("$.status").value("READY"))
        .andExpect(jsonPath("$.renditions[0].name").value("360p"));
  }

  @Test
  void aVideoThatIsNotReadyIsVisibleOnlyToItsOwner() throws Exception {
    VideoRecord v = insert(VideoStatus.PROCESSING, now());

    api.send(get("/videos/{id}", v.id())).andExpect(status().isNotFound());
    api.send(get("/videos/{id}", v.id()).header("X-User-Id", "someone-else")).andExpect(status().isNotFound());
    api.send(get("/videos/{id}", v.id()).header("X-User-Id", owner))
        .andExpect(status().isOk()).andExpect(jsonPath("$.status").value("PROCESSING"));
  }

  @Test
  void aDeletedVideoIsNotFoundEvenForItsOwner() throws Exception {
    VideoRecord v = insert(VideoStatus.DELETED, now());

    api.send(get("/videos/{id}", v.id()).header("X-User-Id", owner)).andExpect(status().isNotFound());
  }

  @Test
  void theCatalogueListsReadyVideosNewestFirstWithACursor() throws Exception {
    Instant base = Instant.parse("2299-01-01T00:00:00Z").plusSeconds(UUID.randomUUID().hashCode() & 0xffff);
    VideoRecord oldest = insert(VideoStatus.READY, base);
    VideoRecord middle = insert(VideoStatus.READY, base.plusSeconds(1));
    VideoRecord newest = insert(VideoStatus.READY, base.plusSeconds(2));
    insert(VideoStatus.PROCESSING, base.plusSeconds(3));

    var first = api.send(get("/videos").param("limit", "2"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.items.length()").value(2))
        .andExpect(jsonPath("$.items[0].id").value(newest.id().toString()))
        .andExpect(jsonPath("$.items[1].id").value(middle.id().toString()));
    String cursor = api.json(first).get("nextCursor").asString();

    api.send(get("/videos").param("limit", "1").param("cursor", cursor))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.items[0].id").value(oldest.id().toString()));
  }

  @Test
  void theCatalogueValidatesLimitAndCursor() throws Exception {
    api.send(get("/videos").param("limit", "51")).andExpect(status().isBadRequest());
    api.send(get("/videos").param("limit", "0")).andExpect(status().isBadRequest());
    api.send(get("/videos").param("cursor", "garbage!")).andExpect(status().isBadRequest());
    api.send(get("/videos")).andExpect(status().isOk());
  }

  @Test
  void myVideosListsEveryStateExceptDeletedAndEndsWithoutACursor() throws Exception {
    Instant t = now();
    VideoRecord awaiting = insert(VideoStatus.AWAITING_UPLOAD, t);
    VideoRecord failed = insert(VideoStatus.FAILED, t.plusMillis(1));
    insert(VideoStatus.DELETED, t.plusMillis(2));

    api.send(get("/me/videos").header("X-User-Id", owner))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.items.length()").value(2))
        .andExpect(jsonPath("$.items[0].id").value(failed.id().toString()))
        .andExpect(jsonPath("$.items[1].id").value(awaiting.id().toString()))
        .andExpect(jsonPath("$.nextCursor").doesNotExist());
  }

  @Test
  void myVideosNeedsAUser() throws Exception {
    api.send(get("/me/videos")).andExpect(status().isUnauthorized());
  }

  @Test
  void playbackIsTheMediaRouteForReadyVideosOnly() throws Exception {
    VideoRecord ready = insert(VideoStatus.READY, now());
    VideoRecord processing = insert(VideoStatus.PROCESSING, now());

    api.send(get("/videos/{id}/playback", ready.id()))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.url").value("/media/" + ready.id() + "/hls/master.m3u8"));
    api.send(get("/videos/{id}/playback", processing.id())).andExpect(status().isNotFound());
    api.send(get("/videos/{id}/playback", UUID.randomUUID())).andExpect(status().isNotFound());
  }
}
