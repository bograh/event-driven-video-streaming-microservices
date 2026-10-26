package com.bograh.streaming.video.api;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static com.bograh.streaming.video.testsupport.KafkaTestSupport.recordsNow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.bograh.streaming.contracts.video.v1.Video;
import com.bograh.streaming.contracts.video.v1.VideoUploaded;
import com.bograh.streaming.video.domain.StorageKeys;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.testsupport.ApiClient;
import com.bograh.streaming.video.testsupport.Containers;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class UploadApiTest extends IntegrationTest {

  static final byte[] SOURCE = "pretend this is an mp4".getBytes();

  @Autowired MockMvc mvc;
  @Autowired JsonMapper json;
  @Autowired VideoRepository repository;
  ApiClient api;
  String user;

  @BeforeEach
  void setUp() {
    api = new ApiClient(mvc, json);
    user = "user-" + UUID.randomUUID();
  }

  VideoRecord stored(String id) {
    return repository.find(UUID.fromString(id)).orElseThrow();
  }

  @Test
  void createReturnsTheVideoAndPresignedPartsAndWritesTheState() throws Exception {
    var result = api.create(user, Map.of("title", "Holiday", "description", "Beach", "sizeBytes", 10,
        "contentType", "video/mp4"));

    result.andExpect(status().isCreated())
        .andExpect(header().string("Location", org.hamcrest.Matchers.startsWith("/videos/")))
        .andExpect(jsonPath("$.video.status").value("AWAITING_UPLOAD"))
        .andExpect(jsonPath("$.video.version").value(1))
        .andExpect(jsonPath("$.video.ownerId").value(user))
        .andExpect(jsonPath("$.video.title").value("Holiday"))
        .andExpect(jsonPath("$.upload.partSizeBytes").value(64 * 1024 * 1024))
        .andExpect(jsonPath("$.upload.parts.length()").value(1))
        .andExpect(jsonPath("$.upload.parts[0].partNumber").value(1));
    JsonNode body = api.json(result);
    String id = body.get("video").get("id").asString();
    assertThat(body.get("upload").get("parts").get(0).get("url").asString())
        .startsWith(Containers.s3Endpoint() + "/uploads/" + id + "/source");
    assertThat(Duration.between(Instant.now(), Instant.parse(body.get("upload").get("expiresAt").asString())))
        .isBetween(Duration.ofMinutes(59), Duration.ofMinutes(61));
    assertThat(stored(id).multipartUploadId()).isNotBlank();
    Video state = Video.parseFrom(awaitRecords(Topics.VIDEO_STATE, id, 1).get(0).value());
    assertThat(state.getStatus().name()).isEqualTo("VIDEO_STATUS_AWAITING_UPLOAD");
  }

  @Test
  void createWithoutAUserIs401ProblemDetail() throws Exception {
    api.send(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post("/videos")
            .contentType(MediaType.APPLICATION_JSON)
            .content("{\"title\":\"t\",\"sizeBytes\":1,\"contentType\":\"video/mp4\"}"))
        .andExpect(status().isUnauthorized())
        .andExpect(header().string("Content-Type", MediaType.APPLICATION_PROBLEM_JSON_VALUE))
        .andExpect(jsonPath("$.status").value(401));
  }

  @Test
  void createValidatesTheRequest() throws Exception {
    api.create(user, Map.of("title", " ", "sizeBytes", 1, "contentType", "video/mp4")).andExpect(status().isBadRequest());
    api.create(user, Map.of("title", "x".repeat(201), "sizeBytes", 1, "contentType", "video/mp4")).andExpect(status().isBadRequest());
    api.create(user, Map.of("title", "t", "description", "d".repeat(5001), "sizeBytes", 1, "contentType", "video/mp4"))
        .andExpect(status().isBadRequest());
    api.create(user, Map.of("title", "t", "sizeBytes", 0, "contentType", "video/mp4")).andExpect(status().isBadRequest());
    api.create(user, Map.of("title", "t", "sizeBytes", 1, "contentType", "image/png")).andExpect(status().isBadRequest());
    api.create(user, Map.of("title", "t", "sizeBytes", 2L * 1024 * 1024 * 1024 + 1, "contentType", "video/mp4"))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("at most")));
  }

  @Test
  void completingMovesToProcessingAndPublishesVideoUploaded() throws Exception {
    JsonNode created = api.createVideo(user, SOURCE.length);
    String id = created.get("video").get("id").asString();

    api.complete(user, id, api.upload(created, SOURCE))
        .andExpect(status().isAccepted())
        .andExpect(jsonPath("$.status").value("PROCESSING"))
        .andExpect(jsonPath("$.version").value(2));

    VideoRecord stored = stored(id);
    assertThat(stored.status()).isEqualTo(VideoStatus.PROCESSING);
    assertThat(stored.processingStartedAt()).isNotNull();
    VideoUploaded event = VideoUploaded.parseFrom(awaitRecords(Topics.VIDEO_UPLOADED, id, 1).get(0).value());
    assertThat(event.getSourceKey()).isEqualTo(id + "/source");
    assertThat(event.getVideo().getVersion()).isEqualTo(2);
    assertThat(Video.parseFrom(awaitRecords(Topics.VIDEO_STATE, id, 2).get(1).value()).getVersion()).isEqualTo(2);
  }

  @Test
  void completingAgainInProcessingIs202WithoutAChange() throws Exception {
    JsonNode created = api.createVideo(user, SOURCE.length);
    String id = created.get("video").get("id").asString();
    List<Map<String, Object>> parts = api.upload(created, SOURCE);
    api.complete(user, id, parts).andExpect(status().isAccepted());
    awaitRecords(Topics.VIDEO_UPLOADED, id, 1);

    api.complete(user, id, parts).andExpect(status().isAccepted()).andExpect(jsonPath("$.version").value(2));

    assertThat(recordsNow(Topics.VIDEO_UPLOADED, id)).hasSize(1);
  }

  @Test
  void completingWithTheWrongSizeIs422AndKeepsAwaitingUpload() throws Exception {
    JsonNode created = api.createVideo(user, SOURCE.length + 5);
    String id = created.get("video").get("id").asString();

    api.complete(user, id, api.upload(created, SOURCE))
        .andExpect(status().isUnprocessableContent())
        .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("bytes")));

    assertThat(stored(id).status()).isEqualTo(VideoStatus.AWAITING_UPLOAD);
  }

  @Test
  void completingWithABadEtagIs422() throws Exception {
    JsonNode created = api.createVideo(user, SOURCE.length);
    String id = created.get("video").get("id").asString();
    api.upload(created, SOURCE);

    api.complete(user, id, List.of(Map.of("partNumber", 1, "etag", "\"bogus\"")))
        .andExpect(status().isUnprocessableContent());
  }

  @Test
  void completingAnUploadThatS3AlreadyCompletedRecovers() throws Exception {
    // Simulates a crash after S3 completed the upload but before the transaction committed.
    JsonNode created = api.createVideo(user, SOURCE.length);
    String id = created.get("video").get("id").asString();
    List<Map<String, Object>> parts = api.upload(created, SOURCE);
    String uploadId = stored(id).multipartUploadId();
    Containers.s3().completeMultipartUpload(r -> r.bucket(Containers.UPLOADS_BUCKET)
        .key(StorageKeys.source(UUID.fromString(id))).uploadId(uploadId)
        .multipartUpload(m -> m.parts(p -> p.partNumber(1).eTag((String) parts.get(0).get("etag")))));

    api.complete(user, id, parts).andExpect(status().isAccepted()).andExpect(jsonPath("$.status").value("PROCESSING"));
  }

  @Test
  void anotherUserCannotCompleteTheUpload() throws Exception {
    JsonNode created = api.createVideo(user, SOURCE.length);
    String id = created.get("video").get("id").asString();

    api.complete("someone-else", id, api.upload(created, SOURCE)).andExpect(status().isNotFound());
    api.complete(user, UUID.randomUUID().toString(), List.of(Map.of("partNumber", 1, "etag", "x")))
        .andExpect(status().isNotFound());
  }

  @Test
  void completeValidatesTheParts() throws Exception {
    api.complete(user, UUID.randomUUID().toString(), List.of()).andExpect(status().isBadRequest());
  }
}
