package com.bograh.streaming.video.testsupport;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Drives the API like a client: create, upload the parts to S3, complete. */
public final class ApiClient {

  private final MockMvc mvc;
  private final JsonMapper json;

  public ApiClient(MockMvc mvc, JsonMapper json) {
    this.mvc = mvc;
    this.json = json;
  }

  public ResultActions send(MockHttpServletRequestBuilder request) {
    try {
      return mvc.perform(request);
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  public JsonNode json(ResultActions result) {
    try {
      return json.readTree(result.andReturn().getResponse().getContentAsString());
    } catch (java.io.UnsupportedEncodingException e) {
      throw new IllegalStateException(e);
    }
  }

  public ResultActions create(String userId, Map<String, Object> body) {
    return send(post("/videos").header("X-User-Id", userId)
        .contentType(MediaType.APPLICATION_JSON).content(json.writeValueAsString(body)));
  }

  public JsonNode createVideo(String userId, long sizeBytes) {
    ResultActions result = create(userId, Map.of("title", "My video", "sizeBytes", sizeBytes, "contentType", "video/mp4"));
    expect(result, 201);
    return json(result);
  }

  /** Splits the bytes by the returned part size and PUTs each part to its URL. */
  public List<Map<String, Object>> upload(JsonNode created, byte[] bytes) {
    int partSize = (int) Math.min(Integer.MAX_VALUE, created.get("upload").get("partSizeBytes").asLong());
    List<Map<String, Object>> parts = new ArrayList<>();
    for (JsonNode part : created.get("upload").get("parts")) {
      int n = part.get("partNumber").asInt();
      int from = (n - 1) * partSize;
      byte[] chunk = Arrays.copyOfRange(bytes, Math.min(from, bytes.length), Math.min(from + partSize, bytes.length));
      parts.add(Map.of("partNumber", n, "etag", Uploads.put(part.get("url").asString(), chunk)));
    }
    return parts;
  }

  public ResultActions complete(String userId, String videoId, List<Map<String, Object>> parts) {
    return send(post("/videos/{id}/complete-upload", videoId).header("X-User-Id", userId)
        .contentType(MediaType.APPLICATION_JSON).content(json.writeValueAsString(Map.of("parts", parts))));
  }

  /** A video in PROCESSING whose source holds {@code bytes}. */
  public UUID uploadedVideo(String userId, byte[] bytes) {
    JsonNode created = createVideo(userId, bytes.length);
    String id = created.get("video").get("id").asString();
    expect(complete(userId, id, upload(created, bytes)), 202);
    return UUID.fromString(id);
  }

  private static void expect(ResultActions result, int code) {
    try {
      result.andExpect(status().is(code));
    } catch (Exception e) {
      throw new IllegalStateException(e);
    } catch (AssertionError e) {
      throw new AssertionError(e.getMessage() + ": " + bodyOf(result), e);
    }
  }

  private static String bodyOf(ResultActions result) {
    try {
      return result.andReturn().getResponse().getContentAsString();
    } catch (java.io.UnsupportedEncodingException e) {
      return "<unreadable>";
    }
  }
}
