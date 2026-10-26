package com.bograh.streaming.video;

import static com.bograh.streaming.video.testsupport.KafkaTestSupport.awaitRecords;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.bograh.streaming.messaging.headers.EventHeaders;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.testsupport.ApiClient;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.json.JsonMapper;

/** ADR-0068: the trace of an HTTP request continues through the outbox into Kafka. */
class TracePropagationTest extends IntegrationTest {

  static final String TRACE_ID = "0af7651916cd43dd8448eb211c80319c";

  @Autowired MockMvc mvc;
  @Autowired JsonMapper json;

  @Test
  void anIncomingTraceparentReachesTheOutboxRecord() throws Exception {
    ApiClient api = new ApiClient(mvc, json);
    var result = api.send(post("/videos").header("X-User-Id", "tracer")
            .header("traceparent", "00-" + TRACE_ID + "-b7ad6b7169203331-01")
            .contentType(MediaType.APPLICATION_JSON)
            .content("{\"title\":\"t\",\"sizeBytes\":1,\"contentType\":\"video/mp4\"}"))
        .andExpect(status().isCreated());
    String id = api.json(result).get("video").get("id").asString();

    var record = awaitRecords(Topics.VIDEO_STATE, id, 1).get(0);
    var traceparent = record.headers().lastHeader(EventHeaders.TRACEPARENT);
    assertThat(traceparent).as("traceparent header").isNotNull();
    assertThat(new String(traceparent.value(), UTF_8)).contains(TRACE_ID);
  }
}
