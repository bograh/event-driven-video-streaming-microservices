package com.bograh.streaming.video.events;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.consumer.DeadLetterTopics;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class TopicsManifestTest {

  static Set<String> manifest() throws Exception {
    return Files.readAllLines(Path.of("../deploy/compose/kafka/topics.conf")).stream()
        .map(String::strip)
        .filter(line -> !line.isEmpty() && !line.startsWith("#"))
        .map(line -> line.split("\\s+")[0])
        .collect(Collectors.toSet());
  }

  @Test
  void everyTopicVideoUsesIsProvisioned() throws Exception {
    Set<String> topics = manifest();

    assertThat(topics).contains(Topics.VIDEO_UPLOADED, Topics.VIDEO_READY, Topics.VIDEO_PROCESSING_FAILED,
        Topics.VIDEO_DETAILS_CHANGED, Topics.VIDEO_DELETED, Topics.VIDEO_STATE);
    for (String consumed : List.of(Topics.TRANSCODING_COMPLETED, Topics.TRANSCODING_FAILED,
        Topics.THUMBNAIL_GENERATED, Topics.THUMBNAIL_FAILED)) {
      assertThat(topics).contains(consumed,
          DeadLetterTopics.dlt(consumed, Topics.RESULTS_GROUP),
          DeadLetterTopics.redrive(consumed, Topics.RESULTS_GROUP));
    }
    assertThat(topics).contains(
        DeadLetterTopics.dlt(Topics.VIDEO_DELETED, Topics.UPLOAD_CLEANUP_GROUP),
        DeadLetterTopics.redrive(Topics.VIDEO_DELETED, Topics.UPLOAD_CLEANUP_GROUP));
  }
}
