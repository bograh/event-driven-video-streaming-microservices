package com.bograh.streaming.messaging.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class DeadLetterTopicsTest {

  @Test
  void namesFollowAdr0055And0056() {
    assertThat(DeadLetterTopics.dlt("video.video-uploaded.v1", "transcoder"))
        .isEqualTo("video.video-uploaded.v1.transcoder.dlt");
    assertThat(DeadLetterTopics.redrive("video.video-uploaded.v1", "transcoder"))
        .isEqualTo("video.video-uploaded.v1.transcoder.redrive");
  }

  @Test
  void redriveTopicMapsBackToOriginal() {
    assertThat(DeadLetterTopics.originalTopic("video.video-uploaded.v1.transcoder.redrive", "transcoder"))
        .isEqualTo("video.video-uploaded.v1");
  }

  @Test
  void otherTopicsAreUnchanged() {
    assertThat(DeadLetterTopics.originalTopic("video.video-uploaded.v1", "transcoder"))
        .isEqualTo("video.video-uploaded.v1");
    // A redrive topic of a different group is not this group's redrive topic.
    assertThat(DeadLetterTopics.originalTopic("video.video-uploaded.v1.thumbnailer.redrive", "transcoder"))
        .isEqualTo("video.video-uploaded.v1.thumbnailer.redrive");
  }
}
