package com.bograh.streaming.messaging.consumer;

/** Per-consumer-group dead-letter and redrive topic names (ADR-0055, ADR-0056). */
public final class DeadLetterTopics {

  private DeadLetterTopics() {}

  public static String dlt(String topic, String group) {
    return topic + "." + group + ".dlt";
  }

  public static String redrive(String topic, String group) {
    return topic + "." + group + ".redrive";
  }

  /** For a record read from this group's redrive topic, the topic it originally came from. */
  public static String originalTopic(String topic, String group) {
    String suffix = "." + group + ".redrive";
    return topic.endsWith(suffix) ? topic.substring(0, topic.length() - suffix.length()) : topic;
  }
}
