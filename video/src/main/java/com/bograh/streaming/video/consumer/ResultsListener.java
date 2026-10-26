package com.bograh.streaming.video.consumer;

import com.bograh.streaming.contracts.mediaprocessing.v1.ThumbnailFailed;
import com.bograh.streaming.contracts.mediaprocessing.v1.ThumbnailGenerated;
import com.bograh.streaming.contracts.mediaprocessing.v1.TranscodingCompleted;
import com.bograh.streaming.contracts.mediaprocessing.v1.TranscodingFailed;
import com.bograh.streaming.messaging.consumer.DeadLetterTopics;
import com.bograh.streaming.messaging.consumer.PermanentEventException;
import com.bograh.streaming.messaging.headers.EventMetadata;
import com.bograh.streaming.video.events.Topics;
import com.google.protobuf.InvalidProtocolBufferException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Group {@code video}: the four result topics and their redrive topics (ADR-0056). Failures are retried
 * and then dead-lettered by the library's error handler; parse failures are permanent.
 */
@Component
class ResultsListener {

  private static final String REDRIVE = "." + Topics.RESULTS_GROUP + ".redrive";

  private final ResultHandler handler;

  ResultsListener(ResultHandler handler) {
    this.handler = handler;
  }

  @KafkaListener(id = "video-results", groupId = Topics.RESULTS_GROUP, topics = {
      Topics.TRANSCODING_COMPLETED, Topics.TRANSCODING_FAILED, Topics.THUMBNAIL_GENERATED, Topics.THUMBNAIL_FAILED,
      Topics.TRANSCODING_COMPLETED + REDRIVE, Topics.TRANSCODING_FAILED + REDRIVE,
      Topics.THUMBNAIL_GENERATED + REDRIVE, Topics.THUMBNAIL_FAILED + REDRIVE})
  void onResult(ConsumerRecord<String, byte[]> record) {
    EventMetadata metadata = EventMetadata.from(record);
    String topic = DeadLetterTopics.originalTopic(record.topic(), Topics.RESULTS_GROUP);
    if (record.value() == null) {
      throw new PermanentEventException("Unexpected null value on " + record.topic());
    }
    try {
      switch (topic) {
        case Topics.TRANSCODING_COMPLETED ->
            handler.transcodingCompleted(metadata.eventId(), TranscodingCompleted.parseFrom(record.value()));
        case Topics.TRANSCODING_FAILED ->
            handler.transcodingFailed(metadata.eventId(), TranscodingFailed.parseFrom(record.value()));
        case Topics.THUMBNAIL_GENERATED ->
            handler.thumbnailGenerated(metadata.eventId(), ThumbnailGenerated.parseFrom(record.value()));
        case Topics.THUMBNAIL_FAILED -> handler.thumbnailFailed(ThumbnailFailed.parseFrom(record.value()));
        default -> throw new PermanentEventException("Unexpected topic " + record.topic());
      }
    } catch (InvalidProtocolBufferException e) {
      throw new PermanentEventException("Unparseable payload on " + record.topic(), e);
    }
  }
}
