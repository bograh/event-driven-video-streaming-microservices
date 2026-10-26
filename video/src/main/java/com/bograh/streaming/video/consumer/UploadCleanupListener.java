package com.bograh.streaming.video.consumer;

import com.bograh.streaming.contracts.video.v1.VideoDeleted;
import com.bograh.streaming.messaging.consumer.PermanentEventException;
import com.bograh.streaming.messaging.headers.EventMetadata;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.storage.UploadCleaner;
import com.google.protobuf.InvalidProtocolBufferException;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Video removes its own raw upload by consuming its own VideoDeleted (ADR-0102). */
@Component
class UploadCleanupListener {

  static final String LISTENER_ID = "video-upload-cleanup";

  private final VideoRepository repository;
  private final UploadCleaner cleaner;

  UploadCleanupListener(VideoRepository repository, UploadCleaner cleaner) {
    this.repository = repository;
    this.cleaner = cleaner;
  }

  @KafkaListener(id = LISTENER_ID, groupId = Topics.UPLOAD_CLEANUP_GROUP, topics = {
      Topics.VIDEO_DELETED, Topics.VIDEO_DELETED + "." + Topics.UPLOAD_CLEANUP_GROUP + ".redrive"})
  void onVideoDeleted(ConsumerRecord<String, byte[]> record) {
    EventMetadata.from(record); // malformed headers are permanent
    if (record.value() == null) {
      throw new PermanentEventException("Unexpected null value on " + record.topic());
    }
    UUID id;
    try {
      id = UUID.fromString(VideoDeleted.parseFrom(record.value()).getVideo().getVideoId());
    } catch (InvalidProtocolBufferException | IllegalArgumentException e) {
      throw new PermanentEventException("Unparseable VideoDeleted on " + record.topic(), e);
    }
    // The row is kept as a tombstone, so the multipart upload id is still known.
    cleaner.clean(id, repository.find(id).map(VideoRecord::multipartUploadId).orElse(null));
  }
}
