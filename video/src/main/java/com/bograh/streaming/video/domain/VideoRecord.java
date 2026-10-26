package com.bograh.streaming.video.domain;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/**
 * A row of the videos table. Every transition returns a copy with the version bumped (ADR-0034); the
 * caller checks whether the transition is allowed.
 */
public record VideoRecord(
    UUID id,
    String ownerId,
    String title,
    String description,
    VideoStatus status,
    long version,
    long sourceSizeBytes,
    String contentType,
    @Nullable String multipartUploadId,
    @Nullable String thumbnailKey,
    @Nullable String masterPlaylistKey,
    List<VideoRendition> renditions,
    @Nullable Double durationSeconds,
    @Nullable FailureReason failureReason,
    @Nullable String failureDetail,
    Instant createdAt,
    Instant updatedAt,
    @Nullable Instant processingStartedAt) {

  public VideoRecord {
    renditions = List.copyOf(renditions);
  }

  public static VideoRecord newUpload(UUID id, String ownerId, String title, String description,
      long sourceSizeBytes, String contentType, String multipartUploadId, Instant now) {
    return new VideoRecord(id, ownerId, title, description, VideoStatus.AWAITING_UPLOAD, 1, sourceSizeBytes,
        contentType, multipartUploadId, null, null, List.of(), null, null, null, now, now, null);
  }

  public VideoRecord startProcessing(Instant now) {
    return new VideoRecord(id, ownerId, title, description, VideoStatus.PROCESSING, version + 1, sourceSizeBytes,
        contentType, multipartUploadId, thumbnailKey, masterPlaylistKey, renditions, durationSeconds,
        failureReason, failureDetail, createdAt, now, now);
  }

  /** Clears any failure: a late success replaces it (ADR-0044). */
  public VideoRecord ready(String masterPlaylistKey, List<VideoRendition> renditions, double durationSeconds,
      Instant now) {
    return new VideoRecord(id, ownerId, title, description, VideoStatus.READY, version + 1, sourceSizeBytes,
        contentType, multipartUploadId, thumbnailKey, masterPlaylistKey, renditions, durationSeconds,
        null, null, createdAt, now, processingStartedAt);
  }

  public VideoRecord failed(FailureReason reason, String detail, Instant now) {
    return new VideoRecord(id, ownerId, title, description, VideoStatus.FAILED, version + 1, sourceSizeBytes,
        contentType, multipartUploadId, thumbnailKey, masterPlaylistKey, renditions, durationSeconds,
        reason, detail, createdAt, now, processingStartedAt);
  }

  public VideoRecord withDetails(String title, String description, Instant now) {
    return new VideoRecord(id, ownerId, title, description, status, version + 1, sourceSizeBytes,
        contentType, multipartUploadId, thumbnailKey, masterPlaylistKey, renditions, durationSeconds,
        failureReason, failureDetail, createdAt, now, processingStartedAt);
  }

  public VideoRecord withThumbnail(String thumbnailKey, Instant now) {
    return new VideoRecord(id, ownerId, title, description, status, version + 1, sourceSizeBytes,
        contentType, multipartUploadId, thumbnailKey, masterPlaylistKey, renditions, durationSeconds,
        failureReason, failureDetail, createdAt, now, processingStartedAt);
  }

  public VideoRecord expired(Instant now) {
    return withStatus(VideoStatus.EXPIRED, now);
  }

  public VideoRecord deleted(Instant now) {
    return withStatus(VideoStatus.DELETED, now);
  }

  private VideoRecord withStatus(VideoStatus newStatus, Instant now) {
    return new VideoRecord(id, ownerId, title, description, newStatus, version + 1, sourceSizeBytes,
        contentType, multipartUploadId, thumbnailKey, masterPlaylistKey, renditions, durationSeconds,
        failureReason, failureDetail, createdAt, now, processingStartedAt);
  }
}
