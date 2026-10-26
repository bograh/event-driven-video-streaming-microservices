package com.bograh.streaming.video.api;

import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRendition;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

public record VideoResponse(
    UUID id,
    String ownerId,
    String title,
    String description,
    String status,
    long version,
    Instant createdAt,
    Instant updatedAt,
    @Nullable String thumbnailKey,
    List<VideoRendition> renditions,
    @Nullable Double durationSeconds,
    @Nullable String failureReason,
    @Nullable String failureDetail) {

  public static VideoResponse from(VideoRecord v) {
    return new VideoResponse(v.id(), v.ownerId(), v.title(), v.description(), v.status().name(), v.version(),
        v.createdAt(), v.updatedAt(), v.thumbnailKey(), v.renditions(), v.durationSeconds(),
        v.failureReason() == null ? null : v.failureReason().name(), v.failureDetail());
  }
}
