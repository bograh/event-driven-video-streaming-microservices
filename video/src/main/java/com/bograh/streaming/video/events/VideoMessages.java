package com.bograh.streaming.video.events;

import com.bograh.streaming.contracts.common.v1.Rendition;
import com.bograh.streaming.contracts.video.v1.Video;
import com.bograh.streaming.video.domain.FailureReason;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRendition;
import com.google.protobuf.Timestamp;
import java.time.Instant;
import java.util.List;

/** Maps between the domain and the Protobuf contracts (spec §3.1). */
public final class VideoMessages {

  private static final String STATUS_PREFIX = "VIDEO_STATUS_";
  private static final String REASON_PREFIX = "FAILURE_REASON_";

  private VideoMessages() {}

  /** The full state carried by every Video event and the state topic (ADR-0026, ADR-0060). */
  public static Video toProto(VideoRecord v) {
    Video.Builder b = Video.newBuilder()
        .setVideoId(v.id().toString())
        .setOwnerId(v.ownerId())
        .setTitle(v.title())
        .setDescription(v.description())
        .setStatus(com.bograh.streaming.contracts.video.v1.VideoStatus.valueOf(STATUS_PREFIX + v.status().name()))
        .setVersion(v.version())
        .setCreatedAt(timestamp(v.createdAt()))
        .setUpdatedAt(timestamp(v.updatedAt()))
        .setDurationSeconds(v.durationSeconds() == null ? 0 : v.durationSeconds())
        .setFailureDetail(v.failureDetail() == null ? "" : v.failureDetail());
    if (v.thumbnailKey() != null) b.setThumbnailKey(v.thumbnailKey());
    if (v.masterPlaylistKey() != null) b.setMasterPlaylistKey(v.masterPlaylistKey());
    if (v.failureReason() != null) {
      b.setFailureReason(
          com.bograh.streaming.contracts.common.v1.FailureReason.valueOf(REASON_PREFIX + v.failureReason().name()));
    }
    for (VideoRendition r : v.renditions()) {
      b.addRenditions(Rendition.newBuilder()
          .setName(r.name()).setWidth(r.width()).setHeight(r.height()).setBandwidthBps(r.bandwidthBps()));
    }
    return b.build();
  }

  /** Unspecified or unknown reasons become PROCESSING_ERROR: the video still fails, with a generic reason. */
  public static FailureReason reason(com.bograh.streaming.contracts.common.v1.FailureReason proto) {
    return switch (proto) {
      case FAILURE_REASON_INVALID_INPUT -> FailureReason.INVALID_INPUT;
      case FAILURE_REASON_UNSUPPORTED_FORMAT -> FailureReason.UNSUPPORTED_FORMAT;
      case FAILURE_REASON_ATTEMPTS_EXHAUSTED -> FailureReason.ATTEMPTS_EXHAUSTED;
      case FAILURE_REASON_TIMED_OUT -> FailureReason.TIMED_OUT;
      case FAILURE_REASON_PROCESSING_ERROR, FAILURE_REASON_UNSPECIFIED, UNRECOGNIZED -> FailureReason.PROCESSING_ERROR;
    };
  }

  public static List<VideoRendition> renditions(List<Rendition> renditions) {
    return renditions.stream()
        .map(r -> new VideoRendition(r.getName(), r.getWidth(), r.getHeight(), r.getBandwidthBps()))
        .toList();
  }

  private static Timestamp timestamp(Instant instant) {
    return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build();
  }
}
