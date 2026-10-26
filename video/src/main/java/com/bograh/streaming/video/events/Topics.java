package com.bograh.streaming.video.events;

/** Topics Video produces and consumes, and its consumer groups (spec §3.2). */
public final class Topics {

  private Topics() {}

  public static final String VIDEO_UPLOADED = "video.video-uploaded.v1";
  public static final String VIDEO_READY = "video.video-ready.v1";
  public static final String VIDEO_PROCESSING_FAILED = "video.video-processing-failed.v1";
  public static final String VIDEO_DETAILS_CHANGED = "video.video-details-changed.v1";
  public static final String VIDEO_DELETED = "video.video-deleted.v1";
  /** Compacted; value is a bare Video, a null value means deleted (ADR-0065). */
  public static final String VIDEO_STATE = "video.video-state.v1";

  public static final String TRANSCODING_COMPLETED = "media-processing.transcoding-completed.v1";
  public static final String TRANSCODING_FAILED = "media-processing.transcoding-failed.v1";
  public static final String THUMBNAIL_GENERATED = "media-processing.thumbnail-generated.v1";
  public static final String THUMBNAIL_FAILED = "media-processing.thumbnail-failed.v1";

  /** Consumes the four media-processing result topics. */
  public static final String RESULTS_GROUP = "video";
  /** Consumes Video's own VideoDeleted to remove the raw upload (ADR-0102). */
  public static final String UPLOAD_CLEANUP_GROUP = "video-upload-cleanup";
}
