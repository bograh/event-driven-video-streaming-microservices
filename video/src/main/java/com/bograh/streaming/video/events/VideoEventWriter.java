package com.bograh.streaming.video.events;

import com.bograh.streaming.contracts.video.v1.Video;
import com.bograh.streaming.contracts.video.v1.VideoDeleted;
import com.bograh.streaming.contracts.video.v1.VideoDetailsChanged;
import com.bograh.streaming.contracts.video.v1.VideoProcessingFailed;
import com.bograh.streaming.contracts.video.v1.VideoReady;
import com.bograh.streaming.contracts.video.v1.VideoUploaded;
import com.bograh.streaming.messaging.outbox.Outbox;
import com.bograh.streaming.video.domain.StorageKeys;
import com.bograh.streaming.video.domain.VideoRecord;
import org.springframework.stereotype.Component;

/**
 * Writes Video's events and its state record to the outbox. Call inside the transaction that wrote the
 * row (ADR-0034); every change also writes the full state to the compacted state topic (ADR-0065).
 */
@Component
public class VideoEventWriter {

  private final Outbox outbox;

  public VideoEventWriter(Outbox outbox) {
    this.outbox = outbox;
  }

  /** A new upload: no consumer reacts to it, so only the state is written. */
  public void created(VideoRecord video) {
    state(video, VideoMessages.toProto(video));
  }

  public void uploaded(VideoRecord video) {
    Video state = VideoMessages.toProto(video);
    outbox.append(Topics.VIDEO_UPLOADED, key(video),
        VideoUploaded.newBuilder().setVideo(state).setSourceKey(StorageKeys.source(video.id())).build());
    state(video, state);
  }

  public void ready(VideoRecord video) {
    Video state = VideoMessages.toProto(video);
    outbox.append(Topics.VIDEO_READY, key(video), VideoReady.newBuilder().setVideo(state).build());
    state(video, state);
  }

  public void processingFailed(VideoRecord video) {
    Video state = VideoMessages.toProto(video);
    outbox.append(Topics.VIDEO_PROCESSING_FAILED, key(video), VideoProcessingFailed.newBuilder().setVideo(state).build());
    state(video, state);
  }

  public void detailsChanged(VideoRecord video) {
    Video state = VideoMessages.toProto(video);
    outbox.append(Topics.VIDEO_DETAILS_CHANGED, key(video), VideoDetailsChanged.newBuilder().setVideo(state).build());
    state(video, state);
  }

  /** VideoDeleted carries the final state; the state topic gets a tombstone (ADR-0065). */
  public void deleted(VideoRecord video) {
    outbox.append(Topics.VIDEO_DELETED, key(video),
        VideoDeleted.newBuilder().setVideo(VideoMessages.toProto(video)).build());
    outbox.appendTombstone(Topics.VIDEO_STATE, key(video));
  }

  /** Expiry: no consumer reacts to it (spec §4.6), so only the state is written. */
  public void expired(VideoRecord video) {
    state(video, VideoMessages.toProto(video));
  }

  private void state(VideoRecord video, Video state) {
    outbox.append(Topics.VIDEO_STATE, key(video), state);
  }

  private static String key(VideoRecord video) {
    return video.id().toString();
  }
}
