package com.bograh.streaming.video.consumer;

import com.bograh.streaming.contracts.mediaprocessing.v1.ThumbnailFailed;
import com.bograh.streaming.contracts.mediaprocessing.v1.ThumbnailGenerated;
import com.bograh.streaming.contracts.mediaprocessing.v1.TranscodingCompleted;
import com.bograh.streaming.contracts.mediaprocessing.v1.TranscodingFailed;
import com.bograh.streaming.messaging.consumer.PermanentEventException;
import com.bograh.streaming.messaging.inbox.Inbox;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.Topics;
import com.bograh.streaming.video.events.VideoEventWriter;
import com.bograh.streaming.video.events.VideoMessages;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.util.Optional;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Fans Media Processing's results back into the lifecycle (spec §4.5). */
@Service
public class ResultHandler {

  private static final Logger log = LoggerFactory.getLogger(ResultHandler.class);

  private final Inbox inbox;
  private final VideoRepository repository;
  private final VideoEventWriter events;
  private final MeterRegistry meters;
  private final Clock clock;

  public ResultHandler(Inbox inbox, VideoRepository repository, VideoEventWriter events, MeterRegistry meters,
      Clock clock) {
    this.inbox = inbox;
    this.repository = repository;
    this.events = events;
    this.meters = meters;
    this.clock = clock;
  }

  /** Accepted in PROCESSING or FAILED: a late success replaces a failure (ADR-0044). */
  @Transactional
  public ResultOutcome transcodingCompleted(UUID eventId, TranscodingCompleted event) {
    if (!inbox.firstDelivery(Topics.RESULTS_GROUP, eventId)) return ResultOutcome.DUPLICATE;
    Optional<VideoRecord> found = repository.lock(videoId(event.getVideoId()));
    String name = "TranscodingCompleted";
    if (found.isEmpty()) return reject(name, event.getVideoId(), null, event.getVideoVersion());
    VideoRecord video = found.get();
    if (video.status() != VideoStatus.PROCESSING && video.status() != VideoStatus.FAILED) {
      return reject(name, event.getVideoId(), video.status(), event.getVideoVersion());
    }
    VideoRecord ready = video.ready(event.getMasterPlaylistKey(), VideoMessages.renditions(event.getRenditionsList()),
        event.getDurationSeconds(), clock.instant());
    repository.update(ready);
    events.ready(ready);
    return ResultOutcome.APPLIED;
  }

  /** Accepted in PROCESSING only. */
  @Transactional
  public ResultOutcome transcodingFailed(UUID eventId, TranscodingFailed event) {
    if (!inbox.firstDelivery(Topics.RESULTS_GROUP, eventId)) return ResultOutcome.DUPLICATE;
    Optional<VideoRecord> found = repository.lock(videoId(event.getVideoId()));
    String name = "TranscodingFailed";
    if (found.isEmpty()) return reject(name, event.getVideoId(), null, event.getVideoVersion());
    VideoRecord video = found.get();
    if (video.status() != VideoStatus.PROCESSING) {
      return reject(name, event.getVideoId(), video.status(), event.getVideoVersion());
    }
    VideoRecord failed = video.failed(VideoMessages.reason(event.getReason()), event.getDetail(), clock.instant());
    repository.update(failed);
    events.processingFailed(failed);
    return ResultOutcome.APPLIED;
  }

  /** Recorded in PROCESSING, READY or FAILED; otherwise ignored (ADR-0050). */
  @Transactional
  public ResultOutcome thumbnailGenerated(UUID eventId, ThumbnailGenerated event) {
    if (!inbox.firstDelivery(Topics.RESULTS_GROUP, eventId)) return ResultOutcome.DUPLICATE;
    Optional<VideoRecord> found = repository.lock(videoId(event.getVideoId()));
    if (found.isEmpty()
        || !(found.get().status() == VideoStatus.PROCESSING || found.get().status() == VideoStatus.READY
            || found.get().status() == VideoStatus.FAILED)) {
      log.info("Ignoring ThumbnailGenerated for video {} (version {}) in state {}", event.getVideoId(),
          event.getVideoVersion(), found.map(v -> v.status().name()).orElse("UNKNOWN"));
      return ResultOutcome.IGNORED;
    }
    VideoRecord withThumbnail = found.get().withThumbnail(event.getThumbnailKey(), clock.instant());
    repository.update(withThumbnail);
    events.detailsChanged(withThumbnail);
    return ResultOutcome.APPLIED;
  }

  /** A missing thumbnail never changes the lifecycle (ADR-0050). */
  public ResultOutcome thumbnailFailed(ThumbnailFailed event) {
    log.warn("Thumbnail failed for video {} (version {}): {} {}", event.getVideoId(), event.getVideoVersion(),
        event.getReason(), event.getDetail());
    return ResultOutcome.IGNORED;
  }

  private ResultOutcome reject(String event, String videoId, @Nullable VideoStatus status, long videoVersion) {
    String state = status == null ? "UNKNOWN" : status.name();
    log.warn("Rejected {} for video {} (version {}) in state {}", event, videoId, videoVersion, state);
    meters.counter("video.results.rejected", "event", event, "status", state).increment();
    return ResultOutcome.REJECTED;
  }

  private static UUID videoId(String raw) {
    try {
      return UUID.fromString(raw);
    } catch (IllegalArgumentException e) {
      throw new PermanentEventException("Invalid video_id '" + raw + "'", e);
    }
  }
}
