package com.bograh.streaming.video.sweeper;

import com.bograh.streaming.video.config.VideoProperties;
import com.bograh.streaming.video.domain.FailureReason;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.events.VideoEventWriter;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Fails videos stuck in PROCESSING (ADR-0044, ADR-0095). A transcoding result arriving later still makes
 * the video READY.
 */
@Component
public class Watchdog {

  private final VideoRepository repository;
  private final VideoEventWriter events;
  private final VideoProperties.Watchdog settings;
  private final TransactionTemplate tx;
  private final Clock clock;

  public Watchdog(VideoRepository repository, VideoEventWriter events, VideoProperties props,
      TransactionTemplate tx, Clock clock) {
    this.repository = repository;
    this.events = events;
    this.settings = props.watchdog();
    this.tx = tx;
    this.clock = clock;
  }

  /** Returns how many videos were failed. */
  public int sweep() {
    int total = 0;
    while (true) {
      int failed = tx.execute(status -> failBatch());
      total += failed;
      if (failed < settings.batchSize()) return total;
    }
  }

  private int failBatch() {
    Instant now = clock.instant();
    List<VideoRecord> stuck = repository.claimStuck(now.minus(settings.threshold()), settings.batchSize());
    for (VideoRecord video : stuck) {
      VideoRecord failed = video.failed(FailureReason.TIMED_OUT,
          "No transcoding result within " + settings.threshold(), now);
      repository.update(failed);
      events.processingFailed(failed);
    }
    return stuck.size();
  }
}
