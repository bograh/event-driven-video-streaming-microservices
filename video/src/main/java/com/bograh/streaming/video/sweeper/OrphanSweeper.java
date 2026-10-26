package com.bograh.streaming.video.sweeper;

import com.bograh.streaming.video.config.VideoProperties;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.events.VideoEventWriter;
import com.bograh.streaming.video.storage.UploadCleaner;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Expires uploads that never completed (ADR-0007, ADR-0101): AWAITING_UPLOAD older than 24 h becomes
 * EXPIRED, after its multipart upload is aborted and any object deleted. Only the state is written.
 */
@Component
public class OrphanSweeper {

  private static final Logger log = LoggerFactory.getLogger(OrphanSweeper.class);

  private final VideoRepository repository;
  private final UploadCleaner cleaner;
  private final VideoEventWriter events;
  private final VideoProperties.Orphans settings;
  private final TransactionTemplate tx;
  private final Clock clock;

  public OrphanSweeper(VideoRepository repository, UploadCleaner cleaner, VideoEventWriter events,
      VideoProperties props, TransactionTemplate tx, Clock clock) {
    this.repository = repository;
    this.cleaner = cleaner;
    this.events = events;
    this.settings = props.orphans();
    this.tx = tx;
    this.clock = clock;
  }

  /** Returns how many videos were expired. */
  public int sweep() {
    int total = 0;
    while (true) {
      Batch batch = tx.execute(status -> expireBatch());
      total += batch.expired();
      if (batch.claimed() < settings.batchSize() || batch.expired() < batch.claimed()) {
        return total;
      }
    }
  }

  private Batch expireBatch() {
    Instant now = clock.instant();
    List<VideoRecord> claimed = repository.claimOrphans(now.minus(settings.expireAfter()), settings.batchSize());
    int expired = 0;
    for (VideoRecord video : claimed) {
      try {
        cleaner.clean(video.id(), video.multipartUploadId());
      } catch (RuntimeException e) {
        log.warn("Could not clean up the upload of video {}; will retry on the next run", video.id(), e);
        continue;
      }
      VideoRecord expiredVideo = video.expired(now);
      repository.update(expiredVideo);
      events.expired(expiredVideo);
      expired++;
    }
    return new Batch(claimed.size(), expired);
  }

  private record Batch(int claimed, int expired) {}
}
