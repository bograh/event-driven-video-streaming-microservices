package com.bograh.streaming.messaging.outbox;

import com.bograh.streaming.messaging.MessagingProperties;
import com.bograh.streaming.messaging.support.PeriodicTask;
import java.time.Clock;
import java.time.Duration;

/** Deletes sent rows older than the retention period, in batches (ADR-0084). */
public class OutboxPurger extends PeriodicTask {
  private static final int BATCH = 1000;

  public OutboxPurger(OutboxRepository repository, MessagingProperties.Outbox config, Clock clock) {
    super("outbox-purger", config.purgeInterval(), Duration.ofMinutes(1), () -> {
      while (repository.purgeSentBefore(clock.instant().minus(config.retention()), BATCH) == BATCH) { }
    });
  }
}
