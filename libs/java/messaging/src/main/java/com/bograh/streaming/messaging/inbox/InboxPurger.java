package com.bograh.streaming.messaging.inbox;

import com.bograh.streaming.messaging.MessagingProperties;
import com.bograh.streaming.messaging.support.PeriodicTask;
import java.time.Clock;
import java.time.Duration;

/** Deletes inbox entries older than the retention period, which must exceed DLT retention (ADR-0085). */
public class InboxPurger extends PeriodicTask {
  private static final int BATCH = 1000;

  public InboxPurger(Inbox inbox, MessagingProperties.Inbox config, Clock clock) {
    super("inbox-purger", config.purgeInterval(), Duration.ofMinutes(1), () -> {
      while (inbox.purgeBefore(clock.instant().minus(config.retention()), BATCH) == BATCH) { }
    });
  }
}
