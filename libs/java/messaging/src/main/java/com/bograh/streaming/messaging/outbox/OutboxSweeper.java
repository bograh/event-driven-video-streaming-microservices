package com.bograh.streaming.messaging.outbox;

import com.bograh.streaming.messaging.MessagingProperties;
import com.bograh.streaming.messaging.support.PeriodicTask;

/** Backstop that publishes rows the immediate dispatch missed (ADR-0034, ADR-0081). */
public class OutboxSweeper extends PeriodicTask {
  public OutboxSweeper(OutboxRelay relay, MessagingProperties.Outbox config) {
    super("outbox-sweeper", config.sweepInterval(), () -> {
      // Drain: keep sweeping while full batches come back.
      while (relay.sweep(config.gracePeriod(), config.batchSize()) == config.batchSize()) { }
    });
  }
}
