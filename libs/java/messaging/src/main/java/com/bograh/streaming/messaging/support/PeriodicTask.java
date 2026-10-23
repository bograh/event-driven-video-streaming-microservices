package com.bograh.streaming.messaging.support;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/** Runs an action at a fixed delay on its own daemon thread while the application runs. */
public class PeriodicTask implements SmartLifecycle {

  private static final Logger log = LoggerFactory.getLogger(PeriodicTask.class);

  private final String name;
  private final Duration interval;
  private final Duration initialDelay;
  private final Runnable action;
  private volatile ScheduledExecutorService scheduler;

  /** First run happens one {@code interval} after start. */
  public PeriodicTask(String name, Duration interval, Runnable action) {
    this(name, interval, interval, action);
  }

  public PeriodicTask(String name, Duration interval, Duration initialDelay, Runnable action) {
    this.name = name;
    this.interval = interval;
    this.initialDelay = initialDelay;
    this.action = action;
  }

  @Override
  public void start() {
    scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
      Thread t = new Thread(r, name);
      t.setDaemon(true);
      return t;
    });
    scheduler.scheduleWithFixedDelay(() -> {
      try {
        action.run();
      } catch (RuntimeException e) {
        log.warn("{} failed; will retry next interval", name, e);
      }
    }, initialDelay.toMillis(), interval.toMillis(), TimeUnit.MILLISECONDS);
  }

  @Override
  public void stop() {
    ScheduledExecutorService s = scheduler;
    scheduler = null;
    if (s != null) s.shutdownNow();
  }

  @Override
  public boolean isRunning() {
    return scheduler != null;
  }
}
