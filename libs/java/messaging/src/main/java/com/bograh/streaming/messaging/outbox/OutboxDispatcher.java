package com.bograh.streaming.messaging.outbox;

import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/** Publishes freshly committed outbox rows on a small bounded pool (ADR-0082). */
public class OutboxDispatcher implements SmartLifecycle {

  private static final Logger log = LoggerFactory.getLogger(OutboxDispatcher.class);

  private final OutboxRelay relay;
  private final int threads;
  private final int queueCapacity;
  private volatile ThreadPoolExecutor executor;

  public OutboxDispatcher(OutboxRelay relay, int threads, int queueCapacity) {
    this.relay = relay;
    this.threads = threads;
    this.queueCapacity = queueCapacity;
  }

  public void dispatch(List<Long> ids) {
    ThreadPoolExecutor ex = executor;
    if (ex == null || ids.isEmpty()) return;
    try {
      ex.execute(() -> {
        try {
          relay.relay(ids);
        } catch (RuntimeException e) {
          log.warn("Immediate publish of outbox rows {} failed; the sweeper will retry", ids, e);
        }
      });
    } catch (RejectedExecutionException e) {
      log.debug("Dispatcher saturated; outbox rows {} left for the sweeper", ids);
    }
  }

  @Override
  public void start() {
    if (executor != null) return;
    AtomicInteger n = new AtomicInteger();
    executor = new ThreadPoolExecutor(threads, threads, 0L, TimeUnit.MILLISECONDS,
        new ArrayBlockingQueue<>(queueCapacity),
        r -> {
          Thread t = new Thread(r, "outbox-dispatch-" + n.incrementAndGet());
          t.setDaemon(true);
          return t;
        },
        new ThreadPoolExecutor.AbortPolicy());
  }

  @Override
  public void stop() {
    ThreadPoolExecutor ex = executor;
    executor = null;
    if (ex != null) {
      ex.shutdown();
      try {
        ex.awaitTermination(10, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  @Override
  public boolean isRunning() {
    return executor != null;
  }
}
