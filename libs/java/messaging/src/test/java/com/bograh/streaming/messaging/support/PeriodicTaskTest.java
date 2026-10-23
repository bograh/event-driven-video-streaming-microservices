package com.bograh.streaming.messaging.support;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class PeriodicTaskTest {

  @Test
  void firstRunWaitsForTheInitialDelay() throws Exception {
    AtomicInteger runs = new AtomicInteger();
    var task = new PeriodicTask("t", Duration.ofMillis(50), Duration.ofMillis(600), runs::incrementAndGet);
    task.start();
    try {
      Thread.sleep(300);
      assertThat(runs.get()).isZero();
      long deadline = System.currentTimeMillis() + 5000;
      while (runs.get() == 0 && System.currentTimeMillis() < deadline) Thread.sleep(20);
      assertThat(runs.get()).isGreaterThanOrEqualTo(1);
    } finally {
      task.stop();
    }
  }

  @Test
  void anActionThatThrowsIsRescheduled() throws Exception {
    AtomicInteger runs = new AtomicInteger();
    var task = new PeriodicTask("t", Duration.ofMillis(20), Duration.ofMillis(20), () -> {
      runs.incrementAndGet();
      throw new IllegalStateException("boom");
    });
    task.start();
    try {
      long deadline = System.currentTimeMillis() + 5000;
      while (runs.get() < 3 && System.currentTimeMillis() < deadline) Thread.sleep(20);
      assertThat(runs.get()).isGreaterThanOrEqualTo(3);
    } finally {
      task.stop();
    }
  }
}
