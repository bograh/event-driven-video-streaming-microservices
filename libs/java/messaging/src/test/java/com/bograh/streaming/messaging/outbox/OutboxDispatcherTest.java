package com.bograh.streaming.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThatCode;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;

class OutboxDispatcherTest {

  @Test
  void fullQueueNeverBlocksOrThrows() throws Exception {
    CountDownLatch release = new CountDownLatch(1);
    OutboxRelay blockingRelay = new OutboxRelay(null, null, null, null) {
      @Override public int relay(java.util.Collection<Long> ids) {
        try { release.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        return 0;
      }
    };
    OutboxDispatcher dispatcher = new OutboxDispatcher(blockingRelay, 1, 1);
    dispatcher.start();
    try {
      assertThatCode(() -> {
        for (long i = 0; i < 10; i++) dispatcher.dispatch(List.of(i)); // 1 running + 1 queued + 8 rejected
      }).doesNotThrowAnyException();
    } finally {
      release.countDown();
      dispatcher.stop();
    }
  }
}
