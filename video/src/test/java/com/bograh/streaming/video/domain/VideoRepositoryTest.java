package com.bograh.streaming.video.domain;

import static com.bograh.streaming.video.testsupport.VideoFixtures.now;
import static com.bograh.streaming.video.testsupport.VideoFixtures.video;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.video.testsupport.IntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;

class VideoRepositoryTest extends IntegrationTest {

  @Autowired VideoRepository repository;
  @Autowired TransactionTemplate tx;

  static String owner() {
    return "owner-" + UUID.randomUUID();
  }

  @Test
  void insertsAndFindsEveryColumn() {
    Instant t = now();
    VideoRecord v = video(owner(), VideoStatus.READY, t)
        .failed(FailureReason.TIMED_OUT, "late", t)
        .ready("k/hls/master.m3u8", List.of(new VideoRendition("720p", 1280, 720, 2_800_000)), 12.25, t)
        .withThumbnail("k/thumbnails/poster.jpg", t);

    repository.insert(v);

    assertThat(repository.find(v.id())).contains(v);
  }

  @Test
  void findMissingIsEmpty() {
    assertThat(repository.find(UUID.randomUUID())).isEmpty();
  }

  @Test
  void updateRequiresThePreviousVersion() {
    VideoRecord v = video(owner(), VideoStatus.AWAITING_UPLOAD, now());
    repository.insert(v);

    VideoRecord processing = v.startProcessing(now());
    tx.executeWithoutResult(s -> repository.update(processing));
    assertThat(repository.find(v.id())).contains(processing);

    // Writing a copy based on the stale row (version 1 -> 2 again) must fail.
    assertThatThrownBy(() -> tx.executeWithoutResult(s -> repository.update(v.expired(now()))))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void listReadyIsNewestFirstWithKeysetPaging() {
    // Far-future timestamps keep these ahead of READY rows written by other tests.
    Instant base = Instant.parse("2199-01-01T00:00:00Z").plusSeconds(UUID.randomUUID().hashCode() & 0xffff);
    VideoRecord oldest = video(owner(), VideoStatus.READY, base);
    VideoRecord tieA = video(owner(), VideoStatus.READY, base.plusSeconds(1));
    VideoRecord tieB = video(owner(), VideoStatus.READY, base.plusSeconds(1));
    VideoRecord processing = video(owner(), VideoStatus.PROCESSING, base.plusSeconds(2));
    List.of(oldest, tieA, tieB, processing).forEach(repository::insert);
    VideoRecord higherTie = tieA.id().toString().compareTo(tieB.id().toString()) > 0 ? tieA : tieB;
    VideoRecord lowerTie = higherTie == tieA ? tieB : tieA;

    List<VideoRecord> page = repository.listReady(new PageCursor(base.plusSeconds(3), new UUID(0, 0)), 2);
    assertThat(page).extracting(VideoRecord::id).containsExactly(higherTie.id(), lowerTie.id());

    List<VideoRecord> next = repository.listReady(PageCursor.of(page.get(1)), 1);
    assertThat(next).extracting(VideoRecord::id).containsExactly(oldest.id());
  }

  @Test
  void listByOwnerExcludesDeletedAndOtherOwners() {
    String me = owner();
    Instant t = now();
    VideoRecord a = video(me, VideoStatus.AWAITING_UPLOAD, t);
    VideoRecord b = video(me, VideoStatus.FAILED, t.plusMillis(1));
    VideoRecord deleted = video(me, VideoStatus.DELETED, t.plusMillis(2));
    VideoRecord other = video(owner(), VideoStatus.READY, t.plusMillis(3));
    List.of(a, b, deleted, other).forEach(repository::insert);

    assertThat(repository.listByOwner(me, null, 10)).extracting(VideoRecord::id).containsExactly(b.id(), a.id());
    assertThat(repository.listByOwner(me, PageCursor.of(b), 10)).extracting(VideoRecord::id).containsExactly(a.id());
  }

  @Test
  void claimOrphansReturnsOnlyOldAwaitingUploads() {
    Instant t = now();
    VideoRecord old = video(owner(), VideoStatus.AWAITING_UPLOAD, t.minus(Duration.ofHours(25)));
    VideoRecord fresh = video(owner(), VideoStatus.AWAITING_UPLOAD, t.minus(Duration.ofHours(1)));
    VideoRecord oldButReady = video(owner(), VideoStatus.READY, t.minus(Duration.ofHours(25)));
    List.of(old, fresh, oldButReady).forEach(repository::insert);

    List<VideoRecord> claimed = tx.execute(s -> repository.claimOrphans(t.minus(Duration.ofHours(24)), 1000));

    assertThat(claimed).extracting(VideoRecord::id).contains(old.id()).doesNotContain(fresh.id(), oldButReady.id());
  }

  @Test
  void claimStuckReturnsOnlyLongProcessing() {
    Instant t = now();
    VideoRecord stuck = video(owner(), VideoStatus.PROCESSING, t.minus(Duration.ofHours(3)));
    VideoRecord recent = video(owner(), VideoStatus.PROCESSING, t.minus(Duration.ofMinutes(5)));
    List.of(stuck, recent).forEach(repository::insert);

    List<VideoRecord> claimed = tx.execute(s -> repository.claimStuck(t.minus(Duration.ofHours(2)), 1000));

    assertThat(claimed).extracting(VideoRecord::id).contains(stuck.id()).doesNotContain(recent.id());
  }

  @Test
  void claimSkipsRowsLockedByAnotherTransaction() throws Exception {
    Instant t = now();
    VideoRecord locked = video(owner(), VideoStatus.AWAITING_UPLOAD, t.minus(Duration.ofHours(30)));
    repository.insert(locked);
    CountDownLatch held = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CompletableFuture<Void> holder = CompletableFuture.runAsync(() -> tx.executeWithoutResult(s -> {
      repository.lock(locked.id());
      held.countDown();
      try {
        release.await(10, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }));
    try {
      assertThat(held.await(10, TimeUnit.SECONDS)).isTrue();

      List<VideoRecord> claimed = tx.execute(s -> repository.claimOrphans(t.minus(Duration.ofHours(24)), 1000));

      assertThat(claimed).extracting(VideoRecord::id).doesNotContain(locked.id());
    } finally {
      release.countDown();
      holder.get(10, TimeUnit.SECONDS);
    }
  }
}
