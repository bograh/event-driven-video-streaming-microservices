package com.bograh.streaming.video.testsupport;

import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRendition;
import com.bograh.streaming.video.domain.VideoStatus;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

/** Builds rows in a given state for tests that insert directly through VideoRepository. */
public final class VideoFixtures {

  private VideoFixtures() {}

  /** Now, at the microsecond precision Postgres stores. */
  public static Instant now() {
    return Instant.now().truncatedTo(ChronoUnit.MICROS);
  }

  public static VideoRecord video(String ownerId, VideoStatus status, Instant createdAt) {
    UUID id = UUID.randomUUID();
    boolean ready = status == VideoStatus.READY;
    return new VideoRecord(id, ownerId, "Video " + id, "", status, 1, 10, "video/mp4", null, null,
        ready ? id + "/hls/master.m3u8" : null,
        ready ? List.of(new VideoRendition("360p", 640, 360, 800_000)) : List.of(),
        ready ? 10.0 : null, null, null, createdAt, createdAt,
        status == VideoStatus.PROCESSING ? createdAt : null);
  }
}
