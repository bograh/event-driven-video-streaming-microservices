package com.bograh.streaming.video.storage;

import com.bograh.streaming.video.domain.StorageKeys;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Component;

/** Removes a video's raw upload: any unfinished multipart upload, then the source object (ADR-0102). */
@Component
public class UploadCleaner {

  private final UploadStorage storage;

  public UploadCleaner(UploadStorage storage) {
    this.storage = storage;
  }

  /** Idempotent: missing uploads and objects count as success. */
  public void clean(UUID videoId, @Nullable String multipartUploadId) {
    String key = StorageKeys.source(videoId);
    if (multipartUploadId != null) {
      storage.abort(key, multipartUploadId);
    }
    storage.delete(key);
  }
}
