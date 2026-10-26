package com.bograh.streaming.video.domain;

import java.util.UUID;

/** Object keys owned by Video. */
public final class StorageKeys {

  private StorageKeys() {}

  /** The uploaded source in the uploads bucket. */
  public static String source(UUID videoId) {
    return videoId + "/source";
  }
}
