package com.bograh.streaming.gateway.media;

import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Maps a raw request path {@code /media/{videoId}/...} onto a key in the media bucket (ADR-0049, ADR-0077).
 * It works on the raw (still-encoded) path and allows only plain segments, so neither {@code ..} nor an
 * encoded separator can leave the video's prefix.
 */
public final class MediaKey {

  private static final String PREFIX = "/media/";
  private static final Pattern SEGMENT = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]*");

  private MediaKey() {}

  public static Optional<String> fromPath(String rawPath) {
    if (!rawPath.startsWith(PREFIX)) return Optional.empty();
    String key = rawPath.substring(PREFIX.length());
    String[] segments = key.split("/", -1);
    if (segments.length < 2 || !isCanonicalUuid(segments[0])) return Optional.empty();
    for (int i = 1; i < segments.length; i++) {
      if (!SEGMENT.matcher(segments[i]).matches()) return Optional.empty();
    }
    return Optional.of(key);
  }

  /** ADR-0111. */
  public static String cacheControl(String key) {
    return key.endsWith(".m3u8") ? "no-cache" : "public, max-age=3600";
  }

  /** Video IDs are lower-case UUIDs; the round trip rejects other spellings that UUID.fromString accepts. */
  private static boolean isCanonicalUuid(String value) {
    try {
      return UUID.fromString(value).toString().equals(value);
    } catch (IllegalArgumentException e) {
      return false;
    }
  }
}
