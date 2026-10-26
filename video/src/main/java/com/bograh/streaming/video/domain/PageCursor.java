package com.bograh.streaming.video.domain;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.UUID;

/** Keyset position (created_at, id) for newest-first pagination. Opaque to clients. */
public record PageCursor(Instant createdAt, UUID id) {

  public static PageCursor of(VideoRecord video) {
    return new PageCursor(video.createdAt(), video.id());
  }

  public String encode() {
    return Base64.getUrlEncoder().withoutPadding().encodeToString((createdAt + "|" + id).getBytes(UTF_8));
  }

  public static PageCursor decode(String token) {
    try {
      String raw = new String(Base64.getUrlDecoder().decode(token), UTF_8);
      int bar = raw.indexOf('|');
      if (bar < 0) throw new InvalidCursorException();
      return new PageCursor(Instant.parse(raw.substring(0, bar)), UUID.fromString(raw.substring(bar + 1)));
    } catch (IllegalArgumentException | DateTimeParseException e) {
      throw new InvalidCursorException();
    }
  }
}
