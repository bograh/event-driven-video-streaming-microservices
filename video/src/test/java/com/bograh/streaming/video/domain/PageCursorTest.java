package com.bograh.streaming.video.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class PageCursorTest {

  @Test
  void roundTrips() {
    PageCursor cursor = new PageCursor(Instant.parse("2026-10-26T10:00:00.123456Z"), UUID.randomUUID());

    assertThat(PageCursor.decode(cursor.encode())).isEqualTo(cursor);
  }

  @Test
  void rejectsGarbage() {
    assertThatThrownBy(() -> PageCursor.decode("not a cursor!")).isInstanceOf(InvalidCursorException.class);
    assertThatThrownBy(() -> PageCursor.decode("bm8tYmFy")).isInstanceOf(InvalidCursorException.class); // "no-bar"
    assertThatThrownBy(() -> PageCursor.decode("eHx5")).isInstanceOf(InvalidCursorException.class);     // "x|y"
  }
}
