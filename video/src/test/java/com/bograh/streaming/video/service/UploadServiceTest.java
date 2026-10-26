package com.bograh.streaming.video.service;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class UploadServiceTest {

  static final long MIB = 1024 * 1024;

  @Test
  void partCountIsTheCeilingOfSizeOverPartSize() {
    assertThat(UploadService.partCount(1, 64 * MIB)).isEqualTo(1);
    assertThat(UploadService.partCount(64 * MIB, 64 * MIB)).isEqualTo(1);
    assertThat(UploadService.partCount(64 * MIB + 1, 64 * MIB)).isEqualTo(2);
    assertThat(UploadService.partCount(2048 * MIB, 64 * MIB)).isEqualTo(32);
  }
}
