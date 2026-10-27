package com.bograh.streaming.gateway.media;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class MediaKeyTest {

  static final String ID = "0b8f5c3e-7a1d-4c2b-9e6f-1a2b3c4d5e6f";

  @Test
  void mapsThePathOntoTheVideosPrefixInTheMediaBucket() {
    assertThat(MediaKey.fromPath("/media/" + ID + "/hls/master.m3u8")).contains(ID + "/hls/master.m3u8");
    assertThat(MediaKey.fromPath("/media/" + ID + "/hls/720p/seg_00001.m4s")).contains(ID + "/hls/720p/seg_00001.m4s");
    assertThat(MediaKey.fromPath("/media/" + ID + "/thumbnails/poster.jpg")).contains(ID + "/thumbnails/poster.jpg");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "/media",
      "/media/",
      "/media/" + ID,
      "/media/" + ID + "/",
      "/videos/" + ID + "/hls/master.m3u8",
      "/media/not-a-uuid/hls/master.m3u8",
      "/media/0B8F5C3E-7A1D-4C2B-9E6F-1A2B3C4D5E6F/hls/master.m3u8",
      "/media/" + ID + "/../uploads",
      "/media/" + ID + "/hls/../../x",
      "/media/" + ID + "/./hls",
      "/media/" + ID + "/%2e%2e/x",
      "/media/" + ID + "/hls%2Fmaster.m3u8",
      "/media/" + ID + "//master.m3u8",
      "/media/" + ID + "/hls/master.m3u8/",
      "/media/" + ID + "/.hidden",
      "/media/" + ID + "/a\\b"})
  void rejectsAnythingOutsideAVideosPrefix(String path) {
    assertThat(MediaKey.fromPath(path)).isEmpty();
  }

  @Test
  void playlistsAreRevalidatedAndEverythingElseIsCachedForAnHour() {
    assertThat(MediaKey.cacheControl(ID + "/hls/master.m3u8")).isEqualTo("no-cache");
    assertThat(MediaKey.cacheControl(ID + "/hls/360p/index.m3u8")).isEqualTo("no-cache");
    assertThat(MediaKey.cacheControl(ID + "/hls/360p/init.mp4")).isEqualTo("public, max-age=3600");
    assertThat(MediaKey.cacheControl(ID + "/hls/360p/seg_00001.m4s")).isEqualTo("public, max-age=3600");
    assertThat(MediaKey.cacheControl(ID + "/thumbnails/poster.jpg")).isEqualTo("public, max-age=3600");
  }
}
