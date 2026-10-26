package com.bograh.streaming.video.domain;

/** The video does not exist, or the caller may not see it (spec §4.2: never reveal existence). */
public class VideoNotFoundException extends RuntimeException {
  public VideoNotFoundException() { super("Video not found"); }
}
