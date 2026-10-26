package com.bograh.streaming.video.domain;

/** One HLS rendition of a READY video. Stored as JSON in videos.renditions. */
public record VideoRendition(String name, int width, int height, int bandwidthBps) {}
