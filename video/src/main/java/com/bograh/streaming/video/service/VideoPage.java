package com.bograh.streaming.video.service;

import com.bograh.streaming.video.domain.VideoRecord;
import java.util.List;
import org.jspecify.annotations.Nullable;

/** One page, newest first; {@code nextCursor} is null on the last page. */
public record VideoPage(List<VideoRecord> items, @Nullable String nextCursor) {}
