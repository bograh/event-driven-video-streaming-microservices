package com.bograh.streaming.video.api;

import com.bograh.streaming.video.service.VideoPage;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;
import org.jspecify.annotations.Nullable;

public record PageResponse(
    List<VideoResponse> items,
    @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable String nextCursor) {

  public static PageResponse from(VideoPage page) {
    return new PageResponse(page.items().stream().map(VideoResponse::from).toList(), page.nextCursor());
  }
}
