package com.bograh.streaming.video.api;

import com.bograh.streaming.video.service.CreatedUpload;
import com.bograh.streaming.video.storage.PresignedPart;
import java.time.Instant;
import java.util.List;

public record CreateVideoResponse(VideoResponse video, Upload upload) {

  public record Upload(long partSizeBytes, List<PresignedPart> parts, Instant expiresAt) {}

  public static CreateVideoResponse from(CreatedUpload created) {
    return new CreateVideoResponse(VideoResponse.from(created.video()),
        new Upload(created.partSizeBytes(), created.parts(), created.expiresAt()));
  }
}
