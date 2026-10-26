package com.bograh.streaming.video.api;

import com.bograh.streaming.video.storage.UploadedPart;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Positive;
import java.util.List;

public record CompleteUploadRequest(@NotEmpty List<@Valid Part> parts) {

  public record Part(@Positive int partNumber, @NotBlank String etag) {}

  public List<UploadedPart> toUploadedParts() {
    return parts.stream().map(p -> new UploadedPart(p.partNumber(), p.etag())).toList();
  }
}
