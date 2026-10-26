package com.bograh.streaming.video.api;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import org.jspecify.annotations.Nullable;

/** The upper size limit is configurable, so UploadService checks it. */
public record CreateVideoRequest(
    @NotBlank @Size(max = 200) String title,
    @Size(max = 5000) @Nullable String description,
    @NotNull @Positive Long sizeBytes,
    @NotNull @Pattern(regexp = "video/.+", message = "must be a video/* media type") String contentType) {}
