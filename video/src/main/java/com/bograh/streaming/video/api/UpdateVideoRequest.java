package com.bograh.streaming.video.api;

import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import org.jspecify.annotations.Nullable;

/** Absent fields stay as they are. */
public record UpdateVideoRequest(
    @Size(max = 200) @Pattern(regexp = "(?s).*\\S.*", message = "must not be blank") @Nullable String title,
    @Size(max = 5000) @Nullable String description) {}
