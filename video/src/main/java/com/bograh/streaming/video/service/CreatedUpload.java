package com.bograh.streaming.video.service;

import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.storage.PresignedPart;
import java.time.Instant;
import java.util.List;

public record CreatedUpload(VideoRecord video, long partSizeBytes, List<PresignedPart> parts, Instant expiresAt) {}
