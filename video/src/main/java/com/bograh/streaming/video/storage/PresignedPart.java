package com.bograh.streaming.video.storage;

/** A pre-signed URL for one part of a multipart upload. */
public record PresignedPart(int partNumber, String url) {}
