package com.bograh.streaming.video.storage;

/** A part the client uploaded, with the ETag S3 returned for it. */
public record UploadedPart(int partNumber, String etag) {}
