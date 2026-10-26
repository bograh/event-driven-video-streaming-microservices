package com.bograh.streaming.video.storage;

import java.net.URI;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * S3-compatible storage. {@code publicEndpoint} is the address clients use, so pre-signed URLs are signed
 * for it; {@code endpoint} is what this service calls.
 */
@ConfigurationProperties("streaming.storage")
public record StorageProperties(
    URI endpoint,
    URI publicEndpoint,
    @DefaultValue("us-east-1") String region,
    String accessKey,
    String secretKey,
    @DefaultValue("uploads") String uploadsBucket,
    @DefaultValue("10s") Duration timeout) {}
