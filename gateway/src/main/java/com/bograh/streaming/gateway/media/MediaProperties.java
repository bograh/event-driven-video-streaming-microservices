package com.bograh.streaming.gateway.media;

import java.net.URI;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Read-only access to the media bucket (ADR-0077). */
@ConfigurationProperties("streaming.gateway.media")
public record MediaProperties(
    URI endpoint,
    @DefaultValue("us-east-1") String region,
    String accessKey,
    String secretKey,
    @DefaultValue("media") String bucket) {

  @Override
  public String toString() {
    return "MediaProperties[endpoint=" + endpoint + ", region=" + region + ", accessKey=" + accessKey
        + ", secretKey=***, bucket=" + bucket + "]";
  }
}
