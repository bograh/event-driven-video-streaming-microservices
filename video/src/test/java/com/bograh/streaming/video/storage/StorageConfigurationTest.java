package com.bograh.streaming.video.storage;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.net.URI;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.model.S3Exception;

class StorageConfigurationTest {

  static final StorageProperties PROPS = new StorageProperties(URI.create("http://seaweedfs:8333"),
      URI.create("http://localhost:8333"), "us-east-1", "a", "s", "uploads", Duration.ofSeconds(10));

  @Test
  void presignedUrlsUseThePublicEndpointAndPathStyle() {
    try (var presigner = new StorageConfiguration().s3Presigner(PROPS)) {
      var url = presigner.presignGetObject(p -> p.signatureDuration(Duration.ofMinutes(1))
          .getObjectRequest(r -> r.bucket("uploads").key("v/source"))).url();

      assertThat(url.getHost()).isEqualTo("localhost");
      assertThat(url.getPort()).isEqualTo(8333);
      assertThat(url.getPath()).isEqualTo("/uploads/v/source");
    }
  }

  @Test
  void breakerIgnoresClientErrorsAndRecordsServerAndNetworkErrors() {
    CircuitBreaker breaker = new StorageConfiguration().storageCircuitBreaker();

    breaker.onError(0, java.util.concurrent.TimeUnit.MILLISECONDS,
        S3Exception.builder().statusCode(404).message("missing").build());
    assertThat(breaker.getMetrics().getNumberOfFailedCalls()).isZero();

    breaker.onError(0, java.util.concurrent.TimeUnit.MILLISECONDS,
        S3Exception.builder().statusCode(503).message("slow down").build());
    breaker.onError(0, java.util.concurrent.TimeUnit.MILLISECONDS, SdkClientException.create("connect timed out"));
    assertThat(breaker.getMetrics().getNumberOfFailedCalls()).isEqualTo(2);
    assertThat(breaker.getName()).isEqualTo("storage");
    assertThat(breaker.getCircuitBreakerConfig().isAutomaticTransitionFromOpenToHalfOpenEnabled()).isTrue();
  }
}
