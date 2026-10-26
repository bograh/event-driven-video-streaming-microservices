package com.bograh.streaming.video.storage;

import com.bograh.streaming.messaging.consumer.MessagingCircuitBreakers;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;

/** S3 clients for SeaweedFS (spike findings: path-style, checksums WHEN_REQUIRED) and their breaker. */
@Configuration(proxyBeanMethods = false)
public class StorageConfiguration {

  @Bean
  S3Client s3Client(StorageProperties props) {
    return S3Client.builder()
        .endpointOverride(props.endpoint())
        .region(Region.of(props.region()))
        .credentialsProvider(credentials(props))
        .serviceConfiguration(pathStyle())
        .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
        .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
        .overrideConfiguration(c -> c.apiCallTimeout(props.timeout()))
        .build();
  }

  /** Signs for the public endpoint: a URL signed for the internal host would not verify (spec §4.3). */
  @Bean
  S3Presigner s3Presigner(StorageProperties props) {
    return S3Presigner.builder()
        .endpointOverride(props.publicEndpoint())
        .region(Region.of(props.region()))
        .credentialsProvider(credentials(props))
        .serviceConfiguration(pathStyle())
        .build();
  }

  /** ADR-0086 defaults. A 4xx answer means storage is up, so it never counts as a failure. */
  @Bean
  CircuitBreaker storageCircuitBreaker() {
    CircuitBreakerConfig config = CircuitBreakerConfig.from(MessagingCircuitBreakers.defaultConfig())
        .recordException(StorageConfiguration::isStorageFailure)
        .build();
    return CircuitBreaker.of("storage", config);
  }

  static boolean isStorageFailure(Throwable t) {
    return !(t instanceof S3Exception e) || e.statusCode() >= 500;
  }

  private static StaticCredentialsProvider credentials(StorageProperties props) {
    return StaticCredentialsProvider.create(AwsBasicCredentials.create(props.accessKey(), props.secretKey()));
  }

  private static S3Configuration pathStyle() {
    return S3Configuration.builder().pathStyleAccessEnabled(true).build();
  }
}
