package com.bograh.streaming.gateway.media;

import java.time.Duration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.cloud.circuitbreaker.resilience4j.ReactiveResilience4JCircuitBreakerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.web.reactive.function.server.RequestPredicates;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.retry.AwsRetryStrategy;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Configuration;

/** The read-only /media route (ADR-0049). Not a proxied gateway route: a router function streams from S3. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(MediaProperties.class)
public class MediaConfiguration {

  /** SeaweedFS needs path-style addressing and checksums only when required (the storage spike). */
  @Bean
  S3AsyncClient mediaS3Client(MediaProperties props) {
    return S3AsyncClient.builder()
        .endpointOverride(props.endpoint())
        .region(Region.of(props.region()))
        .credentialsProvider(StaticCredentialsProvider.create(
            AwsBasicCredentials.create(props.accessKey(), props.secretKey())))
        .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
        .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
        .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
        .httpClientBuilder(NettyNioAsyncHttpClient.builder().connectionTimeout(Duration.ofSeconds(2)))
        // No SDK retries (ADR-0110): the breaker sees every failure, and an outage fails fast.
        .overrideConfiguration(o -> o.retryStrategy(AwsRetryStrategy.doNotRetry()))
        .build();
  }

  @Bean
  MediaHandler mediaHandler(S3AsyncClient mediaS3Client, MediaProperties props,
      ReactiveResilience4JCircuitBreakerFactory breakers) {
    return new MediaHandler(mediaS3Client, props.bucket(), breakers);
  }

  /** HEAD is declared before GET so a HEAD never falls through to the GET handler. */
  @Bean
  RouterFunction<ServerResponse> mediaRoutes(MediaHandler handler) {
    return RouterFunctions.route()
        .HEAD("/media/**", handler::head)
        .GET("/media/**", handler::get)
        .route(RequestPredicates.path("/media/**"), request -> ServerResponse.status(HttpStatus.METHOD_NOT_ALLOWED)
            .header(HttpHeaders.ALLOW, "GET, HEAD")
            .build())
        .build();
  }
}
