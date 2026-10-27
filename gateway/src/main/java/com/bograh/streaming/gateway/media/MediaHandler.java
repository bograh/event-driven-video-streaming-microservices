package com.bograh.streaming.gateway.media;

import com.bograh.streaming.gateway.web.Problems;
import java.time.Instant;
import java.util.EnumSet;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;
import org.springframework.cloud.circuitbreaker.resilience4j.ReactiveResilience4JCircuitBreakerFactory;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.InvalidMediaTypeException;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * Streams objects from the media bucket (ADR-0049) with the ADR-0111 cache headers. Storage calls run in
 * the "media" breaker. Storage's answers about the object (304, 404, 412, 416) are responses, not failures.
 */
public class MediaHandler {

  static final String BREAKER = "media";

  private static final Set<HttpStatus> OBJECT_ANSWERS = EnumSet.of(HttpStatus.NOT_MODIFIED, HttpStatus.NOT_FOUND,
      HttpStatus.PRECONDITION_FAILED, HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE);

  private final S3AsyncClient s3;
  private final String bucket;
  private final ReactiveResilience4JCircuitBreakerFactory breakers;

  public MediaHandler(S3AsyncClient s3, String bucket, ReactiveResilience4JCircuitBreakerFactory breakers) {
    this.s3 = s3;
    this.bucket = bucket;
    this.breakers = breakers;
  }

  public Mono<ServerResponse> get(ServerRequest request) {
    return withKey(request, key -> {
      GetObjectRequest.Builder object = GetObjectRequest.builder().bucket(bucket).key(key);
      header(request, HttpHeaders.RANGE).ifPresent(object::range);
      header(request, HttpHeaders.IF_NONE_MATCH).ifPresent(object::ifNoneMatch);
      ifModifiedSince(request).ifPresent(object::ifModifiedSince);
      return Mono.fromFuture(() -> s3.getObject(object.build(), AsyncResponseTransformer.toPublisher()))
          .flatMap(body -> {
            GetObjectResponse r = body.response();
            HttpStatus status = r.contentRange() == null ? HttpStatus.OK : HttpStatus.PARTIAL_CONTENT;
            ServerResponse.BodyBuilder response = metadata(ServerResponse.status(status), key, r.eTag(),
                r.lastModified())
                .contentType(contentType(r.contentType()))
                .contentLength(r.contentLength());
            if (r.contentRange() != null) response.header(HttpHeaders.CONTENT_RANGE, r.contentRange());
            return response.body(BodyInserters.fromDataBuffers(
                Flux.from(body).map(DefaultDataBufferFactory.sharedInstance::wrap)));
          });
    });
  }

  public Mono<ServerResponse> head(ServerRequest request) {
    return withKey(request, key -> {
      HeadObjectRequest.Builder object = HeadObjectRequest.builder().bucket(bucket).key(key);
      header(request, HttpHeaders.IF_NONE_MATCH).ifPresent(object::ifNoneMatch);
      ifModifiedSince(request).ifPresent(object::ifModifiedSince);
      return Mono.fromFuture(() -> s3.headObject(object.build()))
          .flatMap(r -> metadata(ServerResponse.ok(), key, r.eTag(), r.lastModified())
              .contentType(contentType(r.contentType()))
              .contentLength(r.contentLength())
              .build());
    });
  }

  private Mono<ServerResponse> withKey(ServerRequest request, Function<String, Mono<ServerResponse>> fetch) {
    Optional<String> key = MediaKey.fromPath(request.uri().getRawPath());
    if (key.isEmpty()) return Problems.response(HttpStatus.BAD_REQUEST, "Invalid media path");
    Mono<ServerResponse> answered = fetch.apply(key.get())
        .onErrorResume(S3Exception.class, e -> objectAnswer(e, key.get()));
    // Created per request so the configured defaults always apply; the registry keeps one breaker.
    return breakers.create(BREAKER).run(answered,
        error -> Problems.serviceUnavailable("Media storage is unavailable"));
  }

  private static Mono<ServerResponse> objectAnswer(S3Exception e, String key) {
    HttpStatus status = HttpStatus.resolve(e.statusCode());
    if (status == null || !OBJECT_ANSWERS.contains(status)) return Mono.error(e);
    if (status == HttpStatus.NOT_FOUND) return Problems.response(status, "No such media object");
    ServerResponse.BodyBuilder response = ServerResponse.status(status)
        .header(HttpHeaders.CACHE_CONTROL, MediaKey.cacheControl(key));
    if (e.awsErrorDetails() != null) {
      e.awsErrorDetails().sdkHttpResponse().firstMatchingHeader(HttpHeaders.ETAG).ifPresent(response::eTag);
    }
    return response.build();
  }

  private static ServerResponse.BodyBuilder metadata(ServerResponse.BodyBuilder response, String key,
      @Nullable String eTag, @Nullable Instant lastModified) {
    response.header(HttpHeaders.CACHE_CONTROL, MediaKey.cacheControl(key))
        .header(HttpHeaders.ACCEPT_RANGES, "bytes");
    if (eTag != null) response.eTag(eTag);
    if (lastModified != null) response.lastModified(lastModified);
    return response;
  }

  private static MediaType contentType(@Nullable String value) {
    if (value == null) return MediaType.APPLICATION_OCTET_STREAM;
    try {
      return MediaType.parseMediaType(value);
    } catch (InvalidMediaTypeException e) {
      return MediaType.APPLICATION_OCTET_STREAM;
    }
  }

  private static Optional<String> header(ServerRequest request, String name) {
    return request.headers().header(name).stream().findFirst();
  }

  private static Optional<Instant> ifModifiedSince(ServerRequest request) {
    long millis = request.headers().asHttpHeaders().getIfModifiedSince();
    return millis < 0 ? Optional.empty() : Optional.of(Instant.ofEpochMilli(millis));
  }
}
