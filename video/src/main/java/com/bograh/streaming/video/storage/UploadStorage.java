package com.bograh.streaming.video.storage;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.OptionalLong;
import java.util.stream.IntStream;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.NoSuchUploadException;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;

/** The uploads bucket. Every network call goes through the storage breaker (spec §4.7). */
@Component
public class UploadStorage {

  private final S3Client s3;
  private final S3Presigner presigner;
  private final CircuitBreaker breaker;
  private final String bucket;

  public UploadStorage(S3Client s3, S3Presigner presigner, CircuitBreaker storageCircuitBreaker,
      StorageProperties props) {
    this.s3 = s3;
    this.presigner = presigner;
    this.breaker = storageCircuitBreaker;
    this.bucket = props.uploadsBucket();
  }

  public String startMultipartUpload(String key, String contentType) {
    return breaker.executeSupplier(() ->
        s3.createMultipartUpload(r -> r.bucket(bucket).key(key).contentType(contentType)).uploadId());
  }

  /** Signing is local: no network call, so no breaker. */
  public List<PresignedPart> presignParts(String key, String uploadId, int partCount, Duration ttl) {
    return IntStream.rangeClosed(1, partCount)
        .mapToObj(n -> new PresignedPart(n, presigner.presignUploadPart(p -> p.signatureDuration(ttl)
                .uploadPartRequest(r -> r.bucket(bucket).key(key).uploadId(uploadId).partNumber(n)))
            .url().toString()))
        .toList();
  }

  /** Throws the S3Exception as is: the caller decides what a 4xx means. */
  public void complete(String key, String uploadId, List<UploadedPart> parts) {
    List<CompletedPart> completed = parts.stream()
        .sorted(Comparator.comparingInt(UploadedPart::partNumber))
        .map(p -> CompletedPart.builder().partNumber(p.partNumber()).eTag(p.etag()).build())
        .toList();
    breaker.executeRunnable(() -> s3.completeMultipartUpload(r -> r.bucket(bucket).key(key).uploadId(uploadId)
        .multipartUpload(m -> m.parts(completed))));
  }

  /** The object's size, or empty if it does not exist. */
  public OptionalLong size(String key) {
    return breaker.executeSupplier(() -> {
      try {
        return OptionalLong.of(s3.headObject(r -> r.bucket(bucket).key(key)).contentLength());
      } catch (NoSuchKeyException e) {
        return OptionalLong.empty();
      } catch (S3Exception e) {
        if (e.statusCode() == 404) return OptionalLong.empty(); // HEAD has no body, so no error code
        throw e;
      }
    });
  }

  /** Aborting an upload that is already gone (completed or aborted) is success. */
  public void abort(String key, String uploadId) {
    breaker.executeRunnable(() -> {
      try {
        s3.abortMultipartUpload(r -> r.bucket(bucket).key(key).uploadId(uploadId));
      } catch (NoSuchUploadException e) {
        // already gone
      } catch (S3Exception e) {
        if (e.statusCode() != 404) throw e;
      }
    });
  }

  /** S3 DELETE succeeds for a missing key. */
  public void delete(String key) {
    breaker.executeRunnable(() -> s3.deleteObject(r -> r.bucket(bucket).key(key)));
  }
}
