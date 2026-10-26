package com.bograh.streaming.video.storage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.video.testsupport.Containers;
import com.bograh.streaming.video.testsupport.IntegrationTest;
import com.bograh.streaming.video.testsupport.Uploads;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.model.S3Exception;

class UploadStorageTest extends IntegrationTest {

  static final int MIB = 1024 * 1024;

  @Autowired UploadStorage storage;
  @Autowired CircuitBreaker storageCircuitBreaker;

  static String key() {
    return UUID.randomUUID() + "/source";
  }

  @Test
  void multipartUploadThroughPresignedPartsCompletes() {
    String key = key();
    String uploadId = storage.startMultipartUpload(key, "video/mp4");
    List<PresignedPart> urls = storage.presignParts(key, uploadId, 2, Duration.ofMinutes(10));
    byte[] part1 = new byte[5 * MIB];
    Arrays.fill(part1, (byte) 'a');
    byte[] part2 = "tail".getBytes();

    assertThat(urls).extracting(PresignedPart::partNumber).containsExactly(1, 2);
    assertThat(urls.get(0).url()).startsWith(Containers.s3Endpoint() + "/uploads/" + key);
    String etag1 = Uploads.put(urls.get(0).url(), part1);
    String etag2 = Uploads.put(urls.get(1).url(), part2);
    // Parts may arrive in any order; complete() sorts them.
    storage.complete(key, uploadId, List.of(new UploadedPart(2, etag2), new UploadedPart(1, etag1)));

    assertThat(storage.size(key)).hasValue(5L * MIB + 4);
  }

  @Test
  void completingWithAWrongEtagIsAClientError() {
    String key = key();
    String uploadId = storage.startMultipartUpload(key, "video/mp4");
    Uploads.put(storage.presignParts(key, uploadId, 1, Duration.ofMinutes(10)).get(0).url(), "x".getBytes());

    assertThatThrownBy(() -> storage.complete(key, uploadId, List.of(new UploadedPart(1, "\"bogus\""))))
        .isInstanceOfSatisfying(S3Exception.class, e -> assertThat(e.statusCode()).isBetween(400, 499));
  }

  @Test
  void sizeOfAMissingObjectIsEmptyAndIsNotABreakerFailure() {
    long failuresBefore = storageCircuitBreaker.getMetrics().getNumberOfFailedCalls();

    assertThat(storage.size(key())).isEmpty();

    assertThat(storageCircuitBreaker.getMetrics().getNumberOfFailedCalls()).isEqualTo(failuresBefore);
  }

  @Test
  void abortRemovesTheUploadAndAbortingAgainIsFine() {
    String key = key();
    String uploadId = storage.startMultipartUpload(key, "video/mp4");

    storage.abort(key, uploadId);
    storage.abort(key, uploadId);

    var uploads = Containers.s3().listMultipartUploads(r -> r.bucket(Containers.UPLOADS_BUCKET).prefix(key)).uploads();
    assertThat(uploads).noneMatch(u -> u.uploadId().equals(uploadId));
  }

  @Test
  void deleteRemovesTheObjectAndDeletingAMissingObjectIsFine() {
    String key = key();
    Containers.s3().putObject(r -> r.bucket(Containers.UPLOADS_BUCKET).key(key), RequestBody.fromString("x"));

    storage.delete(key);
    storage.delete(key);

    assertThat(storage.size(key)).isEmpty();
  }
}
