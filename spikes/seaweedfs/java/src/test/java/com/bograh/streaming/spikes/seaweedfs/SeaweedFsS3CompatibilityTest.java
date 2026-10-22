package com.bograh.streaming.spikes.seaweedfs;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;

/**
 * Spike for ADR-0008: the S3 flows the platform depends on must work against SeaweedFS.
 * Pre-signed PUT (browser upload), multipart with pre-signed parts, abort (orphan sweeper,
 * ADR-0007), HEAD (complete-upload check), pre-signed GET, and auth enforcement.
 */
@Testcontainers
class SeaweedFsS3CompatibilityTest {

  private static final String ACCESS_KEY = "devaccesskey";
  private static final String SECRET_KEY = "devsecretkey";
  private static final String BUCKET = "uploads";
  private static final int MIB = 1024 * 1024;

  @Container
  static final GenericContainer<?> SEAWEED =
      new GenericContainer<>(DockerImageName.parse("chrislusf/seaweedfs:4.48"))
          .withCopyFileToContainer(
              MountableFile.forHostPath(Path.of("../../../deploy/compose/seaweedfs/s3.json")),
              "/etc/seaweedfs/s3.json")
          .withCommand("server", "-dir=/data", "-s3", "-s3.port=8333",
              "-s3.config=/etc/seaweedfs/s3.json", "-master.volumeSizeLimitMB=128", "-volume.max=100")
          .withExposedPorts(8333)
          .waitingFor(Wait.forHttp("/").forPort(8333)
              .forStatusCodeMatching(code -> code == 200 || code == 403)
              .withStartupTimeout(Duration.ofMinutes(2)));

  private static S3Client s3;
  private static S3Presigner presigner;
  private static final HttpClient HTTP = HttpClient.newHttpClient();

  @BeforeAll
  static void setUp() throws Exception {
    URI endpoint = URI.create("http://" + SEAWEED.getHost() + ":" + SEAWEED.getMappedPort(8333));
    var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY));
    var pathStyle = S3Configuration.builder().pathStyleAccessEnabled(true).build();

    s3 = S3Client.builder()
        .endpointOverride(endpoint)
        .region(Region.US_EAST_1)
        .credentialsProvider(credentials)
        .serviceConfiguration(pathStyle)
        .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
        .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
        .build();
    presigner = S3Presigner.builder()
        .endpointOverride(endpoint)
        .region(Region.US_EAST_1)
        .credentialsProvider(credentials)
        .serviceConfiguration(pathStyle)
        .build();

    // The S3 gateway answers before the filer/volume are ready for writes; retry bucket creation.
    Exception last = null;
    for (int i = 0; i < 30; i++) {
      try {
        s3.createBucket(b -> b.bucket(BUCKET));
        return;
      } catch (S3Exception e) {
        if ("BucketAlreadyOwnedByYou".equals(e.awsErrorDetails().errorCode())) return;
        last = e;
      } catch (Exception e) {
        last = e;
      }
      Thread.sleep(1000);
    }
    throw last;
  }

  private static String newKey() {
    return UUID.randomUUID() + "/source";
  }

  private static HttpRequest.Builder withSignedHeaders(HttpRequest.Builder builder, Map<String, List<String>> headers) {
    headers.forEach((name, values) -> {
      if (!name.equalsIgnoreCase("host")) values.forEach(v -> builder.header(name, v));
    });
    return builder;
  }

  @Test
  void presignedPutThenPresignedGetRoundTrips() throws Exception {
    String key = newKey();
    byte[] body = "fake video bytes".getBytes();

    var put = presigner.presignPutObject(p -> p.signatureDuration(Duration.ofMinutes(10))
        .putObjectRequest(r -> r.bucket(BUCKET).key(key).contentType("video/mp4")));
    var putResponse = HTTP.send(
        withSignedHeaders(HttpRequest.newBuilder(put.url().toURI()), put.signedHeaders())
            .PUT(HttpRequest.BodyPublishers.ofByteArray(body)).build(),
        HttpResponse.BodyHandlers.ofString());
    assertThat(putResponse.statusCode()).as(putResponse.body()).isEqualTo(200);

    var get = presigner.presignGetObject(p -> p.signatureDuration(Duration.ofMinutes(10))
        .getObjectRequest(r -> r.bucket(BUCKET).key(key)));
    var getResponse = HTTP.send(HttpRequest.newBuilder(get.url().toURI()).GET().build(),
        HttpResponse.BodyHandlers.ofByteArray());
    assertThat(getResponse.statusCode()).isEqualTo(200);
    assertThat(getResponse.body()).isEqualTo(body);
  }

  @Test
  void multipartUploadWithPresignedPartsCompletes() throws Exception {
    String key = newKey();
    String uploadId = s3.createMultipartUpload(r -> r.bucket(BUCKET).key(key).contentType("video/mp4")).uploadId();

    byte[] part1 = new byte[5 * MIB];
    Arrays.fill(part1, (byte) 'a');
    byte[] part2 = new byte[1024];
    Arrays.fill(part2, (byte) 'b');
    List<CompletedPart> completed = new ArrayList<>();
    byte[][] parts = {part1, part2};
    for (int i = 0; i < parts.length; i++) {
      int partNumber = i + 1;
      var presigned = presigner.presignUploadPart(p -> p.signatureDuration(Duration.ofMinutes(10))
          .uploadPartRequest(r -> r.bucket(BUCKET).key(key).uploadId(uploadId).partNumber(partNumber)));
      var response = HTTP.send(
          withSignedHeaders(HttpRequest.newBuilder(presigned.url().toURI()), presigned.signedHeaders())
              .PUT(HttpRequest.BodyPublishers.ofByteArray(parts[i])).build(),
          HttpResponse.BodyHandlers.ofString());
      assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
      String etag = response.headers().firstValue("ETag").orElseThrow();
      completed.add(CompletedPart.builder().partNumber(partNumber).eTag(etag).build());
    }

    s3.completeMultipartUpload(r -> r.bucket(BUCKET).key(key).uploadId(uploadId)
        .multipartUpload(CompletedMultipartUpload.builder().parts(completed).build()));

    var head = s3.headObject(r -> r.bucket(BUCKET).key(key));
    assertThat(head.contentLength()).isEqualTo((long) part1.length + part2.length);

    byte[] expected = new byte[part1.length + part2.length];
    System.arraycopy(part1, 0, expected, 0, part1.length);
    System.arraycopy(part2, 0, expected, part1.length, part2.length);
    assertThat(s3.getObjectAsBytes(r -> r.bucket(BUCKET).key(key)).asByteArray()).isEqualTo(expected);
  }

  @Test
  void abortedMultipartUploadIsNoLongerListed() {
    String key = newKey();
    String uploadId = s3.createMultipartUpload(r -> r.bucket(BUCKET).key(key)).uploadId();

    var uploaded = s3.uploadPart(r -> r.bucket(BUCKET).key(key).uploadId(uploadId).partNumber(1),
        RequestBody.fromBytes("some bytes".getBytes()));

    assertThat(s3.listMultipartUploads(r -> r.bucket(BUCKET)).uploads())
        .anyMatch(u -> u.uploadId().equals(uploadId));

    s3.abortMultipartUpload(r -> r.bucket(BUCKET).key(key).uploadId(uploadId));

    assertThat(s3.listMultipartUploads(r -> r.bucket(BUCKET)).uploads())
        .noneMatch(u -> u.uploadId().equals(uploadId));
    assertThatThrownBy(() -> s3.completeMultipartUpload(r -> r.bucket(BUCKET).key(key).uploadId(uploadId)
            .multipartUpload(CompletedMultipartUpload.builder()
                .parts(CompletedPart.builder().partNumber(1).eTag(uploaded.eTag()).build()).build())))
        .isInstanceOf(S3Exception.class);
  }

  @Test
  void headOnMissingObjectReturns404() {
    assertThatThrownBy(() -> s3.headObject(r -> r.bucket(BUCKET).key(newKey())))
        .isInstanceOfSatisfying(S3Exception.class, e -> assertThat(e.statusCode()).isEqualTo(404));
  }

  @Test
  void unsignedRequestIsRejected() throws Exception {
    String key = newKey();
    s3.putObject(r -> r.bucket(BUCKET).key(key), RequestBody.fromString("x"));
    URI endpoint = URI.create("http://" + SEAWEED.getHost() + ":" + SEAWEED.getMappedPort(8333));

    var response = HTTP.send(HttpRequest.newBuilder(endpoint.resolve("/" + BUCKET + "/" + key)).GET().build(),
        HttpResponse.BodyHandlers.discarding());

    assertThat(response.statusCode()).isEqualTo(403);
  }
}
