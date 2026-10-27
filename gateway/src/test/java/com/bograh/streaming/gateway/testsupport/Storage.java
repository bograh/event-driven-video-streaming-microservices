package com.bograh.streaming.gateway.testsupport;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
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
import software.amazon.awssdk.services.s3.model.S3Exception;

/** One SeaweedFS per test JVM with the uploads and media buckets, like the compose stack. */
public final class Storage {

  public static final String ACCESS_KEY = "devaccesskey";
  public static final String SECRET_KEY = "devsecretkey";
  public static final String UPLOADS_BUCKET = "uploads";
  public static final String MEDIA_BUCKET = "media";

  private static final GenericContainer<?> SEAWEED =
      new GenericContainer<>(DockerImageName.parse("chrislusf/seaweedfs:4.48"))
          .withCopyFileToContainer(
              MountableFile.forHostPath(Path.of("../deploy/compose/seaweedfs/s3.json")), "/etc/seaweedfs/s3.json")
          .withCommand("server", "-dir=/data", "-s3", "-s3.port=8333",
              "-s3.config=/etc/seaweedfs/s3.json", "-master.volumeSizeLimitMB=128", "-volume.max=100")
          .withExposedPorts(8333)
          .waitingFor(Wait.forLogMessage(".*Start Seaweed S3 API Server.*", 1)
              .withStartupTimeout(Duration.ofMinutes(2)));

  private static final S3Client S3;

  static {
    SEAWEED.start();
    S3 = S3Client.builder()
        .endpointOverride(URI.create(endpoint()))
        .region(Region.US_EAST_1)
        .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY)))
        .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
        .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
        .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
        .build();
    createBucket(UPLOADS_BUCKET);
    createBucket(MEDIA_BUCKET);
  }

  private Storage() {}

  public static String endpoint() {
    return "http://" + SEAWEED.getHost() + ":" + SEAWEED.getMappedPort(8333);
  }

  public static void put(String bucket, String key, String contentType, String body) {
    S3.putObject(b -> b.bucket(bucket).key(key).contentType(contentType), RequestBody.fromString(body));
  }

  public static void registerProperties(DynamicPropertyRegistry registry) {
    registry.add("streaming.gateway.media.endpoint", Storage::endpoint);
    registry.add("streaming.gateway.media.access-key", () -> ACCESS_KEY);
    registry.add("streaming.gateway.media.secret-key", () -> SECRET_KEY);
  }

  /** The S3 gateway answers before the filer and volume are ready for writes, so retry. */
  private static void createBucket(String bucket) {
    RuntimeException last = null;
    for (int i = 0; i < 30; i++) {
      try {
        S3.createBucket(b -> b.bucket(bucket));
        return;
      } catch (S3Exception e) {
        if ("BucketAlreadyOwnedByYou".equals(e.awsErrorDetails().errorCode())) return;
        last = e;
      } catch (RuntimeException e) {
        last = e;
      }
      try {
        Thread.sleep(1000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
    throw new IllegalStateException("Could not create bucket " + bucket, last);
  }
}
