package com.bograh.streaming.video.testsupport;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.S3Exception;

/** One Postgres, Kafka and SeaweedFS per test JVM, shared by all integration tests. */
public final class Containers {

  public static final String ACCESS_KEY = "devaccesskey";
  public static final String SECRET_KEY = "devsecretkey";
  public static final String UPLOADS_BUCKET = "uploads";
  public static final String MEDIA_BUCKET = "media";

  private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.6-alpine")
      .withDatabaseName("video").withUsername("video").withPassword("video");
  private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");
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
    Startables.deepStart(POSTGRES, KAFKA, SEAWEED).join();
    S3 = S3Client.builder()
        .endpointOverride(URI.create(s3Endpoint()))
        .region(Region.US_EAST_1)
        .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY)))
        .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
        .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
        .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
        .build();
    createBucket(UPLOADS_BUCKET);
    createBucket(MEDIA_BUCKET);
  }

  private Containers() {}

  public static KafkaContainer kafka() { return KAFKA; }

  /** A plain S3 client for test setup and assertions. */
  public static S3Client s3() { return S3; }

  public static String s3Endpoint() {
    return "http://" + SEAWEED.getHost() + ":" + SEAWEED.getMappedPort(8333);
  }

  public static void registerProperties(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    registry.add("streaming.storage.endpoint", Containers::s3Endpoint);
    registry.add("streaming.storage.public-endpoint", Containers::s3Endpoint);
    registry.add("streaming.storage.access-key", () -> ACCESS_KEY);
    registry.add("streaming.storage.secret-key", () -> SECRET_KEY);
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
