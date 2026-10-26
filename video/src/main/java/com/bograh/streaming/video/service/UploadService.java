package com.bograh.streaming.video.service;

import com.bograh.streaming.video.config.VideoProperties;
import com.bograh.streaming.video.domain.InvalidStateException;
import com.bograh.streaming.video.domain.StorageKeys;
import com.bograh.streaming.video.domain.VideoNotFoundException;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.VideoEventWriter;
import com.bograh.streaming.video.storage.PresignedPart;
import com.bograh.streaming.video.storage.UploadStorage;
import com.bograh.streaming.video.storage.UploadedPart;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import software.amazon.awssdk.services.s3.model.S3Exception;

/** Creating a video and completing its upload (spec §4.3, ADR-0101). */
@Service
public class UploadService {

  /** S3 errors caused by the parts the client sent (HTTP 422). */
  private static final Set<String> CLIENT_PART_ERRORS = Set.of("InvalidPart", "InvalidPartOrder", "EntityTooSmall");

  private final VideoRepository repository;
  private final UploadStorage storage;
  private final VideoEventWriter events;
  private final VideoProperties.Upload limits;
  private final TransactionTemplate tx;
  private final Clock clock;

  public UploadService(VideoRepository repository, UploadStorage storage, VideoEventWriter events,
      VideoProperties props, TransactionTemplate tx, Clock clock) {
    this.repository = repository;
    this.storage = storage;
    this.events = events;
    this.limits = props.upload();
    this.tx = tx;
    this.clock = clock;
  }

  static int partCount(long sizeBytes, long partSizeBytes) {
    return (int) ((sizeBytes + partSizeBytes - 1) / partSizeBytes);
  }

  /**
   * Starts the multipart upload, then records the AWAITING_UPLOAD video and its state. If the insert
   * fails, the started upload is left behind and is never listed by the orphan sweeper; S3 lifecycle
   * rules can clear such uploads in AWS.
   */
  public CreatedUpload create(String ownerId, String title, String description, long sizeBytes, String contentType) {
    long maxSize = limits.maxSize().toBytes();
    if (sizeBytes > maxSize) {
      throw new InvalidRequestException("sizeBytes must be at most " + maxSize);
    }
    long partSize = limits.partSize().toBytes();
    int parts = partCount(sizeBytes, partSize);
    if (parts > limits.maxParts()) {
      throw new InvalidRequestException("The upload needs " + parts + " parts; at most " + limits.maxParts() + " are allowed");
    }
    UUID id = UUID.randomUUID();
    String key = StorageKeys.source(id);
    String uploadId = storage.startMultipartUpload(key, contentType);
    List<PresignedPart> urls = storage.presignParts(key, uploadId, parts, limits.urlTtl());
    Instant now = clock.instant();
    VideoRecord video = VideoRecord.newUpload(id, ownerId, title, description, sizeBytes, contentType, uploadId, now);
    tx.executeWithoutResult(status -> {
      repository.insert(video);
      events.created(video);
    });
    return new CreatedUpload(video, partSize, urls, now.plus(limits.urlTtl()));
  }

  /**
   * Completes the upload and moves the video to PROCESSING. The row stays locked while S3 is called, so a
   * concurrent completion or the orphan sweeper waits. Retrying in PROCESSING changes nothing.
   */
  public VideoRecord complete(String userId, UUID id, List<UploadedPart> parts) {
    return tx.execute(status -> {
      VideoRecord video = repository.lock(id)
          .filter(v -> v.ownerId().equals(userId))
          .orElseThrow(VideoNotFoundException::new);
      if (video.status() == VideoStatus.PROCESSING) return video;
      if (video.status() != VideoStatus.AWAITING_UPLOAD) {
        throw new InvalidStateException("The upload cannot be completed while the video is " + video.status());
      }
      String key = StorageKeys.source(id);
      try {
        storage.complete(key, video.multipartUploadId(), parts);
      } catch (S3Exception e) {
        String code = errorCode(e);
        if (CLIENT_PART_ERRORS.contains(code)) {
          throw new UploadIncompleteException("The upload could not be completed: " + code);
        }
        // NoSuchUpload: an earlier attempt completed it and then failed before committing; the size
        // check below decides. Anything else (403, NoSuchBucket, 5xx) is a storage problem: 503.
        if (!(code.equals("NoSuchUpload") || (e.statusCode() == 404 && !code.equals("NoSuchBucket")))) {
          throw e;
        }
      }
      long size = storage.size(key)
          .orElseThrow(() -> new UploadIncompleteException("The uploaded object is missing"));
      if (size != video.sourceSizeBytes()) {
        throw new UploadIncompleteException(
            "Uploaded " + size + " bytes but the video was created with sizeBytes " + video.sourceSizeBytes());
      }
      VideoRecord processing = video.startProcessing(clock.instant());
      repository.update(processing);
      events.uploaded(processing);
      return processing;
    });
  }

  private static String errorCode(S3Exception e) {
    return e.awsErrorDetails() != null && e.awsErrorDetails().errorCode() != null
        ? e.awsErrorDetails().errorCode()
        : String.valueOf(e.statusCode());
  }
}
