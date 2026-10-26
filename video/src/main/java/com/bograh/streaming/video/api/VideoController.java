package com.bograh.streaming.video.api;

import com.bograh.streaming.video.identity.CurrentUser;
import com.bograh.streaming.video.service.CreatedUpload;
import com.bograh.streaming.video.service.UploadService;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/** The Video API (spec §4.3). */
@RestController
public class VideoController {

  private final UploadService uploads;

  public VideoController(UploadService uploads) {
    this.uploads = uploads;
  }

  @PostMapping("/videos")
  ResponseEntity<CreateVideoResponse> create(CurrentUser user, @Valid @RequestBody CreateVideoRequest body) {
    CreatedUpload created = uploads.create(user.id(), body.title(),
        body.description() == null ? "" : body.description(), body.sizeBytes(), body.contentType());
    return ResponseEntity.created(URI.create("/videos/" + created.video().id()))
        .body(CreateVideoResponse.from(created));
  }

  @PostMapping("/videos/{id}/complete-upload")
  ResponseEntity<VideoResponse> completeUpload(CurrentUser user, @PathVariable UUID id,
      @Valid @RequestBody CompleteUploadRequest body) {
    return ResponseEntity.status(HttpStatus.ACCEPTED)
        .body(VideoResponse.from(uploads.complete(user.id(), id, body.toUploadedParts())));
  }
}
