package com.bograh.streaming.video.api;

import com.bograh.streaming.video.identity.CurrentUser;
import com.bograh.streaming.video.service.CreatedUpload;
import com.bograh.streaming.video.service.UploadService;
import com.bograh.streaming.video.service.VideoCommandService;
import com.bograh.streaming.video.service.VideoQueryService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import java.net.URI;
import java.util.Optional;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** The Video API (spec §4.3). */
@RestController
public class VideoController {

  static final String DEFAULT_LIMIT = "20";

  private final UploadService uploads;
  private final VideoQueryService queries;
  private final VideoCommandService commands;

  public VideoController(UploadService uploads, VideoQueryService queries, VideoCommandService commands) {
    this.uploads = uploads;
    this.queries = queries;
    this.commands = commands;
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

  @GetMapping("/videos/{id}")
  VideoResponse get(Optional<CurrentUser> user, @PathVariable UUID id) {
    return VideoResponse.from(queries.get(user, id));
  }

  @GetMapping("/videos")
  PageResponse catalogue(@RequestParam(required = false) @Nullable String cursor,
      @RequestParam(defaultValue = DEFAULT_LIMIT) @Min(1) @Max(50) int limit) {
    return PageResponse.from(queries.catalogue(cursor, limit));
  }

  @GetMapping("/me/videos")
  PageResponse mine(CurrentUser user, @RequestParam(required = false) @Nullable String cursor,
      @RequestParam(defaultValue = DEFAULT_LIMIT) @Min(1) @Max(50) int limit) {
    return PageResponse.from(queries.mine(user, cursor, limit));
  }

  @GetMapping("/videos/{id}/playback")
  PlaybackResponse playback(@PathVariable UUID id) {
    return new PlaybackResponse(queries.playbackUrl(id));
  }

  @PatchMapping("/videos/{id}")
  VideoResponse update(CurrentUser user, @PathVariable UUID id, @Valid @RequestBody UpdateVideoRequest body) {
    return VideoResponse.from(commands.update(user.id(), id, body.title(), body.description()));
  }

  @DeleteMapping("/videos/{id}")
  ResponseEntity<Void> delete(CurrentUser user, @PathVariable UUID id) {
    commands.delete(user.id(), id);
    return ResponseEntity.noContent().build();
  }
}
