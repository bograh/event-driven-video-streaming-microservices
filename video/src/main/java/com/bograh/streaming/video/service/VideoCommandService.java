package com.bograh.streaming.video.service;

import com.bograh.streaming.video.domain.InvalidStateException;
import com.bograh.streaming.video.domain.VideoNotFoundException;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.events.VideoEventWriter;
import java.time.Clock;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Owner changes (spec §4.3). Each locks the row, bumps the version and writes its event and state. */
@Service
public class VideoCommandService {

  private final VideoRepository repository;
  private final VideoEventWriter events;
  private final Clock clock;

  public VideoCommandService(VideoRepository repository, VideoEventWriter events, Clock clock) {
    this.repository = repository;
    this.events = events;
    this.clock = clock;
  }

  /** Not allowed when EXPIRED or DELETED (409). A request that changes nothing changes nothing. */
  @Transactional
  public VideoRecord update(String userId, UUID id, @Nullable String title, @Nullable String description) {
    VideoRecord video = lockOwned(userId, id);
    if (video.status() == VideoStatus.EXPIRED || video.status() == VideoStatus.DELETED) {
      throw new InvalidStateException("A " + video.status() + " video cannot be changed");
    }
    String newTitle = title == null ? video.title() : title;
    String newDescription = description == null ? video.description() : description;
    if (newTitle.equals(video.title()) && newDescription.equals(video.description())) {
      return video;
    }
    VideoRecord changed = video.withDetails(newTitle, newDescription, clock.instant());
    repository.update(changed);
    events.detailsChanged(changed);
    return changed;
  }

  /** DELETED is a tombstone (ADR-0097); deleting again is a no-op. Storage is cleaned up by consumers. */
  @Transactional
  public void delete(String userId, UUID id) {
    VideoRecord video = lockOwned(userId, id);
    if (video.status() == VideoStatus.DELETED) return;
    VideoRecord deleted = video.deleted(clock.instant());
    repository.update(deleted);
    events.deleted(deleted);
  }

  private VideoRecord lockOwned(String userId, UUID id) {
    return repository.lock(id).filter(v -> v.ownerId().equals(userId)).orElseThrow(VideoNotFoundException::new);
  }
}
