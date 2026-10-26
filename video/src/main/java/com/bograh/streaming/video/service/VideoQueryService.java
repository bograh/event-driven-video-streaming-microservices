package com.bograh.streaming.video.service;

import com.bograh.streaming.video.domain.PageCursor;
import com.bograh.streaming.video.domain.VideoNotFoundException;
import com.bograh.streaming.video.domain.VideoRecord;
import com.bograh.streaming.video.domain.VideoRepository;
import com.bograh.streaming.video.domain.VideoStatus;
import com.bograh.streaming.video.identity.CurrentUser;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Service;

/** Reads (spec §4.3). Non-owners never learn that a non-public video exists (spec §4.2). */
@Service
public class VideoQueryService {

  private final VideoRepository repository;

  public VideoQueryService(VideoRepository repository) {
    this.repository = repository;
  }

  /** READY videos are public; the owner sees every state except DELETED. */
  public VideoRecord get(Optional<CurrentUser> user, UUID id) {
    VideoRecord video = repository.find(id).orElseThrow(VideoNotFoundException::new);
    boolean owner = user.map(u -> u.id().equals(video.ownerId())).orElse(false);
    if (video.status() == VideoStatus.READY || (owner && video.status() != VideoStatus.DELETED)) {
      return video;
    }
    throw new VideoNotFoundException();
  }

  public VideoPage catalogue(@Nullable String cursor, int limit) {
    return page(repository.listReady(decode(cursor), limit + 1), limit);
  }

  public VideoPage mine(CurrentUser user, @Nullable String cursor, int limit) {
    return page(repository.listByOwner(user.id(), decode(cursor), limit + 1), limit);
  }

  /** The gateway's read-only media route for the master playlist (spec §4.3, §6.2). */
  public String playbackUrl(UUID id) {
    return repository.find(id)
        .filter(v -> v.status() == VideoStatus.READY && v.masterPlaylistKey() != null)
        .map(v -> "/media/" + v.masterPlaylistKey())
        .orElseThrow(VideoNotFoundException::new);
  }

  private static @Nullable PageCursor decode(@Nullable String cursor) {
    return cursor == null || cursor.isBlank() ? null : PageCursor.decode(cursor);
  }

  /** Rows were fetched with limit + 1; an extra row means there is a next page. */
  private static VideoPage page(List<VideoRecord> rows, int limit) {
    if (rows.size() <= limit) return new VideoPage(rows, null);
    List<VideoRecord> items = List.copyOf(rows.subList(0, limit));
    return new VideoPage(items, PageCursor.of(items.getLast()).encode());
  }
}
