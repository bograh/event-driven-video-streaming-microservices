package com.bograh.streaming.video.domain;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/** The videos table (spec §4.4). Writers lock the row first; update() also checks the version. */
@Repository
public class VideoRepository {

  private static final String COLUMNS = """
      id, owner_id, title, description, status, version, source_size_bytes, content_type,
      multipart_upload_id, thumbnail_key, master_playlist_key, renditions, duration_seconds,
      failure_reason, failure_detail, created_at, updated_at, processing_started_at""";
  private static final TypeReference<List<VideoRendition>> RENDITIONS = new TypeReference<>() {};

  private final JdbcClient jdbc;
  private final JsonMapper json;

  public VideoRepository(JdbcClient jdbc, JsonMapper json) {
    this.jdbc = jdbc;
    this.json = json;
  }

  public void insert(VideoRecord video) {
    jdbc.sql("""
            insert into videos (%s)
            values (:id, :ownerId, :title, :description, :status, :version, :sourceSizeBytes, :contentType,
                    :multipartUploadId, :thumbnailKey, :masterPlaylistKey, cast(:renditions as jsonb),
                    :durationSeconds, :failureReason, :failureDetail, :createdAt, :updatedAt,
                    :processingStartedAt)""".formatted(COLUMNS))
        .params(params(video))
        .update();
  }

  public Optional<VideoRecord> find(UUID id) {
    return jdbc.sql("select " + COLUMNS + " from videos where id = :id")
        .param("id", id).query(this::map).optional();
  }

  /** Locks the row until the surrounding transaction ends. */
  public Optional<VideoRecord> lock(UUID id) {
    return jdbc.sql("select " + COLUMNS + " from videos where id = :id for update")
        .param("id", id).query(this::map).optional();
  }

  /** Writes every mutable column. The stored row must be at {@code video.version() - 1}. */
  public void update(VideoRecord video) {
    Map<String, Object> params = params(video);
    params.put("previousVersion", video.version() - 1);
    int rows = jdbc.sql("""
            update videos set title = :title, description = :description, status = :status, version = :version,
                   multipart_upload_id = :multipartUploadId, thumbnail_key = :thumbnailKey,
                   master_playlist_key = :masterPlaylistKey, renditions = cast(:renditions as jsonb),
                   duration_seconds = :durationSeconds, failure_reason = :failureReason,
                   failure_detail = :failureDetail, updated_at = :updatedAt,
                   processing_started_at = :processingStartedAt
            where id = :id and version = :previousVersion""")
        .params(params)
        .update();
    if (rows != 1) {
      throw new IllegalStateException("Video " + video.id() + " is not at version " + (video.version() - 1));
    }
  }

  /** READY videos, newest first, strictly after {@code after} when given. */
  public List<VideoRecord> listReady(@Nullable PageCursor after, int limit) {
    if (after == null) {
      return jdbc.sql("select " + COLUMNS + """
               from videos where status = 'READY'
              order by created_at desc, id desc limit :limit""")
          .param("limit", limit).query(this::map).list();
    }
    return jdbc.sql("select " + COLUMNS + """
             from videos where status = 'READY' and (created_at, id) < (:createdAt, :id)
            order by created_at desc, id desc limit :limit""")
        .param("createdAt", timestamp(after.createdAt())).param("id", after.id()).param("limit", limit)
        .query(this::map).list();
  }

  /** The owner's videos in every state except DELETED, newest first. */
  public List<VideoRecord> listByOwner(String ownerId, @Nullable PageCursor after, int limit) {
    if (after == null) {
      return jdbc.sql("select " + COLUMNS + """
               from videos where owner_id = :ownerId and status <> 'DELETED'
              order by created_at desc, id desc limit :limit""")
          .param("ownerId", ownerId).param("limit", limit).query(this::map).list();
    }
    return jdbc.sql("select " + COLUMNS + """
             from videos where owner_id = :ownerId and status <> 'DELETED'
              and (created_at, id) < (:createdAt, :id)
            order by created_at desc, id desc limit :limit""")
        .param("ownerId", ownerId).param("createdAt", timestamp(after.createdAt())).param("id", after.id())
        .param("limit", limit).query(this::map).list();
  }

  /** AWAITING_UPLOAD videos created before the cutoff, locked; rows locked elsewhere are skipped. */
  public List<VideoRecord> claimOrphans(Instant createdBefore, int limit) {
    return jdbc.sql("select " + COLUMNS + """
             from videos where status = 'AWAITING_UPLOAD' and created_at < :cutoff
            order by created_at limit :limit for update skip locked""")
        .param("cutoff", timestamp(createdBefore)).param("limit", limit).query(this::map).list();
  }

  /** PROCESSING videos that started before the cutoff, locked; rows locked elsewhere are skipped. */
  public List<VideoRecord> claimStuck(Instant processingStartedBefore, int limit) {
    return jdbc.sql("select " + COLUMNS + """
             from videos where status = 'PROCESSING' and processing_started_at < :cutoff
            order by processing_started_at limit :limit for update skip locked""")
        .param("cutoff", timestamp(processingStartedBefore)).param("limit", limit).query(this::map).list();
  }

  private Map<String, Object> params(VideoRecord v) {
    Map<String, Object> p = new HashMap<>();
    p.put("id", v.id());
    p.put("ownerId", v.ownerId());
    p.put("title", v.title());
    p.put("description", v.description());
    p.put("status", v.status().name());
    p.put("version", v.version());
    p.put("sourceSizeBytes", v.sourceSizeBytes());
    p.put("contentType", v.contentType());
    p.put("multipartUploadId", v.multipartUploadId());
    p.put("thumbnailKey", v.thumbnailKey());
    p.put("masterPlaylistKey", v.masterPlaylistKey());
    p.put("renditions", json.writeValueAsString(v.renditions()));
    p.put("durationSeconds", v.durationSeconds());
    p.put("failureReason", v.failureReason() == null ? null : v.failureReason().name());
    p.put("failureDetail", v.failureDetail());
    p.put("createdAt", timestamp(v.createdAt()));
    p.put("updatedAt", timestamp(v.updatedAt()));
    p.put("processingStartedAt", v.processingStartedAt() == null ? null : timestamp(v.processingStartedAt()));
    return p;
  }

  private VideoRecord map(ResultSet rs, int row) throws SQLException {
    String failureReason = rs.getString("failure_reason");
    OffsetDateTime started = rs.getObject("processing_started_at", OffsetDateTime.class);
    return new VideoRecord(
        rs.getObject("id", UUID.class),
        rs.getString("owner_id"),
        rs.getString("title"),
        rs.getString("description"),
        VideoStatus.valueOf(rs.getString("status")),
        rs.getLong("version"),
        rs.getLong("source_size_bytes"),
        rs.getString("content_type"),
        rs.getString("multipart_upload_id"),
        rs.getString("thumbnail_key"),
        rs.getString("master_playlist_key"),
        json.readValue(rs.getString("renditions"), RENDITIONS),
        rs.getObject("duration_seconds", Double.class),
        failureReason == null ? null : FailureReason.valueOf(failureReason),
        rs.getString("failure_detail"),
        rs.getObject("created_at", OffsetDateTime.class).toInstant(),
        rs.getObject("updated_at", OffsetDateTime.class).toInstant(),
        started == null ? null : started.toInstant());
  }

  private static OffsetDateTime timestamp(Instant instant) {
    return instant.atOffset(ZoneOffset.UTC);
  }
}
