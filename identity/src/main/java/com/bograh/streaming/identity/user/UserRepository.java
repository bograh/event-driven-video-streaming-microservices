package com.bograh.streaming.identity.user;

import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** The users table (spec §4.2). Writers lock the row first; update() also checks the version. */
@Repository
public class UserRepository {

  private static final String COLUMNS =
      "id, email, display_name, password_hash, roles, version, created_at, updated_at";

  private final JdbcClient jdbc;

  public UserRepository(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  /** Throws {@code DuplicateKeyException} when the email is taken. */
  public void insert(UserRecord user) {
    jdbc.sql("""
            insert into users (%s)
            values (:id, :email, :displayName, :passwordHash, string_to_array(:roles, ','), :version, :createdAt,
                    :updatedAt)"""
            .formatted(COLUMNS))
        .param("id", user.id())
        .param("email", user.email())
        .param("displayName", user.displayName())
        .param("passwordHash", user.passwordHash())
        // Role names never contain commas (Roles).
        .param("roles", String.join(",", user.roles()))
        .param("version", user.version())
        .param("createdAt", offset(user.createdAt()))
        .param("updatedAt", offset(user.updatedAt()))
        .update();
  }

  public Optional<UserRecord> find(UUID id) {
    return jdbc.sql("select " + COLUMNS + " from users where id = :id")
        .param("id", id).query(this::map).optional();
  }

  /** {@code email} must already be normalized ({@link UserRules#normalizeEmail}). */
  public Optional<UserRecord> findByEmail(String email) {
    return jdbc.sql("select " + COLUMNS + " from users where email = :email")
        .param("email", email).query(this::map).optional();
  }

  /** Locks the row until the surrounding transaction ends. */
  public Optional<UserRecord> lock(UUID id) {
    return jdbc.sql("select " + COLUMNS + " from users where id = :id for update")
        .param("id", id).query(this::map).optional();
  }

  /**
   * Writes the email and display name. The stored row must be at {@code user.version() - 1}. Throws
   * {@code DuplicateKeyException} when the new email is taken.
   */
  public void update(UserRecord user) {
    int rows = jdbc.sql("""
            update users set email = :email, display_name = :displayName, version = :version,
                   updated_at = :updatedAt
            where id = :id and version = :previousVersion""")
        .param("id", user.id())
        .param("email", user.email())
        .param("displayName", user.displayName())
        .param("version", user.version())
        .param("updatedAt", offset(user.updatedAt()))
        .param("previousVersion", user.version() - 1)
        .update();
    if (rows != 1) {
      throw new IllegalStateException("User " + user.id() + " is not at version " + (user.version() - 1));
    }
  }

  public void delete(UUID id) {
    jdbc.sql("delete from users where id = :id").param("id", id).update();
  }

  private UserRecord map(ResultSet rs, int row) throws SQLException {
    return new UserRecord(
        rs.getObject("id", UUID.class),
        rs.getString("email"),
        rs.getString("display_name"),
        rs.getString("password_hash"),
        roles(rs.getArray("roles")),
        rs.getLong("version"),
        rs.getObject("created_at", OffsetDateTime.class).toInstant(),
        rs.getObject("updated_at", OffsetDateTime.class).toInstant());
  }

  private static List<String> roles(Array array) throws SQLException {
    return Arrays.asList((String[]) array.getArray());
  }

  private static OffsetDateTime offset(Instant instant) {
    return instant.atOffset(ZoneOffset.UTC);
  }
}
