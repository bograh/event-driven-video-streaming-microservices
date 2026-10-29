package com.bograh.streaming.identity.user;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** A row of the users table (spec §4.2). Changes return a copy with the version bumped. */
public record UserRecord(
    UUID id,
    String email,
    String displayName,
    String passwordHash,
    List<String> roles,
    long version,
    Instant createdAt,
    Instant updatedAt) {

  public UserRecord {
    roles = List.copyOf(roles);
  }

  public static UserRecord create(UUID id, String email, String displayName, String passwordHash, List<String> roles,
      Instant now) {
    return new UserRecord(id, email, displayName, passwordHash, roles, 1, now, now);
  }

  public UserRecord withDetails(String email, String displayName, Instant now) {
    return new UserRecord(id, email, displayName, passwordHash, roles, version + 1, createdAt, now);
  }

  /** The final state carried by UserDeleted. */
  public UserRecord deleted(Instant now) {
    return new UserRecord(id, email, displayName, passwordHash, roles, version + 1, createdAt, now);
  }
}
