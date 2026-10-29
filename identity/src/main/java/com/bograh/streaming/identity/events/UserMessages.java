package com.bograh.streaming.identity.events;

import com.bograh.streaming.contracts.identity.v1.User;
import com.bograh.streaming.identity.user.UserRecord;
import com.google.protobuf.Timestamp;
import java.time.Instant;

/** Maps users to the Protobuf contract (spec §3.1). The password hash never leaves Identity. */
public final class UserMessages {

  private UserMessages() {}

  public static User toProto(UserRecord u) {
    return User.newBuilder()
        .setUserId(u.id().toString())
        .setEmail(u.email())
        .setDisplayName(u.displayName())
        .addAllRoles(u.roles())
        .setVersion(u.version())
        .setCreatedAt(timestamp(u.createdAt()))
        .setUpdatedAt(timestamp(u.updatedAt()))
        .build();
  }

  private static Timestamp timestamp(Instant instant) {
    return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build();
  }
}
