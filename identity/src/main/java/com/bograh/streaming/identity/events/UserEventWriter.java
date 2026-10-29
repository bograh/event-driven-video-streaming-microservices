package com.bograh.streaming.identity.events;

import com.bograh.streaming.contracts.identity.v1.User;
import com.bograh.streaming.contracts.identity.v1.UserDeleted;
import com.bograh.streaming.contracts.identity.v1.UserDetailsChanged;
import com.bograh.streaming.contracts.identity.v1.UserRegistered;
import com.bograh.streaming.identity.user.UserRecord;
import com.bograh.streaming.messaging.outbox.Outbox;
import org.springframework.stereotype.Component;

/**
 * Writes Identity's events and the user's state record to the outbox. Call inside the transaction that
 * wrote the row (ADR-0034); every change also writes the full state to the compacted state topic
 * (ADR-0065).
 */
@Component
public class UserEventWriter {

  private final Outbox outbox;

  public UserEventWriter(Outbox outbox) {
    this.outbox = outbox;
  }

  public void registered(UserRecord user) {
    User state = UserMessages.toProto(user);
    outbox.append(Topics.USER_REGISTERED, key(user), UserRegistered.newBuilder().setUser(state).build());
    outbox.append(Topics.USER_STATE, key(user), state);
  }

  public void detailsChanged(UserRecord user) {
    User state = UserMessages.toProto(user);
    outbox.append(Topics.USER_DETAILS_CHANGED, key(user), UserDetailsChanged.newBuilder().setUser(state).build());
    outbox.append(Topics.USER_STATE, key(user), state);
  }

  /** UserDeleted carries the final state; the state topic gets a tombstone (ADR-0065). */
  public void deleted(UserRecord user) {
    outbox.append(Topics.USER_DELETED, key(user), UserDeleted.newBuilder().setUser(UserMessages.toProto(user)).build());
    outbox.appendTombstone(Topics.USER_STATE, key(user));
  }

  private static String key(UserRecord user) {
    return user.id().toString();
  }
}
