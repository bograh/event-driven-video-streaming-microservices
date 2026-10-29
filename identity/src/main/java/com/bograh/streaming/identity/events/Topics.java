package com.bograh.streaming.identity.events;

/** Topics Identity produces (spec §3.2). It consumes none. */
public final class Topics {

  private Topics() {}

  public static final String USER_REGISTERED = "identity.user-registered.v1";
  public static final String USER_DETAILS_CHANGED = "identity.user-details-changed.v1";
  public static final String USER_DELETED = "identity.user-deleted.v1";
  /** Compacted; value is a bare User, a null value means deleted (ADR-0065). */
  public static final String USER_STATE = "identity.user-state.v1";
}
