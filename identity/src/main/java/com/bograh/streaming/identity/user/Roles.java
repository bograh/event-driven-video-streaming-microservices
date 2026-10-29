package com.bograh.streaming.identity.user;

/** Role names (ADR-0058, ADR-0115). Every user has {@link #USER}; {@link #ADMIN} is the only extra role. */
public final class Roles {

  private Roles() {}

  public static final String USER = "user";
  public static final String ADMIN = "admin";
}
