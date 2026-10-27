package com.bograh.streaming.gateway.identity;

/** The identity headers forwarded to services. The names are provisional until phase 2 (spec §4.2). */
public final class IdentityHeaders {

  public static final String USER_ID = "X-User-Id";
  public static final String USER_ROLES = "X-User-Roles";
  /** Lower-cased: every request header starting with it is stripped (ADR-0017). */
  public static final String PREFIX = "x-user-";

  private IdentityHeaders() {}
}
