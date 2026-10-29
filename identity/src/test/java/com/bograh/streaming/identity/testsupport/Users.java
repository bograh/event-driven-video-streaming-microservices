package com.bograh.streaming.identity.testsupport;

import java.util.UUID;

/** Unique test accounts, so tests sharing one database don't collide. */
public final class Users {

  public static final String PASSWORD = "correct-horse-battery";

  private Users() {}

  public static String email() {
    return "user-" + UUID.randomUUID() + "@example.com";
  }
}
