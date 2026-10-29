package com.bograh.streaming.identity.user;

import java.util.Locale;

/** Account field rules (ADR-0124), shared by the registration form and the account API. */
public final class UserRules {

  private UserRules() {}

  public static final int EMAIL_MAX = 254;
  public static final int DISPLAY_NAME_MAX = 50;
  public static final int PASSWORD_MIN = 12;
  public static final int PASSWORD_MAX = 128;

  /** Emails are compared case-insensitively and stored lower-cased. */
  public static String normalizeEmail(String email) {
    return email.strip().toLowerCase(Locale.ROOT);
  }

  public static String normalizeDisplayName(String displayName) {
    return displayName.strip();
  }
}
