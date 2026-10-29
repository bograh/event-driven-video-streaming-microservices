package com.bograh.streaming.identity.user;

/** Another account already uses the email (ADR-0124). */
public class EmailTakenException extends RuntimeException {

  public EmailTakenException() {
    super("An account with this email already exists");
  }
}
