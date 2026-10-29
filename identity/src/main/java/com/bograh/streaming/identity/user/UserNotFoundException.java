package com.bograh.streaming.identity.user;

public class UserNotFoundException extends RuntimeException {

  public UserNotFoundException() {
    super("No such user");
  }
}
