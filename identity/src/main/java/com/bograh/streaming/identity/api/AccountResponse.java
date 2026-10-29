package com.bograh.streaming.identity.api;

import com.bograh.streaming.identity.user.UserRecord;
import java.util.List;
import java.util.UUID;

record AccountResponse(UUID id, String email, String displayName, List<String> roles) {

  static AccountResponse from(UserRecord user) {
    return new AccountResponse(user.id(), user.email(), user.displayName(), user.roles());
  }
}
