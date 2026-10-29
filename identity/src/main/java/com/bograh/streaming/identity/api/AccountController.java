package com.bograh.streaming.identity.api;

import com.bograh.streaming.identity.user.UserNotFoundException;
import com.bograh.streaming.identity.user.UserService;
import jakarta.validation.Valid;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * The account API (ADR-0122), reached as {@code /auth/account} through the gateway. The caller is the
 * gateway's {@code X-User-Id} (ADR-0017, ADR-0115).
 */
@RestController
@RequestMapping("/account")
class AccountController {

  static final String USER_ID_HEADER = "X-User-Id";

  private final UserService users;

  AccountController(UserService users) {
    this.users = users;
  }

  @GetMapping
  AccountResponse get(@RequestHeader(name = USER_ID_HEADER, required = false) @Nullable String userId) {
    return AccountResponse.from(users.get(caller(userId)));
  }

  @PatchMapping
  AccountResponse update(@RequestHeader(name = USER_ID_HEADER, required = false) @Nullable String userId,
      @Valid @RequestBody UpdateAccountRequest body) {
    return AccountResponse.from(users.update(caller(userId), body.email(), body.displayName()));
  }

  @DeleteMapping
  ResponseEntity<Void> delete(@RequestHeader(name = USER_ID_HEADER, required = false) @Nullable String userId) {
    users.delete(caller(userId));
    return ResponseEntity.noContent().build();
  }

  /** No header: 401. A value that isn't a user ID can't name a user: 404. */
  private static UUID caller(@Nullable String userId) {
    if (userId == null || userId.isBlank()) throw new UnauthenticatedException();
    try {
      return UUID.fromString(userId.strip());
    } catch (IllegalArgumentException e) {
      throw new UserNotFoundException();
    }
  }
}
