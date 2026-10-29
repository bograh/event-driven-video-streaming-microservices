package com.bograh.streaming.identity.user;

import com.bograh.streaming.identity.auth.AuthorizationCleaner;
import com.bograh.streaming.identity.events.UserEventWriter;
import java.time.Clock;
import java.util.List;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Account changes. Each one writes its event and the user's state in the same transaction (ADR-0034,
 * ADR-0064, ADR-0065).
 */
@Service
public class UserService {

  private final UserRepository users;
  private final UserEventWriter events;
  private final AuthorizationCleaner authorizations;
  private final PasswordEncoder passwordEncoder;
  private final Clock clock;

  public UserService(UserRepository users, UserEventWriter events, AuthorizationCleaner authorizations,
      PasswordEncoder passwordEncoder, Clock clock) {
    this.users = users;
    this.events = events;
    this.authorizations = authorizations;
    this.passwordEncoder = passwordEncoder;
    this.clock = clock;
  }

  /** Self sign-up (ADR-0113): the account is active at once, with the role {@code user}. */
  @Transactional
  public UserRecord register(String email, String displayName, String rawPassword) {
    return create(email, displayName, rawPassword, List.of(Roles.USER));
  }

  /** The admin seed (spec §4.3). */
  @Transactional
  public UserRecord registerAdmin(String email, String displayName, String rawPassword) {
    return create(email, displayName, rawPassword, List.of(Roles.USER, Roles.ADMIN));
  }

  public UserRecord get(UUID id) {
    return users.find(id).orElseThrow(UserNotFoundException::new);
  }

  /** Changes the email and/or display name; a change that changes nothing keeps the version. */
  @Transactional
  public UserRecord update(UUID id, @Nullable String email, @Nullable String displayName) {
    UserRecord current = users.lock(id).orElseThrow(UserNotFoundException::new);
    String newEmail = email == null ? current.email() : UserRules.normalizeEmail(email);
    String newName = displayName == null ? current.displayName() : UserRules.normalizeDisplayName(displayName);
    if (newEmail.equals(current.email()) && newName.equals(current.displayName())) return current;

    UserRecord updated = current.withDetails(newEmail, newName, clock.instant());
    try {
      users.update(updated);
    } catch (DuplicateKeyException e) {
      throw new EmailTakenException();
    }
    events.detailsChanged(updated);
    return updated;
  }

  /**
   * Deletes the account (ADR-0122): UserDeleted with the final state, a state tombstone, the user's
   * OAuth2 authorizations (so refresh tokens stop working, ADR-0116) and the row itself.
   */
  @Transactional
  public void delete(UUID id) {
    UserRecord current = users.lock(id).orElseThrow(UserNotFoundException::new);
    events.deleted(current.deleted(clock.instant()));
    authorizations.deleteFor(id);
    users.delete(id);
  }

  private UserRecord create(String email, String displayName, String rawPassword, List<String> roles) {
    UserRecord user = UserRecord.create(UUID.randomUUID(), UserRules.normalizeEmail(email),
        UserRules.normalizeDisplayName(displayName), passwordEncoder.encode(rawPassword), roles, clock.instant());
    try {
      users.insert(user);
    } catch (DuplicateKeyException e) {
      throw new EmailTakenException();
    }
    events.registered(user);
    return user;
  }
}
