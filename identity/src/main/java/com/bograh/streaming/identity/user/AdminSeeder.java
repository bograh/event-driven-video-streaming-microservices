package com.bograh.streaming.identity.user;

import com.bograh.streaming.identity.config.IdentityProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/**
 * Seeds the first admin at startup (ADR-0058, spec §4.3). It does nothing when no email is configured
 * or a user with that email exists; an existing user is never promoted.
 */
@Component
class AdminSeeder implements ApplicationRunner {

  private static final Logger log = LoggerFactory.getLogger(AdminSeeder.class);

  private final IdentityProperties.Admin admin;
  private final UserRepository users;
  private final UserService service;

  AdminSeeder(IdentityProperties properties, UserRepository users, UserService service) {
    this.admin = properties.admin();
    this.users = users;
    this.service = service;
  }

  @Override
  public void run(ApplicationArguments args) {
    String email = admin.email();
    if (email == null || email.isBlank()) return;
    if (admin.password() == null || admin.password().length() < UserRules.PASSWORD_MIN) {
      throw new IllegalStateException("streaming.identity.admin.password must have at least "
          + UserRules.PASSWORD_MIN + " characters");
    }
    if (users.findByEmail(UserRules.normalizeEmail(email)).isPresent()) return;
    try {
      UserRecord seeded = service.registerAdmin(email, admin.displayName(), admin.password());
      log.info("Seeded admin user {}", seeded.id());
    } catch (EmailTakenException e) {
      // Another instance seeded it first.
    }
  }
}
