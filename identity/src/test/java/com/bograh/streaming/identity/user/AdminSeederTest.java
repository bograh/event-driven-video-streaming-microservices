package com.bograh.streaming.identity.user;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.identity.config.IdentityProperties;
import com.bograh.streaming.identity.testsupport.IntegrationTest;
import com.bograh.streaming.identity.testsupport.Users;
import java.time.Duration;
import java.net.URI;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.DefaultApplicationArguments;
import org.springframework.core.io.FileSystemResource;

class AdminSeederTest extends IntegrationTest {

  @Autowired UserRepository users;
  @Autowired UserService service;
  @Autowired IdentityProperties properties;

  @Test
  void theConfiguredAdminIsSeededAtStartup() {
    UserRecord admin = users.findByEmail(ADMIN_EMAIL).orElseThrow();

    assertThat(admin.roles()).containsExactly(Roles.USER, Roles.ADMIN);
  }

  @Test
  void aSecondRunChangesNothing() {
    UserRecord before = users.findByEmail(ADMIN_EMAIL).orElseThrow();

    new AdminSeeder(properties, users, service).run(new DefaultApplicationArguments());

    assertThat(users.findByEmail(ADMIN_EMAIL).orElseThrow()).isEqualTo(before);
  }

  @Test
  void anExistingUserIsNeverPromoted() {
    UserRecord user = service.register(Users.email(), "Ada", Users.PASSWORD);
    var seedingThatUser = new IdentityProperties(URI.create(ISSUER),
        new IdentityProperties.SigningKey(new FileSystemResource("../deploy/compose/identity/dev-signing-key.pem"), "dev-1"),
        new IdentityProperties.Tokens(Duration.ofMinutes(5), Duration.ofHours(8), Duration.ofMinutes(10)),
        properties.gateway(),
        new IdentityProperties.Admin(user.email(), "another-long-password", "Admin"));

    new AdminSeeder(seedingThatUser, users, service).run(new DefaultApplicationArguments());

    assertThat(users.find(user.id()).orElseThrow().roles()).containsExactly(Roles.USER);
  }
}
