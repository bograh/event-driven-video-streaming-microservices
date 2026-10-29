package com.bograh.streaming.identity.user;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.contracts.identity.v1.User;
import com.bograh.streaming.contracts.identity.v1.UserDeleted;
import com.bograh.streaming.contracts.identity.v1.UserDetailsChanged;
import com.bograh.streaming.contracts.identity.v1.UserRegistered;
import com.bograh.streaming.identity.events.Topics;
import com.bograh.streaming.identity.testsupport.IntegrationTest;
import com.bograh.streaming.identity.testsupport.KafkaTestSupport;
import com.bograh.streaming.identity.testsupport.Users;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.crypto.password.PasswordEncoder;

class UserServiceTest extends IntegrationTest {

  @Autowired UserService service;
  @Autowired UserRepository users;
  @Autowired PasswordEncoder passwordEncoder;

  @Test
  void registrationStoresANormalizedUserAndPublishesItsState() throws Exception {
    String email = Users.email();

    UserRecord user = service.register("  " + email.toUpperCase() + " ", " Ada ", Users.PASSWORD);

    assertThat(user.email()).isEqualTo(email);
    assertThat(user.displayName()).isEqualTo("Ada");
    assertThat(user.roles()).containsExactly(Roles.USER);
    assertThat(user.version()).isEqualTo(1);
    assertThat(passwordEncoder.matches(Users.PASSWORD, users.find(user.id()).orElseThrow().passwordHash())).isTrue();

    String key = user.id().toString();
    var registered = UserRegistered.parseFrom(KafkaTestSupport.awaitRecords(Topics.USER_REGISTERED, key, 1).getFirst().value());
    assertThat(registered.getUser().getEmail()).isEqualTo(email);
    assertThat(registered.getUser().getRolesList()).containsExactly("user");
    var state = User.parseFrom(KafkaTestSupport.awaitRecords(Topics.USER_STATE, key, 1).getFirst().value());
    assertThat(state.getVersion()).isEqualTo(1);
  }

  @Test
  void aTakenEmailIsRejectedWhateverItsCase() {
    String email = Users.email();
    service.register(email, "Ada", Users.PASSWORD);

    assertThatThrownBy(() -> service.register(email.toUpperCase(), "Other", Users.PASSWORD))
        .isInstanceOf(EmailTakenException.class);
  }

  @Test
  void anUpdateBumpsTheVersionAndPublishesDetailsChanged() throws Exception {
    UserRecord user = service.register(Users.email(), "Ada", Users.PASSWORD);

    UserRecord updated = service.update(user.id(), null, "Ada L.");

    assertThat(updated.version()).isEqualTo(2);
    assertThat(users.find(user.id()).orElseThrow().displayName()).isEqualTo("Ada L.");
    var changed = UserDetailsChanged.parseFrom(
        KafkaTestSupport.awaitRecords(Topics.USER_DETAILS_CHANGED, user.id().toString(), 1).getFirst().value());
    assertThat(changed.getUser().getDisplayName()).isEqualTo("Ada L.");
    assertThat(changed.getUser().getVersion()).isEqualTo(2);
  }

  @Test
  void anUpdateThatChangesNothingKeepsTheVersion() {
    UserRecord user = service.register(Users.email(), "Ada", Users.PASSWORD);

    UserRecord same = service.update(user.id(), user.email().toUpperCase(), "Ada");

    assertThat(same.version()).isEqualTo(1);
  }

  @Test
  void anUpdateToATakenEmailIsRejected() {
    UserRecord other = service.register(Users.email(), "Other", Users.PASSWORD);
    UserRecord user = service.register(Users.email(), "Ada", Users.PASSWORD);

    assertThatThrownBy(() -> service.update(user.id(), other.email(), null)).isInstanceOf(EmailTakenException.class);
    assertThat(users.find(user.id()).orElseThrow().version()).isEqualTo(1);
  }

  @Test
  void deletionPublishesTheFinalStateAndATombstoneAndRemovesTheRow() throws Exception {
    UserRecord user = service.register(Users.email(), "Ada", Users.PASSWORD);
    String key = user.id().toString();

    service.delete(user.id());

    assertThat(users.find(user.id())).isEmpty();
    var deleted = UserDeleted.parseFrom(KafkaTestSupport.awaitRecords(Topics.USER_DELETED, key, 1).getFirst().value());
    assertThat(deleted.getUser().getVersion()).isEqualTo(2);
    var state = KafkaTestSupport.awaitRecords(Topics.USER_STATE, key, 2);
    assertThat(state.get(1).value()).isNull();
  }
}
