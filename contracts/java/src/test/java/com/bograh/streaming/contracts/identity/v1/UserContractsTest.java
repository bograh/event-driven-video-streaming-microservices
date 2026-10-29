package com.bograh.streaming.contracts.identity.v1;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class UserContractsTest {

  @Test
  void userRegisteredRoundTrips() throws Exception {
    var in = UserRegistered.newBuilder()
        .setUser(User.newBuilder().setUserId("u-1").setEmail("ada@example.com").setDisplayName("Ada")
            .addRoles("user").addRoles("admin").setVersion(1))
        .build();

    var out = UserRegistered.parseFrom(in.toByteArray());

    assertThat(out).isEqualTo(in);
    assertThat(UserRegistered.getDescriptor().getFullName()).isEqualTo("streaming.identity.v1.UserRegistered");
    assertThat(out.getUser().getRolesList()).containsExactly("user", "admin");
  }
}
