package com.bograh.streaming.video.identity;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class CurrentUserArgumentResolverTest {

  @Test
  void parsesCommaSeparatedRoles() {
    assertThat(CurrentUserArgumentResolver.roles(" user, admin ,,")).containsExactlyInAnyOrder("user", "admin");
    assertThat(CurrentUserArgumentResolver.roles(null)).isEmpty();
    assertThat(CurrentUserArgumentResolver.roles("")).isEmpty();
  }
}
