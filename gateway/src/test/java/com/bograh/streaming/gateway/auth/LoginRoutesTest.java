package com.bograh.streaming.gateway.auth;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class LoginRoutesTest {

  @Test
  void onlySameOriginPathsAreKept() {
    assertThat(LoginRoutes.safeReturnTo("/videos/v-1?x=1")).isEqualTo("/videos/v-1?x=1");
    assertThat(LoginRoutes.safeReturnTo("/")).isEqualTo("/");

    assertThat(LoginRoutes.safeReturnTo(null)).isNull();
    assertThat(LoginRoutes.safeReturnTo("https://evil.example/")).isNull();
    assertThat(LoginRoutes.safeReturnTo("//evil.example/")).isNull();
    assertThat(LoginRoutes.safeReturnTo("/\\evil.example")).isNull();
    assertThat(LoginRoutes.safeReturnTo("videos")).isNull();
  }
}
