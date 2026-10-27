package com.bograh.streaming.gateway.dev;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bograh.streaming.gateway.identity.StripIdentityHeadersFilter;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class DevIdentityFilterTest {

  @Test
  void theDefaultUserMustBeConfigured() {
    var props = new DevIdentityProperties("ghost", Map.of("dev-user-1", List.of("user")));

    assertThatThrownBy(() -> new DevIdentityFilter(props))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("ghost");
  }

  @Test
  void runsAfterTheStripFilter() {
    var filter = new DevIdentityFilter(new DevIdentityProperties("dev-user-1", Map.of("dev-user-1", List.of("user"))));

    assertThat(filter.getOrder()).isGreaterThan(new StripIdentityHeadersFilter().getOrder());
  }
}
