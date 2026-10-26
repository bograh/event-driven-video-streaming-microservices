package com.bograh.streaming.video.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.util.unit.DataSize;

class VideoPropertiesTest {

  @Test
  void defaultsAreTheAdrValues() {
    VideoProperties props = new Binder(new MapConfigurationPropertySource())
        .bindOrCreate("streaming.video", VideoProperties.class);

    assertThat(props.upload().maxSize()).isEqualTo(DataSize.ofBytes(2L * 1024 * 1024 * 1024));
    assertThat(props.upload().partSize()).isEqualTo(DataSize.ofBytes(64L * 1024 * 1024));
    assertThat(props.upload().maxParts()).isEqualTo(32);
    assertThat(props.upload().urlTtl()).isEqualTo(Duration.ofHours(1));
    assertThat(props.orphans().expireAfter()).isEqualTo(Duration.ofHours(24));
    assertThat(props.orphans().interval()).isEqualTo(Duration.ofMinutes(15));
    assertThat(props.orphans().batchSize()).isEqualTo(100);
    assertThat(props.watchdog().threshold()).isEqualTo(Duration.ofHours(2));
    assertThat(props.watchdog().interval()).isEqualTo(Duration.ofMinutes(1));
    assertThat(props.watchdog().batchSize()).isEqualTo(100);
  }
}
