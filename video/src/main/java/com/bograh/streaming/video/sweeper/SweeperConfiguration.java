package com.bograh.streaming.video.sweeper;

import com.bograh.streaming.messaging.support.PeriodicTask;
import com.bograh.streaming.video.config.VideoProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Both sweepers run on every instance; SKIP LOCKED keeps them from claiming the same rows (spec §4.6). */
@Configuration(proxyBeanMethods = false)
class SweeperConfiguration {

  @Bean
  PeriodicTask orphanSweeperTask(OrphanSweeper sweeper, VideoProperties props) {
    return new PeriodicTask("video-orphan-sweeper", props.orphans().interval(), sweeper::sweep);
  }

  @Bean
  PeriodicTask watchdogTask(Watchdog watchdog, VideoProperties props) {
    return new PeriodicTask("video-watchdog", props.watchdog().interval(), watchdog::sweep);
  }
}
