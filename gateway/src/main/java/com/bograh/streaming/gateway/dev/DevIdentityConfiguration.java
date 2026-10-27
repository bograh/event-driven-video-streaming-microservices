package com.bograh.streaming.gateway.dev;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/** The stub identity, dev profile only. Phase 2 removes it (ADR-0072). */
@Configuration(proxyBeanMethods = false)
@Profile("dev")
@EnableConfigurationProperties(DevIdentityProperties.class)
public class DevIdentityConfiguration {

  @Bean
  DevIdentityFilter devIdentityFilter(DevIdentityProperties props) {
    return new DevIdentityFilter(props);
  }
}
