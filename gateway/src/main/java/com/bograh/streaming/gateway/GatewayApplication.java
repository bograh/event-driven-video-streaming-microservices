package com.bograh.streaming.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * The edge gateway (spec 2026-10-23 §6). Configuration properties are enabled by the configuration
 * that owns them, never by scanning, so dev-only properties stay behind the dev profile.
 */
@SpringBootApplication
public class GatewayApplication {

  public static void main(String[] args) {
    SpringApplication.run(GatewayApplication.class, args);
  }
}
