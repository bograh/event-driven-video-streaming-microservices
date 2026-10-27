package com.bograh.streaming.gateway.resilience;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** The time limit for each call through a breaker: a route request, or a /media storage call (ADR-0110). */
@ConfigurationProperties("streaming.gateway.resilience")
public record ResilienceProperties(@DefaultValue("10s") Duration timeout) {}
