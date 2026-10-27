package com.bograh.streaming.gateway.dev;

import java.util.List;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** The stub's users: user ID to roles. Enabled only by {@link DevIdentityConfiguration}. */
@ConfigurationProperties("streaming.gateway.dev-identity")
public record DevIdentityProperties(
    @DefaultValue("dev-user-1") String defaultUser,
    @DefaultValue Map<String, List<String>> users) {}
