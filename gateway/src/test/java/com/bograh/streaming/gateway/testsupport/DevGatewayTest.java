package com.bograh.streaming.gateway.testsupport;

import org.springframework.test.context.ActiveProfiles;

/** Like {@link GatewayTest}, with the dev profile: the stub identity and the player are on. */
@ActiveProfiles("dev")
public abstract class DevGatewayTest extends GatewayTest {}
