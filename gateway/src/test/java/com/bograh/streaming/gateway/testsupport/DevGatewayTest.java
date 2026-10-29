package com.bograh.streaming.gateway.testsupport;

import org.springframework.test.context.ActiveProfiles;

/** Like {@link GatewayTest}, with the dev profile: the HLS test player is on (ADR-0100). */
@ActiveProfiles("dev")
public abstract class DevGatewayTest extends GatewayTest {}
