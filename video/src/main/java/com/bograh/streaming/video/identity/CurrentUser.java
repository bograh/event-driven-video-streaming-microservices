package com.bograh.streaming.video.identity;

import java.util.Set;

/** The caller, as asserted by the gateway (spec §4.2; header names are provisional until phase 2). */
public record CurrentUser(String id, Set<String> roles) {}
