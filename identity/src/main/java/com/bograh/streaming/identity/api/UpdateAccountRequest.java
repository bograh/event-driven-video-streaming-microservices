package com.bograh.streaming.identity.api;

import com.bograh.streaming.identity.user.UserRules;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import org.jspecify.annotations.Nullable;

/** Absent fields stay as they are; present ones follow the registration rules (ADR-0124). */
record UpdateAccountRequest(
    @Email @Pattern(regexp = ".*\\S.*", message = "must not be blank") @Size(max = UserRules.EMAIL_MAX)
    @Nullable String email,
    @Pattern(regexp = ".*\\S.*", message = "must not be blank") @Size(max = UserRules.DISPLAY_NAME_MAX)
    @Nullable String displayName) {}
