package com.bograh.streaming.identity.web;

import com.bograh.streaming.identity.user.UserRules;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

/** The sign-up form (ADR-0113, ADR-0124). A bean, not a record, so Thymeleaf's {@code th:field} can bind it. */
public class RegistrationForm {

  @NotBlank(message = "Enter your email")
  @Email(message = "Enter a valid email")
  @Size(max = UserRules.EMAIL_MAX, message = "The email is too long")
  private String email = "";

  @NotBlank(message = "Enter a display name")
  @Size(max = UserRules.DISPLAY_NAME_MAX, message = "The display name can have at most 50 characters")
  private String displayName = "";

  @Size(min = UserRules.PASSWORD_MIN, max = UserRules.PASSWORD_MAX,
      message = "The password must have 12 to 128 characters")
  private String password = "";

  private String confirmPassword = "";

  public String getEmail() { return email; }

  public void setEmail(String email) { this.email = email; }

  public String getDisplayName() { return displayName; }

  public void setDisplayName(String displayName) { this.displayName = displayName; }

  public String getPassword() { return password; }

  public void setPassword(String password) { this.password = password; }

  public String getConfirmPassword() { return confirmPassword; }

  public void setConfirmPassword(String confirmPassword) { this.confirmPassword = confirmPassword; }
}
