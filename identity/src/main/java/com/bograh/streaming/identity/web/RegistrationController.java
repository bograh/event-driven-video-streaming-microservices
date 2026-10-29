package com.bograh.streaming.identity.web;

import com.bograh.streaming.identity.user.AccountUserDetailsService;
import com.bograh.streaming.identity.user.EmailTakenException;
import com.bograh.streaming.identity.user.UserRecord;
import com.bograh.streaming.identity.user.UserService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.validation.Valid;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.FactorGrantedAuthority;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.web.authentication.WebAuthenticationDetailsSource;
import org.springframework.security.web.context.HttpSessionSecurityContextRepository;
import org.springframework.security.web.context.SecurityContextRepository;
import org.springframework.security.web.savedrequest.HttpSessionRequestCache;
import org.springframework.security.web.savedrequest.RequestCache;
import org.springframework.security.web.savedrequest.SavedRequest;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.validation.BindingResult;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PostMapping;

/**
 * Self sign-up (ADR-0113). A new account is signed in at once and sent back to the sign-in that was in
 * progress (an authorize or device verification request), if any (spec §4.5).
 */
@Controller
class RegistrationController {

  private final UserService users;
  private final SecurityContextRepository contexts = new HttpSessionSecurityContextRepository();
  private final RequestCache requestCache = new HttpSessionRequestCache();
  private final WebAuthenticationDetailsSource detailsSource = new WebAuthenticationDetailsSource();

  RegistrationController(UserService users) {
    this.users = users;
  }

  @GetMapping("/register")
  String form(Model model) {
    model.addAttribute("form", new RegistrationForm());
    return "register";
  }

  @PostMapping("/register")
  String register(@Valid @ModelAttribute("form") RegistrationForm form, BindingResult result,
      HttpServletRequest request, HttpServletResponse response) {
    if (!form.getPassword().equals(form.getConfirmPassword())) {
      result.rejectValue("confirmPassword", "mismatch", "The passwords don't match");
    }
    if (result.hasErrors()) return "register";

    UserRecord user;
    try {
      user = users.register(form.getEmail(), form.getDisplayName(), form.getPassword());
    } catch (EmailTakenException e) {
      result.rejectValue("email", "taken", e.getMessage());
      return "register";
    }
    signIn(user, request, response);

    SavedRequest saved = requestCache.getRequest(request, response);
    if (saved != null) {
      requestCache.removeRequest(request, response);
      return "redirect:" + saved.getRedirectUrl();
    }
    return "redirect:/welcome";
  }

  /**
   * Like a form login: a new session ID (no fixation), no password in the stored principal, and the
   * password factor with its time, which Spring Security 7 needs for the ID token's {@code auth_time}.
   */
  private void signIn(UserRecord user, HttpServletRequest request, HttpServletResponse response) {
    request.getSession();
    request.changeSessionId();
    User principal = (User) AccountUserDetailsService.toUserDetails(user);
    principal.eraseCredentials();
    List<GrantedAuthority> authorities = new ArrayList<>(principal.getAuthorities());
    authorities.add(FactorGrantedAuthority.withAuthority(FactorGrantedAuthority.PASSWORD_AUTHORITY)
        .issuedAt(Instant.now()).build());
    var authentication = UsernamePasswordAuthenticationToken.authenticated(principal, null, authorities);
    authentication.setDetails(detailsSource.buildDetails(request));
    SecurityContext context = SecurityContextHolder.createEmptyContext();
    context.setAuthentication(authentication);
    SecurityContextHolder.setContext(context);
    contexts.saveContext(context, request, response);
  }
}
