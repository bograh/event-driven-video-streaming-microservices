package com.bograh.streaming.identity.user;

import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.core.userdetails.UsernameNotFoundException;
import org.springframework.stereotype.Service;

/**
 * Loads users by email for form login (ADR-0124), but names the principal by the user ID, so the
 * authorization's principal name and the tokens' {@code sub} are the user ID (spec §4.3). It returns
 * Spring's own {@link User}, which the JDBC authorization service can serialize.
 */
@Service
public class AccountUserDetailsService implements UserDetailsService {

  private final UserRepository users;

  public AccountUserDetailsService(UserRepository users) {
    this.users = users;
  }

  @Override
  public UserDetails loadUserByUsername(String email) {
    return users.findByEmail(UserRules.normalizeEmail(email))
        .map(AccountUserDetailsService::toUserDetails)
        .orElseThrow(() -> new UsernameNotFoundException("No account for this email"));
  }

  public static UserDetails toUserDetails(UserRecord user) {
    return User.withUsername(user.id().toString())
        .password(user.passwordHash())
        .authorities(user.roles().stream().map(role -> new SimpleGrantedAuthority("ROLE_" + role)).toList())
        .build();
  }
}
