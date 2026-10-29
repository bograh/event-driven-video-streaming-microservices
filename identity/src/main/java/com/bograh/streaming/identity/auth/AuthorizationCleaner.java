package com.bograh.streaming.identity.auth;

import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * Removes a user's stored OAuth2 authorizations and consents, so their refresh tokens stop working
 * (ADR-0116, ADR-0122). The principal name is the user ID (spec §4.3). Access tokens already issued
 * stay valid until they expire.
 */
@Component
public class AuthorizationCleaner {

  private final JdbcClient jdbc;

  public AuthorizationCleaner(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  public void deleteFor(UUID userId) {
    jdbc.sql("delete from oauth2_authorization where principal_name = :name")
        .param("name", userId.toString()).update();
    jdbc.sql("delete from oauth2_authorization_consent where principal_name = :name")
        .param("name", userId.toString()).update();
  }
}
