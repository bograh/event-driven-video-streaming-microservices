package com.bograh.streaming.identity;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.identity.testsupport.IntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;

class ApplicationStartsTest extends IntegrationTest {

  @Autowired JdbcClient jdbc;

  @Test
  void serviceAndLibraryTablesExist() {
    var tables = jdbc.sql("""
            select table_name from information_schema.tables
            where table_schema = 'public' order by table_name""")
        .query(String.class).list();

    assertThat(tables).contains("users", "oauth2_authorization", "oauth2_authorization_consent",
        "outbox_events", "processed_events");
  }
}
