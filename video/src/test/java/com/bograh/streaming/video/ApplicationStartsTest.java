package com.bograh.streaming.video;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.video.testsupport.IntegrationTest;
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

    assertThat(tables).contains("videos", "outbox_events", "processed_events");
  }
}
