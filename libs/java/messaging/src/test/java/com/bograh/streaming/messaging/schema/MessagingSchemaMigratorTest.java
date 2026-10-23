package com.bograh.streaming.messaging.schema;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(classes = TestApplication.class)
class MessagingSchemaMigratorTest {

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) { Containers.registerProperties(r); }

  @Autowired DataSource dataSource;

  @Test
  void createsLibraryTablesWithOwnHistoryTable() {
    JdbcClient jdbc = JdbcClient.create(dataSource);
    List<String> tables = jdbc.sql("""
        select table_name from information_schema.tables
        where table_schema = 'public' order by table_name""").query(String.class).list();

    assertThat(tables).contains("outbox_events", "processed_events", "flyway_schema_history_messaging");
    // Not asserting on "flyway_schema_history": with Boot's Flyway on the test classpath the
    // service's own history table legitimately exists; only the library's tables are checked.
  }

  @Test
  void runningAgainIsANoOp() {
    // Counted before and after: a non-empty schema also gets a version 0 baseline row.
    String count = "select count(*) from flyway_schema_history_messaging where success";
    Integer before = JdbcClient.create(dataSource).sql(count).query(Integer.class).single();

    new MessagingSchemaMigrator(dataSource).afterPropertiesSet();

    Integer after = JdbcClient.create(dataSource).sql(count).query(Integer.class).single();
    assertThat(after).isEqualTo(before);
  }
}
