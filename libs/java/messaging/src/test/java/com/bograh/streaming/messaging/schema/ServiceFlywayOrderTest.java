package com.bograh.streaming.messaging.schema;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.messaging.testsupport.Containers;
import com.bograh.streaming.messaging.testsupport.TestApplication;
import java.sql.DriverManager;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** ADR-0088: on a fresh database the service's Flyway runs first, then the library's. */
@SpringBootTest(classes = TestApplication.class)
class ServiceFlywayOrderTest {

  @DynamicPropertySource
  static void props(DynamicPropertyRegistry r) throws Exception {
    Containers.registerProperties(r);
    var pg = Containers.postgres();
    String db = "order_test_" + UUID.randomUUID().toString().replace("-", "");
    try (var c = DriverManager.getConnection(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
         var s = c.createStatement()) {
      s.execute("create database " + db);
    }
    r.add("spring.datasource.url", () -> pg.getJdbcUrl().replace("/" + pg.getDatabaseName(), "/" + db));
  }

  @Autowired DataSource dataSource;

  @Test
  void serviceAndLibraryMigrationsBothRunOnAFreshDatabase() {
    List<String> tables = JdbcClient.create(dataSource).sql("""
        select table_name from information_schema.tables
        where table_schema = 'public'""").query(String.class).list();

    assertThat(tables).contains("flyway_schema_history", "flyway_schema_history_messaging",
        "service_things", "outbox_events", "processed_events");
  }
}
