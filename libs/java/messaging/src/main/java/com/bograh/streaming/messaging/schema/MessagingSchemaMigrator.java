package com.bograh.streaming.messaging.schema;

import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.springframework.beans.factory.InitializingBean;

/**
 * Applies the library's own migrations with a dedicated history table, so library and
 * service migration versions never collide (ADR-0087).
 */
public class MessagingSchemaMigrator implements InitializingBean {

  public static final String LOCATION = "classpath:db/messaging-migration";
  public static final String HISTORY_TABLE = "flyway_schema_history_messaging";

  private final DataSource dataSource;

  public MessagingSchemaMigrator(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  @Override
  public void afterPropertiesSet() {
    Flyway.configure()
        .dataSource(dataSource)
        .locations(LOCATION)
        .table(HISTORY_TABLE)
        .baselineOnMigrate(true)
        .baselineVersion("0")
        .load()
        .migrate();
  }
}
