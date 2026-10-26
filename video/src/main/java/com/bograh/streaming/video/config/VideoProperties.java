package com.bograh.streaming.video.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.util.unit.DataSize;

/** Video settings; the defaults are the ADR values. */
@ConfigurationProperties("streaming.video")
public record VideoProperties(@DefaultValue Upload upload, @DefaultValue Orphans orphans,
    @DefaultValue Watchdog watchdog) {

  /** ADR-0101. DataSize "GB"/"MB" are binary units: 2 GiB and 64 MiB. */
  public record Upload(
      @DefaultValue("2GB") DataSize maxSize,
      @DefaultValue("64MB") DataSize partSize,
      @DefaultValue("32") int maxParts,
      @DefaultValue("1h") Duration urlTtl) {}

  /** ADR-0101 and spec §4.6. */
  public record Orphans(
      @DefaultValue("24h") Duration expireAfter,
      @DefaultValue("15m") Duration interval,
      @DefaultValue("100") int batchSize) {}

  /** ADR-0095 and spec §4.6. */
  public record Watchdog(
      @DefaultValue("2h") Duration threshold,
      @DefaultValue("1m") Duration interval,
      @DefaultValue("100") int batchSize) {}
}
